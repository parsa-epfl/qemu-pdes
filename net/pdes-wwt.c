#include "qemu/osdep.h"
#include "trace/trace-net.h"
#include "net/pdes-communicator.h"
#include "net/pdes-checkpoint.h"
#include "net/pdes-engine.h"
#include "qemu/main-loop.h"
#include "sysemu/runstate.h"
#include "sysemu/cpu-timers.h"
#include "hw/core/cpu.h"

#ifdef CONFIG_LIBQFLEX
#include "middleware/libqflex/libqflex-legacy-api.h"
#else
#include "sysemu/quantum.h"
#endif

// Extra-verbose PDES logging, gated on VERBOSE_PDES=1|true. Each line is prefixed with HOST wall-clock
// time (docker/machine, not qemu virtual time). For now only the quantum start/end lines use it.
// Off-path cost is two int comparisons on a cached static (no function call, no formatting); getenv
// runs once. Only the quantum-frequency hot path needs to stay cheap, so the flag is inlined here.
static int pdes_verbose_cached = -1;   // -1 = unknown, 0 = off, 1 = on
static const char *pdes_host_ts(char *buf, size_t n){
    struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm; localtime_r(&ts.tv_sec, &tm);
    size_t off = strftime(buf, n, "%H:%M:%S", &tm);
    snprintf(buf + off, n - off, ".%03ld", ts.tv_nsec / 1000000);
    return buf;
}
#define PDES_VLOG(fmt, ...) do { \
    if (pdes_verbose_cached < 0){ const char *_e = getenv("VERBOSE_PDES"); \
        pdes_verbose_cached = (_e && (!strcmp(_e, "1") || !strcasecmp(_e, "true"))) ? 1 : 0; } \
    if (pdes_verbose_cached){ char _b[32]; printf("[%s] " fmt, pdes_host_ts(_b, sizeof _b), ##__VA_ARGS__); } \
} while (0)

// The ONE WWT strategy instance of this process (created at the first netdev registration;
// later registrations only add links).
static PDESWWT pdes_wwt = {0};

static PDESWWT *pdes_wwt_create(bool sync){
    if (!pdes_wwt.initialized){
        pdes_wwt.initialized = true;
        pdes_wwt.should_sync = sync;
    } else {
        assert(pdes_wwt.should_sync == sync &&
               "PDES sync flag differs between netdevs of one process (must be strategy-uniform)");
    }
    return &pdes_wwt;
}

static void wwt_sync_check(PDESLink *link);

/* The intra-machine Parallel Warming Quantum (PWQ) in ns — the across-cores barrier step,
 * NOT the cross-node MNQ. In the FW build VT advances one PWQ per barrier release; -icount
 * sets icount_switch_period, -quantum sets quantum_size, and both equal --quantum-size. The
 * timing build (qemu/) has no PWQ — Flexus tick drives VT one cycle at a time — so 0. */
static int64_t wwt_pwq_ns(void){
#ifdef CONFIG_LIBQFLEX
    return 0;
#else
    return (int64_t)(icount_switch_period ? icount_switch_period : quantum_size);
#endif
}

/* Boundary-landing tolerance: OUR OWN VT vs OUR expected quantum boundary (a self
 * check — see wwt_within_drift). This is NOT the cross-node message-skew bound below;
 * keep the two separate.
 * Sequential (icount/RR) mode: cpu_budget is capped by deadline-to-next-timer,
 * so VT lands exactly on every timer — bound is 0.
 * Parallel (MTTCG/quantum) mode: VT advances by quantum_size per barrier
 * release, so the round timer can be observed at most one PWQ step past the
 * boundary — bound is PWQ.
 * Timing build (qemu/): Flexus tick drives VT, no PWQ — bound is 0. */
static int64_t wwt_drift_bound_ns(void){
    return icount_enabled() ? 0 : wwt_pwq_ns();
}

/* Cross-node message-skew tolerance: how far behind OUR VT a PEER's packet timestamp
 * may legitimately be — one PWQ. Between barrier releases a synced peer can lag us by at
 * most one intra-machine quantum step, so a packet it sent can read up to one PWQ behind.
 * Distinct from wwt_drift_bound_ns(): in icount mode that self bound is 0 while this skew
 * bound is still PWQ (the quantum size), so do not merge the two. 0 in the timing build,
 * where Flexus ticks lockstep and there is no PWQ. */
static int64_t wwt_msg_skew_bound_ns(PDESLink *link){
    (void)link;
    return wwt_pwq_ns();
}

/* |actual - expected| <= wwt_drift_bound_ns(). Two-sided — for the quantum
 * boundary sync check where actual must equal expected within tolerance. */
static bool wwt_within_drift(int64_t actual, int64_t expected){
    int64_t drift = actual - expected;
    int64_t bound = wwt_drift_bound_ns();
    return drift >= -bound && drift <= bound;
}

/* Open the NORMAL-message gate once BOTH our first sync is set up (sent_first_sync, so
 * this link's vt_base is real) AND the peer's first sync has arrived
 * (received_first_sync). Replays any NORMAL packets parked while the gate was shut — they
 * now translate into the correct frame. SYNC is never gated, so this can't deadlock. */
// RX stack (replay): parked NORMAL msgs -> [HERE gate opens] -> wwt_recivied_callback -> ... -> qemu NIC device model RX -> guest driver -> guest app recv()
static void wwt_open_first_sync_gate(PDESLink *link){
    if (link->has_first_sync) return;
    if (!(link->sent_first_sync && link->received_first_sync)) return;
    link->has_first_sync = true;
    Message *m;
    while ((m = (Message *)g_queue_pop_head(link->deferred_normal)) != NULL){
        wwt_recivied_callback(link, m);   /* gate now open -> processed normally */
        g_free(m);
    }
}

static int64_t get_current_virtual_for_sync_message(PDESLink *link) {
    return get_universal_virtual_time();
}

PDESLink *pdes_engine_wwt_create(
    const char *shm_send,
    const char *shm_recv,
    bool sync,
    int64_t latencyns,
    PDESFinalRecvCallback cb,
    void *opaque,
    bool master,
    bool phantom
){
    int64_t current_time = qemu_clock_get_ns(QEMU_CLOCK_VIRTUAL);
    printf("WWT: Creating WWT link at virtual time %lu ns.\n", current_time);
    int64_t time_to_setup = current_time;

    // Engine + strategy singletons: constructed ONCE (first netdev registration); later netdevs
    // just assert their options agree and add a link.
    // TODO: deliver machine/strategy/engine-level values once via a separate plugin/config channel
    // instead of repeating them per -netdev.
    pdes_engine_create(master, phantom); pdes_wwt_create(sync);

    // The connection itself (transport half) — one instance per netdev.
    PDESLink *link = pdes_link_create(shm_send, shm_recv, latencyns, cb, opaque);

    // This link's sync state under the strategy.
    link->sync_counts = g_hash_table_new(g_direct_hash, g_direct_equal);
    link->current_quantum_round = 0;
    // TODO make sure this is always done first here and for the engine
    link->quantum_ns = latencyns;

    // Setup timer to call setup_wwt
    link->setup_timer = timer_new_ns(QEMU_CLOCK_VIRTUAL, (QEMUTimerCB *)setup_wwt, link);
    // get current ns time and start in 1 ns
    timer_mod(link->setup_timer, time_to_setup);


    pdes_link_register(link);
    printf(">>>>>>> NET_INIT_PDES CALLED (link %d) <<<<<<<\n", link->link_idx);

    /* Disable icount sleep unconditionally — PDES message delivery uses
     * QEMU_CLOCK_VIRTUAL timers (see wwt_recivied_callback) regardless of
     * sync mode. Under sync=false with the default icount_sleep=true, the
     * main loop can sleep through quiet windows and never advance virtual
     * time to the delivery deadline, so queued messages sit forever and
     * the wire looks dead (0% ping reception). Under sync=true this was
     * already in place; just need it on too when sync=false. */
    icount_set_sleep(false);


    return link;
}



void setup_wwt(PDESLink *link){
    // Send initial sync message
    int64_t current_time = qemu_clock_get_ns(QEMU_CLOCK_VIRTUAL);

    // assert setup happened at the right time
    // assert(current_time == pdes_engine_get()->vt_base && "WWT setup called at the wrong time");
    // TODO above assertion fails due to how time is managed in qemu , and since other messages are sent out
    // The blow hack is used, so fake first time then a correction to the time here
    // TODO see if this can be fixed later

    // Finalize the MACHINE's time frame at the first link's setup; every other link's setup fires
    // in the same batch and must agree (we only ever use our own virtual time).
    PDESEngine *engine_vt = pdes_engine_get();
    if (!engine_vt->vt_base_set){
        engine_vt->vt_base = current_time;
        engine_vt->vt_base_set = true;
        printf("WWT: Setup called, setting first sync virtual time to %lu ns.\n", current_time);
    } else {
        assert(engine_vt->vt_base == current_time &&
               "links of one machine set different virtual-time bases");
    }

    /* Our virtual-time base (vt_base) is now real. Mark it, and open the
     * NORMAL-message gate if the peer's first sync already arrived. Until the gate is open,
     * NORMAL packets are parked (see wwt_recivied_callback) so none is time-compared while
     * vt_base is still its create-time soft seed — which is what produced the
     * "message in the past" aborts. */
    link->sent_first_sync = true;
    wwt_open_first_sync_gate(link);

    // We are always doing barrier in case there are other ops there, but if sync is off we don't wait for neighbors to finish
    // TODO this condition should be before and should have a special setting that skips things when not synced
    link->quantum_timer = timer_new_ns(QEMU_CLOCK_VIRTUAL, (QEMUTimerCB *)quanta_sync, link);
    // Schedule for first quantum which is based on latencyns
    timer_mod(link->quantum_timer, 0);

    printf("WWT: Setup called at virtual time %lu ns (first sync time was %lu ns).\n", current_time, pdes_engine_get()->vt_base);

    printf("WWT: Setup called, sent initial sync message.\n");


    // if (pdes_wwt.should_sync){
    //     pdes_pause(link);
    // }

    printf("WWT: All neighbors finished setup.\n");
    printf("WWT: Setup starting at virtual time %lu ns and universal time off: %lu ns.\n", current_time, get_universal_virtual_time());
    // Kick the receive poll now; the first-sync gate (not a timing delay) is what keeps
    // NORMAL packets from being processed before our base is set, so the old 500ms one-shot
    // deferral is no longer needed.
    timer_mod(link->msg_rec_poll_timer, qemu_clock_get_ns(QEMU_CLOCK_HOST));
}

// TX(sync) stack: simulator-originated (no guest): quantum_timer fires -> quanta_sync (barrier) -> [HERE send_sync: build round + CTRL bits] -> pdes_engine_send -> pdes_comm_send -> shm ring
void send_sync(PDESLink *link){
    PDESEngine *engine = pdes_engine_get();
    uint8_t buf[1006];
    uint64_t round = link->current_quantum_round;
    memcpy(buf, &round, sizeof(round));               // [0..8) round
    size_t off = sizeof(round) + 1;                   // [8] = CTRL_* bitmask
    uint8_t ctrl = 0;
    // Checkpoint REQUEST rides the barrier message of the COMMITTED round (committed at arm on the
    // master — see set_checkpoint_values_for_master). A peer cannot cross that round without first
    // consuming this sync, so it learns the round before it can pass it — no announcement lag.
    // notified_neighbors is this link's "already flagged" latch.
    // MASTER-ONLY: in FW every node's save_snapshot sets needs_to_checkpoint locally, so a peer
    // would otherwise self-announce — keeping its own (non-QPDES) name + round, which
    // validate_checkpoint skips. A duplicate arriving on a local pair asserts round equality.
    if (pdes_engine_is_master()
            && engine->needs_to_checkpoint && engine->round_committed
            && !link->notified_neighbors){
        assert(round <= engine->checkpoint_round &&
               "master link passed the committed checkpoint round without announcing it");
        if (round == engine->checkpoint_round){
            ctrl |= CTRL_CKP_REQUEST;
            if (engine->fw_exit_after_checkpoint){
                ctrl |= CTRL_CKP_FINAL;   // last FW snapshot: peer joins the exit handshake after writing it
                PDES_VLOG("WWT: flagging CTRL_CKP_FINAL on checkpoint %s (FW exit).\n", engine->checkpoint_name);
            }
            link->notified_neighbors = true;
            memcpy(buf + off, &engine->checkpoint_format, sizeof(SnapshotFormat));
            off += sizeof(SnapshotFormat);
            // Prepend "QPDES" so the peer's validate_checkpoint admits a non-master save.
            int n = snprintf((char *)(buf + off), sizeof(buf) - off, "QPDES%s", engine->checkpoint_name);
            off += (size_t)n + 1;                         // include the null terminator
        }
    }
    // Checkpoint-init report: "this machine is ready to checkpoint" (engine fact), announced once
    // per link on EVERY machine — only a master recipient counts it, so a peer's report reaches the
    // master and a local pair's endpoints satisfy each other's count. Same shape as READY below.
    if (qatomic_read(&engine->ckp_init) && !link->ckp_init_sent){
        ctrl |= CTRL_CKP_INIT;
        link->ckp_init_sent = true;
    }
    // Checkpoint-done report: "this machine's checkpoint is on disk" (engine fact, set ONLY
    // post-save in create_checkpoint_bh so it can never ride a sync before the write), announced
    // once per link on every machine.
    if (qatomic_read(&engine->ckp_done) && !link->ckp_done_sent){
        ctrl |= CTRL_CKP_DONE;
        link->ckp_done_sent = true;
    }
    // Every machine announces it is done (CTRL_READY in timing, CTRL_CKP_DONE post-save in a
    // checkpoint) uniformly on every link, once each — recipients only count if they're the master.
    // The master alone decides: once its own work is done (self_ready) and it has counted a
    // done-report on every link, it sends the one CLEANUP flag.
    bool sending_cleanup = false;
    if (qatomic_read(&engine->self_ready) && !link->ready_sent){
        ctrl |= CTRL_READY;
        link->ready_sent = true;
    }
    if (pdes_engine_is_master()){
        // Release is engine-level: every link's peer must have reported done before ANY
        // link carries CLEANUP — releasing peers one by one would let an early-released peer tear
        // down links its neighbours still sync on.
        if (qatomic_read(&engine->self_ready)
                && pdes_engine_peers_done()
                && !qatomic_read(&link->cleanup_sent)){
            ctrl |= CTRL_CLEANUP;
            sending_cleanup = true;
        }
    }
    buf[sizeof(round)] = ctrl;
    Message sync_msg = create_message(buf, off, MSG_TYPE_SYNC, get_current_virtual_for_sync_message(link));
    pdes_engine_send(link, &sync_msg);
    // Mark cleanup_sent only AFTER the CLEANUP is in shm, so the master (whose can_stop runs on the
    // Flexus thread) can never terminate before the peer can see CLEANUP.
    if (sending_cleanup) qatomic_set(&link->cleanup_sent, true);
    // printf("WWT: Sent sync message for round %lu at virtual time %lu ns (ctrl=0x%02x).\n", round, get_universal_virtual_time(), ctrl);
}

void finish_quantum(PDESLink *link){
    send_sync(link);
}
// TX stack: guest app send() -> guest kernel net stack -> guest NIC driver (virtio-net/e1000: TX ring + doorbell MMIO) -> vmexit -> qemu NIC device model TX -> qemu net core (qemu_send_packet to peer nc) -> pdes_net_receive (netdev) -> [HERE wwt_send: timestamp +latency] -> pdes_engine_send -> pdes_comm_send -> shm ring
int wwt_send(PDESLink *link, const uint8_t *data, size_t len){
    int64_t current_virtual_time = get_universal_virtual_time();
    int64_t scheduled_time = current_virtual_time + link->latencyns;
    // time difference in seconds
    float time_diff_sec = (scheduled_time - current_virtual_time) / 1e9;
    // printf("Message to be processed in %.3f seconds at virtual time %lu ns (current virtual time is %lu ns).\n", time_diff_sec, scheduled_time, current_virtual_time);
    Message msg = create_message(data, len, MSG_TYPE_NORMAL, scheduled_time);
    // printf("WWT_SEND: raw=%ld universal=%ld scheduled=%ld latency=%ld\n",
    // qemu_clock_get_ns(QEMU_CLOCK_VIRTUAL), current_virtual_time, scheduled_time, link->latencyns);
    link->tx_frames++; link->tx_bytes += len;
    trace_pdes_link_tx(link->link_idx, len, current_virtual_time);
    return pdes_engine_send(link, &msg);
}

// RX stack: shm ring -> pdes_comm_recv -> pdes_engine_poll -> process_message -> [HERE wwt_recivied_callback: rounds/adopt; NORMAL -> schedule delivery at VT] -> process_message_at_virtual_time -> pdes_recv_callback -> qemu net core (qemu_send_packet) -> qemu NIC device model RX (DMA into guest ring + IRQ) -> guest NIC driver ISR -> guest kernel net stack -> guest app recv()
void wwt_recivied_callback(void *opaque, Message *msg){
    PDESLink *link = (PDESLink *)opaque;
    bool should_sync = pdes_wwt.should_sync;

    int64_t translated_time = msg->ts_ns;
    int64_t current_virtual_time_translated = get_universal_virtual_time();


    if(msg->type == MSG_TYPE_SYNC){
        // Received sync message from neighbor

        /* SYNC is never gated. Record the peer's first sync and open the NORMAL gate when
         * both sides' first syncs are in (replays any parked NORMAL packets). */
        link->received_first_sync = true;
        wwt_open_first_sync_gate(link);

        // assert that time difference between nodes can not be more than quanta
        // TODO removed due to the host time poll of underlying engine causing issues, needs to be fixed later, should be ok for later syncs still
        // if (abs(translated_time - current_virtual_time) > link->quantum_ns) {
        //     printf("WWT Engine received sync message with timestamp %lu ns while current virtual time is %lu ns\n", translated_time, current_virtual_time);
        //     assert(false && "Received sync message with timestamp too far in the future or past");
        // }

        // printf("WWT Engine received sync message, marking one neighbor as finished for current quantum.\n");

        uint64_t msg_round = 0;
        if (msg->len >= sizeof(uint64_t)) {
            memcpy(&msg_round, msg->data, sizeof(uint64_t));
        }


        int max_round_distnce = 0;
        if (link->finished_quantum){
            max_round_distnce = 1;
        }
        // TODO add assertions to the increment value
        bool valid_round = (msg_round == link->current_quantum_round) || (link->finished_quantum && msg_round == link->current_quantum_round + 1);
        if(should_sync){
            if (!valid_round) {
                printf("WWT Engine received sync message for round %lu but current round is %lu and finished_quantum is %d\n", msg_round, link->current_quantum_round, link->finished_quantum);
            }
            assert (valid_round && "Received sync message for wrong quantum round, this should not happen");
        }
        // sync_count drives the barrier, which is only used when syncing; skip it when off so we don't
        // grow the hash for the empty syncs we now emit every quantum while sync is off.
        if (should_sync){
            sync_count_increment(link->sync_counts, msg_round);
        }
        // printf("WWT: Sync received for round %lu (count now %d)\n", msg_round, sync_count_get(link->sync_counts, msg_round));

        // Checkpoint request rides the barrier message. We consume this sync to cross msg_round, so we
        // adopt the checkpoint (round = msg_round, plus the master's name/format) before we can pass it,
        // even if we are already sitting at the end of the quantum.
        uint8_t ctrl = (msg->len > sizeof(uint64_t)) ? msg->data[sizeof(uint64_t)] : 0;
        if (ctrl & CTRL_CKP_REQUEST){
            PDESEngine *engine = pdes_engine_get();
            // Adopt ONCE per process: the master's announcement overwrites any local (uncommitted FW
            // placeholder) arm and commits the round; every link then reaches it via its own
            // sync_checkpoint_check. A duplicate on a second master link must agree on the round.
            if (!engine->round_committed){
                size_t off = sizeof(uint64_t) + 1;
                memcpy(&engine->checkpoint_format, msg->data + off, sizeof(SnapshotFormat));
                off += sizeof(SnapshotFormat);
                snprintf(engine->checkpoint_name, sizeof(engine->checkpoint_name), "%s", (const char *)(msg->data + off));
                engine->needs_to_checkpoint = true;
                engine->checkpoint_round = msg_round;
                engine->round_committed = true;
                // printf("[CKPT] adopted checkpoint via sync flag: round=%lu name=%s\n", msg_round, engine->checkpoint_name);
                if (ctrl & CTRL_CKP_FINAL){
                    engine->fw_exit_after_checkpoint = true;   // exit after this (final FW/init) checkpoint lands
                    PDES_VLOG("WWT: adopted CTRL_CKP_FINAL; will exit after checkpoint round %lu.\n", msg_round);
                    // No phantom special-casing: like any peer (phantom or not) this node sends CTRL_CKP_DONE in
                    // create_checkpoint_bh AFTER writing this checkpoint, and the master's checkpoint-exit gate
                    // waits for it before CLEANUP — so this savevm is never cut short, whatever self_ready was.
                }
            } else {
                assert(engine->checkpoint_round == msg_round &&
                       "duplicate CTRL_CKP_REQUEST disagrees on the committed round");
            }
        }

    } else if (msg->type == MSG_TYPE_NORMAL){
        /* Gate: until the first-sync handshake establishes our time base, park NORMAL
         * packets instead of time-comparing them — otherwise vt_base is
         * still its create-time soft seed and the raw inter-node VT gap reads as a huge "in the
         * past". Only when syncing (with sync off there's no base to wait for and no skew
         * check, and the gate would never open). Parked packets are replayed in order by
         * wwt_open_first_sync_gate once the gate opens. */
        if (should_sync && !link->has_first_sync) {
            Message *copy = g_new(Message, 1);
            *copy = *msg;
            g_queue_push_tail(link->deferred_normal, copy);
            return;
        }
        // Normal message, pass to final callback
        // Use message timestamp to process it later at correct virtual time
        MessageReceiveContext *ctx = g_new0(MessageReceiveContext, 1);
        ctx->recv_cb = link->recv_cb;
        ctx->recv_opaque = link->recv_opaque;
        ctx->msg = *msg;
        ctx->owner = link;
        ctx->one_time_poll_timer = timer_new_ns(QEMU_CLOCK_VIRTUAL, (QEMUTimerCB *)process_message_at_virtual_time, ctx);

        int64_t processing_time = translated_time;

        // Process at schedule or now + 1 which ever is later
        if (should_sync) {
            /* A peer's packet may be up to one PWQ (intra-machine quantum step) behind our
             * VT: between barrier releases the peer can lag us by one quantum step. Use the
             * message-skew bound (NOT wwt_drift_bound_ns(), which is the boundary-landing
             * self bound — 0 in icount and in the timing build). Future timestamps are
             * always fine; the clamp below delivers a slightly-past packet in order. */
            int64_t bound = wwt_msg_skew_bound_ns(link);
            if (translated_time + bound < current_virtual_time_translated) {
                printf("WWT Engine received message with timestamp %lu ns while current virtual time is %lu (skew bound %ld)\n",
                       translated_time, current_virtual_time_translated, bound);
                assert(false && "Received message with timestamp more than one quantum in the past while should_sync is enabled");
            }else if (translated_time < current_virtual_time_translated){
                printf("[DRIFT] WWT Engine received message with timestamp %lu ns while current virtual time is %lu ns, but it's within the skew bound of %ld ns, so accepting it.\n",
                       translated_time, current_virtual_time_translated, bound);
            }
            /* Clamp to current time so the scheduled processing timer can't be
             * mod'd to a past virtual time, which would fire immediately and
             * defeat the in-order delivery the WWT protocol relies on. */
            if (translated_time < current_virtual_time_translated) {
                processing_time = current_virtual_time_translated;
            }
        }else{
            processing_time = (translated_time > current_virtual_time_translated + 1) ? translated_time : current_virtual_time_translated + 1;
        }

        int64_t raw_processing_time = processing_time + pdes_engine_get()->vt_base;
        ctx->timestamp_ns = raw_processing_time;
        // calculate time diffrence in seconds (not ns) and print in how many seconds the message will be processed
        // printf("Message will be processed in %.3f seconds at virtual time %lu ns (current virtual time is %lu ns, translated message time is %lu ns).\n", time_diff_sec, processing_time, current_virtual_time_translated, translated_time);
        timer_mod(ctx->one_time_poll_timer, raw_processing_time);
        // Track until delivered: messages sent during a quantum deliver in the NEXT one (ts=send+latency),
        // so at a checkpoint barrier this set is the link's in-flight traffic — pdes_drain persists it.
        pdes_inflight_add(msg, raw_processing_time, link);

        // printf("WWT_RECV: msg_ts=%ld universal_now=%ld raw_processing=%ld FST=%ld\n",
        // translated_time, current_virtual_time_translated, raw_processing_time,
        // pdes_engine_get()->vt_base);

    }
}


bool is_waiting_for_quanta(PDESLink *link) {
    // TODO this needs to be addressed
    // as this thread can block polling, call message reading after each sleep
    pdes_engine_poll(link);
    int count = sync_count_get(link->sync_counts, link->current_quantum_round);
    bool waiting = count < 1;
    waiting = waiting && pdes_wwt.should_sync;

    return waiting;
}



int64_t time_test=0;



int64_t get_quantum_time_universal(PDESLink *link, int64_t quantum_round){
    return quantum_round * link->quantum_ns;
}
int64_t get_quantum_time_local(PDESLink *link, int64_t quantum_round){
    return get_quantum_time_universal(link, quantum_round) + pdes_engine_get()->vt_base;
}


/* True once this link sits at the committed checkpoint round (sync off: any round). */
static bool wwt_link_at_checkpoint_round(PDESLink *link){
    return !pdes_wwt.should_sync || link->current_quantum_round == pdes_engine_get()->checkpoint_round;
}

bool sync_checkpoint_check(PDESLink *link){
    PDESEngine *engine = pdes_engine_get();
    if (!engine->needs_to_checkpoint){
        // Rewake after the engine checkpoint was written: this link clears its own latches.
        if (link->ckpt_holding){
            link->ckpt_holding = false;
            link->notified_neighbors = false;
            link->skip_boundry_check_after_checkpoint = true;
        }
        return false;
    }
    // Only act once the checkpoint round is committed (master: at arm; peer: at adopt). An
    // uncommitted arm is a peer's FW placeholder — the link runs freely until the master's
    // announcement commits the round.
    if (!engine->round_committed){
        return false;
    }
    // Master holds only once its announce is out (HEAD gated on notified_neighbors); with sync off
    // the any-round shortcut below would otherwise save before CTRL_CKP_REQUEST ever rides a sync.
    if (pdes_engine_is_master() && !link->notified_neighbors){
        return false;
    }
    if ((link->current_quantum_round < engine->checkpoint_round) && pdes_wwt.should_sync){
        printf("Checkpoint quantum round %lu is less than current quantum round %lu\n", engine->checkpoint_round, link->current_quantum_round);
        // Just continue until we reach the quantum, so no return and no assert and no reschedule
        return false;
    }else if(wwt_link_at_checkpoint_round(link)){
        // Hold this link at the round; fire the ONE engine-level checkpoint once EVERY link holds.
        link->ckpt_holding = true;
        bool all_holding = true;
        for (int i = 0; i < pdes_link_count(); i++){
            if (!pdes_link_at(i)->ckpt_holding){
                all_holding = false;
                break;
            }
        }
        if (all_holding){
            if (pdes_engine_schedule_checkpoint_bh(false)){
                printf("===========================scheduled checkpoint for quantum round %lu===========================\n", link->current_quantum_round);
            }else{
                printf("===========================already scheduled checkpoint, skipping===========================\n");
            }
        }
        // Reschedule the quantum check so we don't progress until we checkpoint
        // Making the wait longer as checkpoints are long by their nature and we can afford this overhead
        timer_mod(link->sync_check_timer, qemu_clock_get_ns(QEMU_CLOCK_REALTIME) + 10000000);
        return true;
    }else{
        printf("Current quantum round %lu has already passed checkpoint quantum round %lu, this should not happen\n", link->current_quantum_round, engine->checkpoint_round);
        assert(false && "Checkpoint quantum round should not be greater than current quantum round, if this assertion fails it means that there is an issue with how the checkpoint quantum round is being set or compared, needs to be fixed for correct checkpointing behavior");
        return true;
    }
}

static void wwt_sync_check(PDESLink *link){
    // Don't block but keep checking

    bool waiting = is_waiting_for_quanta(link);
    int64_t current_time = qemu_clock_get_ns(QEMU_CLOCK_VIRTUAL);

    while(waiting){
        // Poll for messages while waiting to avoid blocking message processing
        pdes_engine_poll(link);
        // Terminate from the main thread if the PROCESS may stop now (all links' handshakes
        // complete). Needed because Flexus is paused at the barrier and can't poll can_stop itself, and
        // because the peer that sent us CLEANUP/READY may have stopped sending further syncs — so we
        // must not spin waiting for a sync that will never come. Our own exit signal already went out:
        // the master's CLEANUP is in shm before cleanup_sent is set; a peer has already sent its READY.
        bool may_stop = pdes_engine_may_stop();
        if (may_stop){
            PDES_VLOG("WWT: exit handshake complete (master=%d), terminating.\n", pdes_engine_is_master());
#ifdef CONFIG_LIBQFLEX
            if (flexus_api.stop != NULL){
                /* terminateSimulation writes all.measurement.end.log then exit(0)s — does not return. */
                flexus_api.stop();
            }
#endif
            /* FW build (no libqflex): no Flexus to exit us. Tear down the engine and exit(0) so the
             * final coordinated checkpoint we just wrote is the last thing on disk — this replaces the
             * WormCache plugin's old premature exit(0) that dropped the last snapshot (999 vs 1000). */
            pdes_engine_destroy();
            exit(0);
        }
        waiting = is_waiting_for_quanta(link);
        if (waiting) {
            // Free the host core between polls — vCPUs are parked at the barrier during this
            // window, and 50 µs is noise against any real peer wait.
            g_usleep(50);
        }
    }
    // printf("WWT: Finished waiting for quanta for round %lu at virtual time %lu ns, proceeding with quantum sync.\n", link->current_quantum_round, current_time);
    if (waiting){
        // TODO remove this if
        // Reschedule check
        // printf("WWT: Still waiting for quanta for round %lu at virtual time %lu ns, rescheduling sync check.\n", link->current_quantum_round, current_time);
        timer_mod(link->sync_check_timer, qemu_clock_get_ns(QEMU_CLOCK_REALTIME) + 1);
        return;
    }
    // Finished waiting, can delete timer
    // get engine
    // TODO this part of checkpoint is to wwt specific, change later
    // TODO Add race condition lock so double checkpoint never happens (reason we double check needs_to_checkpoint)
    bool monitor_virtual_time_drift = pdes_wwt.should_sync && (!link->skip_boundry_check_after_checkpoint);
    link->skip_boundry_check_after_checkpoint = false;
    monitor_virtual_time_drift = pdes_wwt.should_sync; // TODO remove the above and always check later
    if (monitor_virtual_time_drift){
        if (link->current_quantum_round > 4){
            int64_t universal_time = get_universal_virtual_time();
            int64_t expected_time = get_quantum_time_universal(link, link->current_quantum_round);
            int64_t drift = universal_time - expected_time;
            int64_t bound = wwt_drift_bound_ns();
            if (drift != 0) {
                printf("[DRIFT] round=%lu universal=%ld expected=%ld drift=%ld bound=%ld mode=%s\n",
                       link->current_quantum_round, universal_time, expected_time, drift, bound,
                       icount_enabled() ? "sequential" : "parallel");
            }
            if (!wwt_within_drift(universal_time, expected_time)) {
                printf("Drift exceeds bound: universal=%ld expected=%ld round=%lu drift=%ld bound=%ld mode=%s\n",
                       universal_time, expected_time, link->current_quantum_round, drift, bound,
                       icount_enabled() ? "sequential" : "parallel");
                printf("current real virtual time is %lu\n", qemu_clock_get_ns(QEMU_CLOCK_VIRTUAL));
                assert(false && "Virtual time drifted past allowed bound (0 in sequential, PWQ in parallel).");
            }
        }
    }

    if(sync_checkpoint_check(link)){
        return;
    }

    timer_free(link->sync_check_timer);
    link->sync_check_timer = NULL;

    // The exit decision (master broadcasting CTRL_CLEANUP once self_ready && all peers ready) lives
    // entirely in send_sync now — nothing to do here.

    link->current_quantum_round++;
    link->finished_quantum = false;




    // Schedule next quantum

    // TODO make these quantum rounds into macros

    // TODO add this for parallel mode:  this seems to be empty time passed with no instruction after quantum. the boundry is still kept, due to how timers are set but this needs to be addressed


    // Compute the next time for quantum
    int64_t next_quantum_time = link->current_quantum_round * link->quantum_ns;
    // Transform it to local time
    int64_t next_quantum_time_local = next_quantum_time + pdes_engine_get()->vt_base;
    timer_mod(link->quantum_timer, next_quantum_time_local);
    // call play to resume
    PDES_VLOG("WWT: Finished quantum %lu at virtual time %lu ns and universal time %lu ns.\n", link->current_quantum_round - 1, current_time, get_universal_virtual_time());
    if(pdes_wwt.should_sync){
        pdes_play(link);
    }
}

void quanta_sync(PDESLink *link){
    // Sends sync, pauses and waits for others sync, then resumes
    link->finished_quantum = true;
    // printf("WWT: Sent sync for quantum %lu at virtual time %lu ns and universal time %lu ns.\n", link->current_quantum_round, qemu_clock_get_ns(QEMU_CLOCK_VIRTUAL), get_universal_virtual_time());

    /* Flip pause FIRST so the main-thread warp path
     * (icount_start_warp_timer in main_loop_wait) sees the engine paused
     * and returns early — otherwise it can advance qemu_icount_bias by the
     * deadline to the next virtual timer (e.g. a deferred message timer)
     * while we're still inside pdes_engine_poll on this thread, producing
     * drift on the order of one VIRTUAL deadline (~hundreds of µs).
     * Pause is flag-only; processing inbound messages under pause is safe. */
    if(pdes_wwt.should_sync){
        pdes_pause(link);
    }
    pdes_engine_poll(link);
    // same using is_waiting_for_quanta as setup, as its the same logic
    int64_t current_time = qemu_clock_get_ns(QEMU_CLOCK_VIRTUAL);
    time_test = current_time;
    // if (link->current_quantum_round > 1){
    //     int64_t expected_time = (link->current_quantum_round ) * link->quantum_ns;
    //     int64_t universal_time = get_universal_virtual_time();


    //     if (link->current_quantum_round==1){
    //         // There might be a time difference due to the internal qemu clock skipping a constant amount
    //         int64_t time_diff = universal_time - expected_time;
    //         printf("WWT: Time difference between universal time and expected time for quantum %lu is %ld ns.\n", link->current_quantum_round, time_diff);
    //         // add this to the variable we have for bias : vt_base
    //         // TODO revisit this logic and verify it
    //         pdes_engine_get()->vt_base -= time_diff;
    //     }else if(pdes_wwt.should_sync){
    //         if (expected_time != universal_time) {
    //             printf("Current time %lu is not the same as expected time %lu at round %lu, this should not happen\n", universal_time, expected_time, link->current_quantum_round);
    //         }
    //         assert (universal_time == expected_time && "Current time should be greater than or equal to expected time at the start of quanta_sync, if this assertion fails it means that the host time poll of the underlying engine is causing issues with the timing of the quanta sync, needs to be fixed for better sync performance");
    //     }
    // }
    // Pause any progress before we decide if we need to send in sync and other communications

    // TODO DOCUMENT THIS MORE: for any operation between nodes that can have potential race conditions, it should be done after pause (to prevent race in node) but before send synnc (to prevent race in the other node)
    // TODO add a lock to engine and everything that needs it. notify neighbor is a good example



    PDES_VLOG("WWT: going to pause for quantum %lu at virtual time %lu ns and universal time %lu ns.\n", link->current_quantum_round, current_time, get_universal_virtual_time());

    // All control signals (checkpoint + exit handshake) ride the sync, so we emit one every quantum
    // even when sync is off — otherwise an off node could never deliver a checkpoint/exit signal.
    // TODO: when sync is off, only emit a sync when it actually carries a CTRL_* flag, to avoid
    // flooding long sync-off phases (e.g. boot) with empty syncs.
    send_sync(link);




    // Create a timer to check sync status without blocking
    assert(link->sync_check_timer == NULL && "Sync check timer should be NULL before creating");
    link->sync_check_timer = timer_new_ns(QEMU_CLOCK_REALTIME, (QEMUTimerCB *)wwt_sync_check, link);
    // Schedule first check immidiately and then reschedule inside the callback until sync is done
    timer_mod(link->sync_check_timer, qemu_clock_get_ns(QEMU_CLOCK_REALTIME) + 1);




    // Reset for next quantum
    // Do not set to 0, as if we have processed the next quantum's sync it will cause deadlock (i.e. the other qemu goes to end and waits while we are getting done processing this sync)

    // printf("WWT: Starting quantum %lu at virtual time %lu ns.\n", link->current_quantum_round, get_universal_virtual_time());
}
