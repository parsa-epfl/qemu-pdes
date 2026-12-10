#include "qemu/osdep.h"
#include "trace/trace-net.h"
#include "net/pdes-engine.h"
#include "net/pdes-log.h"
#include "net/pdes-communicator.h"
#include "qemu/main-loop.h"
#include "sysemu/runstate.h"
#include "include/migration/snapshot.h"
#include "include/sysemu/runstate.h"
#include "net/pdes-checkpoint.h"
#include "migration/snapshot.h"
#include "sysemu/cpu-timers.h"
#include "hw/core/cpu.h"
#include "migration/bxdb_checkpoint.h"

#ifdef CONFIG_LIBQFLEX
#include "middleware/libqflex/libqflex-legacy-api.h"
#endif

// The ONE global causality engine of this process. Links register here; every process-wide
// decision (pause, checkpoint, exit) reads/writes this struct — never per-link copies.
static PDESEngine pdes_engine = {0};

PDESEngine *pdes_engine_get(void){
    return &pdes_engine;
}

PDESEngine *pdes_engine_create(bool master, bool phantom){
    if (pdes_engine.links == NULL){
        pdes_engine.links = g_ptr_array_new();
        // Machine-level flags check in from the FIRST netdev's options.
        // TODO: deliver machine/strategy/engine-level values once via a separate plugin/config
        // channel instead of repeating them per -netdev.
        pdes_engine.master = master;
        pdes_engine.phantom = phantom;
        pdes_engine.vt_base = qemu_clock_get_ns(QEMU_CLOCK_VIRTUAL);   // soft seed; finalized at first setup_wwt

        // A phantom process (no measurement output) is always ready to exit — it rides CTRL_CLEANUP.
        if (phantom) qatomic_set(&pdes_engine.self_ready, true);
    } else {
        // Machine-level flags must be identical on every -netdev of this process.
        assert(pdes_engine.master == master &&
               "PDES master flag differs between netdevs of one process (must be machine-uniform)");
        assert(pdes_engine.phantom == phantom &&
               "PDES phantom flag differs between netdevs of one process (must be machine-uniform)");
    }
    return &pdes_engine;
}

// Machine flag lives on the engine (checked in at registration), never per link.
bool pdes_engine_is_master(void){
    return pdes_engine.master;
}

/* Process paused = any link paused. One acquire load of the count pdes_pause/pdes_play keep
 * (single writer, main thread); the per-link flags stay the source of truth for the edges. */
bool pdes_engine_paused(void){
    return qatomic_load_acquire(&pdes_engine.paused_links) != 0;
}

/* Exit gate. The process terminates when every link's machine reached its end state.
 * Master process: AND of cleanup_sent over ALL links (reports arrive uniformly on every link,
 * a local peer's included). Peer process: cleanup_received on any link. */
bool pdes_engine_may_stop(void){
    if (pdes_link_count() == 0) return true;
    if (pdes_engine_is_master()){
        for (int i = 0; i < pdes_link_count(); i++){
            if (!qatomic_read(&pdes_link_at(i)->cleanup_sent)) return false;
        }
        return true;
    }
    for (int i = 0; i < pdes_link_count(); i++){
        if (qatomic_read(&pdes_link_at(i)->cleanup_received)) return true;
    }
    return false;
}

/* Init-warm handshake: every link's peer has sent CTRL_CKP_INIT (emission is uniform — every
 * machine reports on every link, so a local pair's endpoints report to each other). */
bool pdes_engine_init_peers_ready(void){
    int inits = 0;
    for (int i = 0; i < pdes_link_count(); i++){
        inits += pdes_link_at(i)->init_flag;
    }
    return inits >= pdes_link_count();
}

/* Master CLEANUP release: total READY (or post-checkpoint CKP_DONE) reports across all links
 * vs the number of links — reports arrive uniformly on every link, a local peer's included. */
bool pdes_engine_peers_done(void){
    bool fw_exit = pdes_engine.fw_exit_after_checkpoint;
    int done = 0;
    for (int i = 0; i < pdes_link_count(); i++){
        PDESLink *link = pdes_link_at(i);
        done += fw_exit ? qatomic_read(&link->ckp_done_peers)
                        : qatomic_read(&link->ready_peers);
    }
    return done >= pdes_link_count();
}


// TODO clean this up, destroying needs clean up
void destroy_strategy(void){
    for (int i = 0; i < pdes_link_count(); i++){
        PDESLink *link = pdes_link_at(i);
        if (link->sync_check_timer != NULL){
            timer_free(link->sync_check_timer);
            link->sync_check_timer = NULL;
        }
    }
}
void pdes_engine_destroy(void) {
    // N netdevs each call cleanup; the teardown/exit below must run once per process.
    if (pdes_engine.terminated) return;
    pdes_engine.terminated = true;
    for (int i = 0; i < pdes_link_count(); i++) {
        PDESLink *link = pdes_link_at(i);
        trace_pdes_link_stats(i, link->shm_send_name, link->tx_frames, link->tx_bytes, link->rx_frames, link->rx_bytes, get_universal_virtual_time());
    }
    // Additive, log-only: report cumulative guest data moved over the PDES wire (bytes + #chunks).
    // Gated — only when QFLEX_MEASURE_DATA_MOVEMENT is set (generate-test-communication); off normally.
    if (pdes_data_measure_enabled()) {
        uint64_t bs = 0, ms = 0, br = 0, mr = 0;
        pdes_comm_get_data_stats(&bs, &ms, &br, &mr);
        printf("[PDES-WIRE] data_bytes_sent=%llu data_msgs_sent=%llu data_bytes_recv=%llu data_msgs_recv=%llu\n",
               (unsigned long long)bs, (unsigned long long)ms, (unsigned long long)br, (unsigned long long)mr);
        fflush(stdout);
    }
    // By the time we tear down, our exit signal (READY as a peer, or CLEANUP as the master) has
    // already gone out on a sync — nothing left to announce here.
    // Sanity count: nonzero is NORMAL at a timing-window end (the window terminates mid-stream);
    // it is NOT a checkpoint drop — those are persisted by pdes_drain before the save.
    if (pdes_inflight_count() > 0) {
        printf("[CKPT-INFLIGHT] exiting with %d undelivered scheduled messages (expected at window end)\n",
               pdes_inflight_count());
    }
    if(pdes_engine.needs_to_checkpoint){
        pdes_engine_schedule_checkpoint_bh(true);
    }else{
        destroy_strategy();
#ifdef CONFIG_LIBQFLEX
        libqflex_stop("Simulation terminated by flexus.");
#endif
        bxdb_ckpt_shutdown();   // last checkpoint is on disk by now; flush the DB before exit
        exit(0);
    }
}


// TX stack: guest app send() -> guest kernel net stack -> guest NIC driver (virtio-net/e1000: TX ring + doorbell MMIO) -> vmexit -> qemu NIC device model TX -> qemu net core (qemu_send_packet to peer nc) -> pdes_net_receive -> wwt_send | send_sync (barrier) -> [HERE pdes_engine_send: enqueue + full-ring retry] -> pdes_comm_send -> shm ring
int pdes_engine_send(PDESLink *link, Message *msg) {
    /* TODO: Add your PDES decision logic here */
    int ret;
    while ((ret = pdes_comm_send(link->comm, msg)) == -EAGAIN) {
        // Full ring: its reader may be a link of this very process, whose poll timer shares our
        // blocked main loop — run every local poll inline (a remote reader drains itself).
        for (int i = 0; i < pdes_link_count(); i++) {
            pdes_engine_poll(pdes_link_at(i));
        }
        usleep(1);
    }
    return ret;
}


/* Master-side round commit at ARM time: the next round no announcing link has sent yet — the
 * highest current (aligned) round, +1 if any link already sent this round's sync (a flag can only
 * ride the next one). For one link this equals the old commit-at-announce semantics exactly. */
static uint64_t pdes_engine_commit_round(void){
    uint64_t commit_round = 0;
    bool sent_this_round = false;
    for (int i = 0; i < pdes_link_count(); i++){
        PDESLink *link = pdes_link_at(i);
        if (link->current_quantum_round > commit_round) commit_round = link->current_quantum_round;
        if (link->finished_quantum) sent_this_round = true;
    }
    return commit_round + (sent_this_round ? 1 : 0);
}

void initiate_checkpoint_master(void *context){
    printf("Master initiating checkpoint after receiving initiation message from neighbor...\n");
    if (!pdes_engine_is_master()){
        assert(false && "Only master should receive checkpoint initiation callback");
    }
    printf("Master initiating systemic snapshot save for checkpoint initiation...\n");
    save_snapshot("init_warmed",
                true, NULL, false, NULL, SNAPSHOT_FORMAT_EXTERNAL_INCREMENTAL_BASE, NULL);
    qemu_bh_delete(pdes_engine.checkpoint_bh);
    printf("Master completed systemic snapshot save for checkpoint initiation.\n");

    return;
}
// Master-side: stage a master-initiated checkpoint of the given name for ALL peers. The name is a
// parameter (NOT hardcoded to init_warmed) so this is the general "master tells peers to checkpoint"
// entry point — send_sync then rides CTRL_CKP_REQUEST + this name on the committed round's barrier
// and each peer adopts it and checkpoints at the agreed round.
// Arm-time reset of every link's announce/hold latches (HEAD reset notified_neighbors at arm): a
// re-arm landing between save_snapshot's return and the rewake would otherwise never announce.
static void pdes_engine_reset_link_latches(void){
    for (int i = 0; i < pdes_link_count(); i++){
        pdes_link_at(i)->notified_neighbors = false;
        pdes_link_at(i)->ckpt_holding = false;
    }
}

void set_checkpoint_values_for_master(const char *snapshot_name){
    // Idempotent: init-ready can be observed by more than one path (a late CTRL_CKP_INIT after the
    // master's own savevm attempt already armed) — arming twice would re-commit the round.
    if (pdes_engine.needs_to_checkpoint) return;
    PDES_VLOG("Master is already initialized, initiating checkpoint immediately.\n");
    pdes_engine_reset_link_latches();
    pdes_engine.needs_to_checkpoint = true;
    pdes_engine.checkpoint_format = SNAPSHOT_FORMAT_EXTERNAL_INCREMENTAL_BASE;
    snprintf(pdes_engine.checkpoint_name, sizeof(pdes_engine.checkpoint_name), "%s", snapshot_name);
    pdes_engine.checkpoint_round = pdes_engine_commit_round();
    pdes_engine.round_committed = true;
    PDES_VLOG("Setting checkpoint values for master, snapshot name: %s, format: %d, round: %lu\n",
           pdes_engine.checkpoint_name, pdes_engine.checkpoint_format, pdes_engine.checkpoint_round);
    // init_warmed is the last coordinated checkpoint of the init phase: flag it final so CTRL_CKP_FINAL
    // rides the request. Every node (master + peers, including a phantom peer) then writes it and joins the
    // exit handshake, instead of the master destroying the engine and exiting while peers block in sync and
    // get SIGKILLed. The master broadcasts CTRL_CLEANUP only once it has every node's CTRL_CKP_DONE
    // (set post-save), so no node is torn down mid-write.
    if (strcmp(snapshot_name, "init_warmed") == 0){
        pdes_engine.fw_exit_after_checkpoint = true;
    }
}

// RX stack: shm ring -> pdes_comm_recv -> pdes_engine_poll -> [HERE process_message: intake + CTRL bits] -> wwt_recivied_callback -> process_message_at_virtual_time -> pdes_recv_callback -> qemu net core (qemu_send_packet) -> qemu NIC device model RX (DMA into guest ring + IRQ) -> guest NIC driver ISR -> guest kernel net stack -> guest app recv()
void process_message(PDESLink *link, Message *msg) {

    // Make sure the message goes up the chain before doing anything else
    wwt_recivied_callback(link, msg);

    // All control signals ride the sync (CTRL_* bits in the byte at offset sizeof(round)); they are
    // therefore consumed at the quantum barrier when sync is on, and immediately (via the poll) when
    // off. The checkpoint REQUEST (CTRL_CKP_REQUEST) is handled in wwt_recivied_callback (already
    // run above); here we handle the exit handshake + checkpoint-init effects.
    if (msg->type == MSG_TYPE_SYNC){
        uint8_t ctrl = (msg->len > sizeof(uint64_t)) ? msg->data[sizeof(uint64_t)] : 0;
        if (ctrl & CTRL_CKP_INIT){
            link->init_flag++;
            // Fire once every link's peer is ready AND the master itself is (master_init);
            // set_checkpoint_values_for_master is idempotent, so a late duplicate can't re-arm.
            if (pdes_engine_is_master() && pdes_engine_get()->master_init && pdes_engine_init_peers_ready()){
                set_checkpoint_values_for_master("init_warmed");
            }
        }
        if ((ctrl & CTRL_READY) && pdes_engine_is_master()){
            qatomic_inc(&link->ready_peers);   // a peer's Flexus is ready to stop
        }
        if ((ctrl & CTRL_CKP_DONE) && pdes_engine_is_master()){
            qatomic_inc(&link->ckp_done_peers);   // a peer's coordinated checkpoint is on disk
        }
        if (ctrl & CTRL_CLEANUP){
            qatomic_set(&link->cleanup_received, true);   // master says: terminate
        }
    }

}

// RX stack: shm ring -> pdes_comm_recv -> [HERE pdes_engine_poll: drain this link's recv ring] -> process_message -> wwt_recivied_callback -> process_message_at_virtual_time -> pdes_recv_callback -> qemu net core (qemu_send_packet) -> qemu NIC device model RX (DMA into guest ring + IRQ) -> guest NIC driver ISR -> guest kernel net stack -> guest app recv()
void pdes_engine_poll(void *opaque) {
    PDESLink *link = opaque;

    while(true){
        Message msg;
        int res = pdes_comm_recv(link->comm, &msg);
        if (res == NO_MESSAGE) {
            // No message to process
            break;
        } else if (res < 0 ) {
            // Error occurred while polling
            fprintf(stderr, "Error polling for messages: %d\n", res);
            break;
        } else {
            // Message received, process it
            process_message(link, &msg);
        }
    }
    // TODO add a flag so that when calling this manually we don't reschedule again and again
    // schedule_poll(link);
}

void schedule_poll(void *opaque){
    // getting rid of poll here
    printf("!!!!!!!!!!! should not be called TODO be removed !!!!!!!!!!!\n");
    PDESLink *link = opaque;
    timer_mod(link->msg_rec_poll_timer, qemu_clock_get_ns(QEMU_CLOCK_HOST)+5000000);
}

/* Flag-only cooperative pause of ONE link, engine-level edge decision by checking all links: never
 * stop vCPU threads here (we're on a virtual-time timer; vm_stop would freeze the recovery timer).
 * PWQ-side gates in dynamic_barrier.c (MTTCG) and tcg-accel-ops-rr.c (RR) read pdes_engine_paused.
 * Per-link flag, single writer (main thread), release stores — a play on another link can never
 * negate this link's pause. Flexus pauses only on the process's 0->1 edge. */
void pdes_pause(void *opaque){
    PDESLink *link = opaque;
    if (qatomic_read(&link->paused)) return;
    bool first = !pdes_engine_paused();   // edge over the OTHER links, before publishing ours
    qatomic_store_release(&link->paused, true);
    qatomic_store_release(&pdes_engine.paused_links, pdes_engine.paused_links + 1);
    if (first){
#ifdef CONFIG_LIBQFLEX
        if (flexus_api.pause != NULL){
            flexus_api.pause();
        }else if(flexus_api.stop != NULL){
            assert(false && "Flexus resume API is not implemented, but stop API is implemented, this should not happen as both should be implemented together");
        }
#endif
    }
}


void pdes_play(void *opaque){
    PDESLink *link = opaque;
    if (!qatomic_read(&link->paused)) return;   // a link that never paused cannot negate another's pause
    qatomic_store_release(&link->paused, false);
    qatomic_store_release(&pdes_engine.paused_links, pdes_engine.paused_links - 1);
    if (!pdes_engine_paused()){                 // last-link edge: no link paused anymore
#ifdef CONFIG_LIBQFLEX
        if (flexus_api.resume != NULL){
            flexus_api.resume();
        }else if(flexus_api.stop != NULL){
            assert(false && "Flexus resume API is not implemented, but stop API is implemented, this should not happen as both should be implemented together");
        }
#endif
    }
}



// Persist every link's in-flight traffic across the snapshot. The barrier guarantees nothing with
// delivery-ts <= the boundary is pending, but messages sent DURING the checkpoint round deliver in the
// next round (ts=send+latency) — those are real wire state and must survive the cut. Drain the recv
// rings first so sync=false saves (boot) don't leave unconsumed messages behind either.
int pdes_drain(const char *snapshot_name, SnapshotFormat format) {
#ifdef CONFIG_LIBQFLEX
    assert(format == SNAPSHOT_FORMAT_EXTERNAL_INCREMENTAL_BASE && "qemu fork: pdes_drain only supports SNAPSHOT_FORMAT_EXTERNAL_INCREMENTAL_BASE");
#endif
    (void)format;
    for (int i = 0; i < pdes_link_count(); i++){
        PDESLink *link = pdes_link_at(i);
        pdes_engine_poll(link);   // loops until the ring is empty; residue becomes scheduled deliveries
        if (link->deferred_normal && !g_queue_is_empty(link->deferred_normal)) {
            // These are NOT persisted — saving now would silently drop them. Fail the savevm loudly.
            printf("[CKPT-INFLIGHT] %s: ERROR link %d has %u messages parked in deferred_normal at save (pre-first-sync gate) — aborting snapshot to avoid dropping them\n",
                   snapshot_name, i, g_queue_get_length(link->deferred_normal));
            return -1;
        }
    }
    for (int i = 0; i < pdes_link_count(); i++){
        PDESLink *link = pdes_link_at(i);
        trace_pdes_link_stats(i, link->shm_send_name, link->tx_frames, link->tx_bytes, link->rx_frames, link->rx_bytes, get_universal_virtual_time());
        int count = pdes_inflight_count_link(link);
        if (count > 0) {
            printf("[CKPT-INFLIGHT] %s: link %d saving %d undelivered messages\n", snapshot_name, i, count);
            if (pdes_inflight_save_json(snapshot_name, link) < 0) return -1;
            continue;
        }
        // Remove any stale json from a previous run of this snapshot name, so a re-run can never
        // restore another run's in-flight traffic.
        char *stale = get_json_file_name_link(snapshot_name, i);
        unlink(stale);
        g_free(stale);
        printf("[CKPT-INFLIGHT] %s: link %d none in flight\n", snapshot_name, i);
    }
    return 0;
}

/* Savevm defer: arm the engine and return true (caller defers to the quantum barrier); false when
 * there is no PDES or a checkpoint is already armed (caller proceeds into the real save path).
 * Master arm commits the round; a peer's own arm (FW placeholder) stays uncommitted — the master's
 * CTRL_CKP_REQUEST overwrites name/format and commits the round on adoption, as before. */
bool pdes_savevm_defer(const char *name, SnapshotFormat format){
    if (pdes_link_count() == 0) return false;
    if (pdes_engine.needs_to_checkpoint) return false;
    // Rounds are only comparable across links when their quanta AND time frames match;
    // checkpointing is the one place that needs the alignment, so enforce it here, not on every config.
    for (int i = 1; i < pdes_link_count(); i++){
        assert(pdes_link_at(i)->quantum_ns == pdes_link_at(0)->quantum_ns &&
               "multi-link checkpoint requires equal link latencies (quantum per link)");
    }
    pdes_engine_reset_link_latches();
    pdes_engine.needs_to_checkpoint = true;
    snprintf(pdes_engine.checkpoint_name, sizeof(pdes_engine.checkpoint_name), "%s", name ? name : "snapshot");
    pdes_engine.checkpoint_format = format;
    if (pdes_engine_is_master()){
        pdes_engine.checkpoint_round = pdes_engine_commit_round();
        pdes_engine.round_committed = true;
    }
    PDES_VLOG("Savevm: checkpoint requested with name %s and format %d\n", name ? name : "snapshot", format);
    return true;
}

/* Loadvm side: restore each link's own in-flight file with that link's delivery callback. */
int pdes_engine_restore_inflight(const char *name){
    int total = 0;
    for (int i = 0; i < pdes_link_count(); i++){
        int ret = pdes_inflight_restore_and_schedule_link(name, pdes_link_at(i));
        if (ret < 0) return ret;
        total += ret;
    }
    return total;
}

/* The ONE engine-level checkpoint bh: N links reaching the committed round must produce exactly one
 * save_snapshot. Returns true if it scheduled (false: already scheduled). */
bool pdes_engine_schedule_checkpoint_bh(bool exit_after){
    if (pdes_engine.checkpoint_bh == NULL){
        pdes_engine.checkpoint_bh = qemu_bh_new(create_checkpoint_bh, (void *)(uintptr_t)exit_after);
        qemu_bh_schedule(pdes_engine.checkpoint_bh);
        return true;
    }
    return false;
}

void pdes_engine_clear_checkpoint_bh(void){
    if (pdes_engine.checkpoint_bh != NULL){
        qemu_bh_delete(pdes_engine.checkpoint_bh);
        pdes_engine.checkpoint_bh = NULL;
    }
}

/* FW run complete (WormCache took its final periodic snapshot): arm exit-after-checkpoint on the
 * master so the final coordinated checkpoint drives the exit handshake. */
void pdes_engine_fw_complete(void){
    if (pdes_engine_is_master()) pdes_engine.fw_exit_after_checkpoint = true;
}




void finish_initiate_checkpoint(void){
    PDES_VLOG("initiate_checkpoint signalled\n");
    if (pdes_engine_is_master()){
        pdes_engine.master_init = true;
        // Uniform reporting: the master's readiness rides its links too (a master recipient counts
        // every link's report — so a local pair's endpoints satisfy each other's count).
        qatomic_set(&pdes_engine.ckp_init, true);
        if (pdes_engine_init_peers_ready()){
            PDES_VLOG("Master received checkpoint initiation message, initiating checkpoint immediately.\n");
            // Make sure neighbors know they can checkpoint at end of quantum
            // and set flags for our selves as well
            set_checkpoint_values_for_master("init_warmed");
            PDES_VLOG("Master announced the checkpoint request on the next sync, waiting for the neighbors to checkpoint.\n");
        }else{
            PDES_VLOG("Master received checkpoint initiation message, but init flag is not set, marking master as ready and waiting for next checkpoint initiation message.\n");
        }
    }else{
        // Machine fact: this machine is ready to checkpoint. Each link announces it
        // on its own next sync (CTRL_CKP_INIT via its ckp_init_sent latch).
        qatomic_set(&pdes_engine.ckp_init, true);
        PDES_VLOG("Checkpoint init queued on sync for master.\n");
    }
}

bool can_stop(void){
    /* Runs on the Flexus thread. Record that this process's Flexus is ready to stop (send_sync reads
     * this on the main thread to emit CTRL_READY / CTRL_CLEANUP) and report whether we may terminate
     * yet. Never blocks: the master terminates once it has broadcast CLEANUP on every link, a
     * peer once it has received it. qatomic because send_sync/process_message touch these on the main
     * thread. */
    qatomic_set(&pdes_engine.self_ready, true);
    return pdes_engine_may_stop();
}
