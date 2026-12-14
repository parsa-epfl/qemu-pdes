#ifndef NET_PDES_ENGINE_H
#define NET_PDES_ENGINE_H

#include <stdint.h>
#include <stddef.h>
#include "net/pdes-communicator.h"
#include "qemu/timer.h"
#include "migration/snapshot.h"

typedef struct PDESEngine PDESEngine;
typedef struct PDESWWT PDESWWT;
typedef struct PDESLink PDESLink;
typedef struct MessageReceiveContext MessageReceiveContext;

typedef void (*PDESFinalRecvCallback)(void *opaque, const uint8_t *data, size_t len);


// One PDES connection endpoint (one per pdes netdev). Everything that IS the connection lives
// here: its rings and identity, its latency, its time frame, its handshake and sync state.
// The WWT strategy functions operate on a link; they own no copy of its data.
struct PDESLink {
    // transport
    PDESCommunicator *comm;     // this link's OWN pair of SPSC rings
    char *shm_send_name;        // ring identity (one owner per ring, asserted at register)
    char *shm_recv_name;
    int link_idx;               // own position in the engine's link list (set at register)
    uint64_t tx_frames, tx_bytes, rx_frames, rx_bytes;   // guest frames carried by this link (trace: pdes_link_*)
    int64_t latencyns;          // one-way wire latency of THIS connection
    PDESFinalRecvCallback recv_cb;   // guest-facing delivery (netdev)
    void *recv_opaque;
    QEMUTimer *msg_rec_poll_timer;
    bool has_first_sync;        /* gate: open once our first sync is sent AND peer's received */
    bool sent_first_sync;       /* our setup_wwt has checked in the VT base and sent sync */
    bool received_first_sync;   /* we've received the peer's first sync */
    GQueue *deferred_normal;    /* NORMAL msgs parked while the gate is shut (Message* copies) */
    bool paused;                // written only by the main thread; read with acquire by CPU gates

    // per-connection CTRL handshake state (wire events this link saw/sent)
    int init_flag;              // CTRL_CKP_INITs received on THIS link (master side)
    int ready_peers;            // CTRL_READYs received on this link (master side)
    bool cleanup_sent;
    bool cleanup_received;
    bool ready_sent;            // peer once-latch for CTRL_READY (main thread)
    bool ckp_done_sent;         // peer once-latch for CTRL_CKP_DONE (fact = engine->ckp_done)
    int  ckp_done_peers;        // CTRL_CKP_DONEs received on this link (master side)
    bool ckp_init_sent;         // peer once-latch for CTRL_CKP_INIT (fact = engine->ckp_init)

    // this link's sync state under the WWT strategy (the strategy functions act on it)
    int64_t quantum_ns;         // MNQ of this link = its wire latency (genuinely per link)
    QEMUTimer *setup_timer;
    QEMUTimer *quantum_timer;
    // Timer to check sync status without blocking
    QEMUTimer *sync_check_timer;
    GHashTable *sync_counts;
    uint64_t current_quantum_round;
    bool finished_quantum;
    bool notified_neighbors;    // announce latch: this link's sync carried CTRL_CKP_REQUEST
    bool ckpt_holding;          // parked at the committed checkpoint round; self-clears on rewake
    // Special bool: if we checkpointed: since it can move time by qemu for all nodes: don't do boundry check : TODO clean this check up later
    bool skip_boundry_check_after_checkpoint;
};

// The global causality engine: ONE per process. Owns the collection of links and every
// process-wide fact — machine flags, pause aggregation, the armed checkpoint, exit state.
struct PDESEngine {
    GPtrArray *links;        // of PDESLink*
    QEMUBH *checkpoint_bh;   // the ONE engine-level create_checkpoint_bh
    bool terminated;         // destroy/exit-once latch

    // Machine-level flags (whole process, not per link): checked in from the first netdev's
    // options at registration; later netdevs must match.
    // TODO: deliver machine/strategy/engine-level values once via a separate plugin/config channel
    // instead of repeating them per -netdev.
    bool master;
    bool phantom;

    // This process's Flexus/FW is done (qatomic: set from the Flexus thread via can_stop). Seeded
    // true for a phantom process — always ready to exit, it just rides the master's CTRL_CLEANUP.
    bool self_ready;
    // Machine facts of the checkpoint handshake (announced per link via the *_sent latches):
    // this machine's coordinated checkpoint is on disk (set ONLY post-save in create_checkpoint_bh),
    // and this machine is warmed and ready to checkpoint (init-warm; set on every machine).
    bool ckp_done;
    bool ckp_init;
    // The machine's virtual-time base: universal VT = local VT - vt_base. A machine variable —
    // peers' virtual times differ per link, but we only ever use OUR OWN virtual time. Soft-seeded
    // at engine create, finalized at the first link's setup (later setups assert equality).
    int64_t vt_base;
    bool vt_base_set;
    int paused_links;           // count of links with paused set; pdes_engine_paused() reads only this
    // Master's own init-warm readiness (its savevm arrived / plugin fired).
    bool master_init;
    // FW (WormCache) exit: the armed checkpoint is the last FW snapshot; after writing it the node
    // joins the CTRL_READY/CTRL_CLEANUP handshake instead of exiting early.
    bool fw_exit_after_checkpoint;

    // Armed checkpoint spec (one save_snapshot per process). round_committed marks the round final:
    // committed at arm on the master (a round no announcing link has sent yet), adopted from the
    // announcement on peers. Comparable across links only when their quanta and vt_base frames
    // align — asserted at pdes_savevm_defer, the one place that needs it.
    bool needs_to_checkpoint;
    char checkpoint_name[10006];
    SnapshotFormat checkpoint_format;
    uint64_t checkpoint_round;
    bool round_committed;
};

PDESEngine *pdes_engine_get(void);

/* Once-init of the global engine (first netdev registration); later calls assert the machine
 * flags match. Idempotent by design — there is exactly one engine per process. */
PDESEngine *pdes_engine_create(bool master, bool phantom);
void pdes_engine_destroy(void);
int pdes_engine_send(PDESLink *link, Message *msg);
void pdes_engine_poll(void *opaque);

// TODO this needs to move to a proper library and its own thread
void schedule_poll(void *opaque);


void pdes_pause(void *opaque);
void pdes_play(void *opaque);

// Link lifecycle + registry (the engine owns the list; one PDESLink per pdes netdev).
PDESLink *pdes_link_create(const char *shm_send, const char *shm_recv, int64_t latencyns,
                           PDESFinalRecvCallback cb, void *opaque);
int pdes_link_count(void);
PDESLink *pdes_link_at(int i);
void pdes_link_register(PDESLink *link);
void pdes_link_check_unique(const char *shm_send, const char *shm_recv);
bool pdes_link_has_remote_peer(void);

// Engine-level decisions (process-wide causality/coordination). See definitions for exact gates.
bool pdes_engine_paused(void);
bool pdes_engine_is_master(void);
bool pdes_engine_may_stop(void);
bool pdes_engine_init_peers_ready(void);
bool pdes_engine_peers_done(void);
void set_checkpoint_values_for_master(const char *snapshot_name);
bool pdes_savevm_defer(const char *name, SnapshotFormat format);
int pdes_engine_restore_inflight(const char *name);
void pdes_engine_fw_complete(void);
bool pdes_engine_schedule_checkpoint_bh(bool exit_after);
void pdes_engine_clear_checkpoint_bh(void);

// drain: flush + persist every link's in-flight traffic before the one savevm
int pdes_drain(const char *snapshot_name, SnapshotFormat format);






// WWT specific: TODO move to its own headr file later
// The strategy: ONE instance per process, created at the FIRST netdev registration only (later
// registrations just add links). Holds strategy-level facts, never per-link state.
struct PDESWWT{
    bool initialized;
    // Strategy-level: checked in from the first netdev's sync= option; later netdevs must match.
    // TODO: deliver machine/strategy/engine-level values once via a separate plugin/config channel
    // instead of repeating them per -netdev.
    bool should_sync;
};

PDESLink *pdes_engine_wwt_create(
    const char *shm_send,
    const char *shm_recv,
    bool sync,
    int64_t latencyns,
    PDESFinalRecvCallback cb,
    void *opaque,
    bool master,
    bool phantom
);
void setup_wwt(PDESLink *link);
void send_sync(PDESLink *link);
void finish_quantum(PDESLink *link);
int wwt_send(PDESLink *link, const uint8_t *data, size_t len);
void wwt_recivied_callback(void *opaque, Message *msg);
bool is_waiting_for_quanta(PDESLink *link);
void quanta_sync(PDESLink *link);





// Utility functions

struct MessageReceiveContext {
    PDESFinalRecvCallback recv_cb;
    void *recv_opaque;
    Message msg;
    QEMUTimer *one_time_poll_timer;
    int64_t timestamp_ns;
    PDESLink *owner;   // link this delivery belongs to (per-link in-flight accounting)
};

void process_message_at_virtual_time(MessageReceiveContext *opaque);

int64_t get_universal_virtual_time(void);
void sync_count_increment(GHashTable *table, uint64_t round);
int sync_count_get(GHashTable *table, uint64_t round);
void finish_initiate_checkpoint(void);

void destroy_strategy(void);
bool can_stop(void);

#endif
