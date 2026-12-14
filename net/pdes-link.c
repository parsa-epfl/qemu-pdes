#include "qemu/osdep.h"
#include "net/pdes-communicator.h"
#include "net/pdes-checkpoint.h"
#include "net/pdes-engine.h"
#include "qemu/main-loop.h"
#include "sysemu/runstate.h"

// One PDES connection endpoint (one per pdes netdev): creation of the link's own transport,
// guest TX, ring poll, and inbound message intake. Strategy behavior lives in pdes-wwt.c;
// process-wide decisions live in pdes-engine.c.

// Link registry: the engine owns the list (pdes_engine_get()->links); the link-related code that
// fills and queries it lives here, in the link's file.
int pdes_link_count(void){
    return pdes_engine_get()->links ? (int)pdes_engine_get()->links->len : 0;
}

PDESLink *pdes_link_at(int i){
    return (PDESLink *)g_ptr_array_index(pdes_engine_get()->links, i);
}

/* Generalized former singleton asserts: every ring has exactly ONE owner per process — one writer
 * per send ring, one reader per recv ring (the SPSC rings corrupt otherwise). Called BEFORE any
 * comm/ring side effect and again at register. */
void pdes_link_check_unique(const char *shm_send, const char *shm_recv){
    for (int i = 0; i < pdes_link_count(); i++){
        PDESLink *other = pdes_link_at(i);
        assert(strcmp(other->shm_send_name, shm_send) != 0 &&
               "duplicate PDES netdev: send ring already owned by another link of this process");
        assert(strcmp(other->shm_recv_name, shm_recv) != 0 &&
               "duplicate PDES netdev: recv ring already owned by another link of this process");
    }
}

/* Node ids ride the ring names (pdes_<self>_to_<peer>…; a local pair's ids carry an n<nic> suffix). */
static long ring_node_id(const char *name, const char *key){
    const char *p = strstr(name, key);
    assert(p && "PDES ring name must be pdes_<self>_to_<peer>");
    return strtol(p + strlen(key), NULL, 10);
}

bool pdes_link_has_remote_peer(void){
    for (int i = 0; i < pdes_link_count(); i++){
        const char *send = pdes_link_at(i)->shm_send_name;
        if (ring_node_id(send, "pdes_") != ring_node_id(send, "_to_")) return true;
    }
    return false;
}

void pdes_link_register(PDESLink *link){
    assert(pdes_engine_get()->links != NULL && "pdes_engine_create must run before links register");
    pdes_link_check_unique(link->shm_send_name, link->shm_recv_name);
    link->link_idx = pdes_link_count();
    g_ptr_array_add(pdes_engine_get()->links, link);
}


/* Allocate a link and initialize ONLY its per-connection aspects. Strategy fields are set by
 * pdes_engine_wwt_create; machine flags check in at pdes_link_register. */
PDESLink *pdes_link_create(const char *shm_send, const char *shm_recv, int64_t latencyns,
                           PDESFinalRecvCallback cb, void *opaque){
    // Fail on a duplicate netdev BEFORE the comm mmaps any ring.
    pdes_link_check_unique(shm_send, shm_recv);

    PDESLink *link = g_new0(PDESLink, 1);
    link->comm = pdes_comm_create(shm_send, shm_recv);   // this link's OWN rings
    link->shm_send_name = g_strdup(shm_send);
    link->shm_recv_name = g_strdup(shm_recv);
    link->latencyns = latencyns;
    link->recv_cb = cb;
    link->recv_opaque = opaque;
    link->deferred_normal = g_queue_new();

    link->msg_rec_poll_timer = timer_new_ns(QEMU_CLOCK_HOST, pdes_engine_poll, link);
    // TODO look into optimizing this
    timer_mod(link->msg_rec_poll_timer, qemu_clock_get_ns(QEMU_CLOCK_HOST)+50000); // 50 microseconds

    return link;
}

