#include "qemu/osdep.h"
#include "net/net.h"
#include "net/pdes-netdev.h"
#include "net/pdes-engine.h"
#include "qapi/error.h"
#include "qemu/main-loop.h"
#include "qapi/qapi-types-net.h"

typedef struct PDESNetState {
    NetClientState nc;
    PDESLink *link;
} PDESNetState;

static void pdes_net_cleanup(NetClientState *nc) {
    PDESNetState *s = DO_UPCAST(PDESNetState, nc, nc);
    if (s->link) {
        pdes_engine_destroy();   // engine teardown is process-level; runs once
    }
}

// TX stack: guest app send() -> guest kernel net stack -> guest NIC driver (virtio-net/e1000: TX ring + doorbell MMIO) -> vmexit -> qemu NIC device model TX -> qemu net core (qemu_send_packet to peer nc) -> [HERE pdes_net_receive: netdev backend] -> wwt_send -> pdes_engine_send -> pdes_comm_send -> shm ring
static ssize_t pdes_net_receive(NetClientState *nc, const uint8_t *buf, size_t size) {
    PDESNetState *s = DO_UPCAST(PDESNetState, nc, nc);
    int ret = wwt_send(s->link, buf, size);
    // printf("^^^^^^^^^^^^^^ PDES Netdev sending packet of length %zu with return value %d^^^^^^^^^^^^^^ \n", size, ret);   
    return (ret < 0) ? ret : size;
}

// RX stack: shm ring -> pdes_comm_recv -> pdes_engine_poll -> process_message -> wwt_recivied_callback -> process_message_at_virtual_time -> [HERE pdes_recv_callback] -> qemu net core (qemu_send_packet) -> qemu NIC device model RX (DMA into guest ring + IRQ) -> guest NIC driver ISR -> guest kernel net stack -> guest app recv()
static void pdes_recv_callback(void *opaque, const uint8_t *data, size_t len) {
    NetClientState *nc = opaque;
    int res = qemu_send_packet(nc, data, len);
    if (res <= 0) {
        // Packet was dropped — need to handle this
        fprintf(stderr, "PDES: qemu_send_packet dropped packet of len %zu\n", len);
    }
}

static NetClientInfo net_pdes_info = {
    .type = NET_CLIENT_DRIVER_PDES,
    .size = sizeof(PDESNetState),
    .receive = pdes_net_receive,
    .cleanup = pdes_net_cleanup,
};

int net_init_pdes(const Netdev *netdev, const char *name, NetClientState *peer, Error **errp) {
    const NetdevPdesOptions *pdes_opts = &netdev->u.pdes;
    
    NetClientState *nc = qemu_new_net_client(&net_pdes_info, peer, "pdes", name);
    PDESNetState *s = DO_UPCAST(PDESNetState, nc, nc);
    
    // phantom = a phantom node (no measurement output). It seeds self_ready at creation and rides the
    // master's CLEANUP instead of exiting on its own budget, so the master never blocks on it. Set for
    // every phantom node in every phase (commands/config.py setup_nic_args). An init/FW phantom also writes
    // a checkpoint; that is never dropped because the master's checkpoint-exit gate keys on CTRL_CKP_DONE
    // (post-save), not on this early CTRL_READY.
    bool phantom = pdes_opts->has_phantom && pdes_opts->phantom;
    s->link = pdes_engine_wwt_create(pdes_opts->shm_send, pdes_opts->shm_recv, pdes_opts->sync, pdes_opts->latencyns, pdes_recv_callback, nc, pdes_opts->master, phantom);



    
    printf("PDES Netdev initialized with shm_send=%s, shm_recv=%s, sync=%d, latencyns=%lu\n",
           pdes_opts->shm_send, pdes_opts->shm_recv, pdes_opts->sync, pdes_opts->latencyns);

    return 0;
}
