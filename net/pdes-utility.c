#include "qemu/osdep.h"
#include "trace/trace-net.h"
#include "net/pdes-communicator.h"
#include "net/pdes-engine.h"
#include "qemu/main-loop.h"
#include "sysemu/runstate.h"
#include "net/pdes-checkpoint.h"

// RX stack: shm ring -> pdes_comm_recv -> pdes_engine_poll -> process_message -> wwt_recivied_callback (schedules VT timer) -> [HERE process_message_at_virtual_time: deliver at scheduled VT] -> pdes_recv_callback -> qemu net core (qemu_send_packet) -> qemu NIC device model RX (DMA into guest ring + IRQ) -> guest NIC driver ISR -> guest kernel net stack -> guest app recv()
void process_message_at_virtual_time(MessageReceiveContext *opaque) {
    struct MessageReceiveContext *ctx = opaque;
    Message *msg = &ctx->msg;


    if (msg->len > 0 && msg->type != MSG_TYPE_SYNC && ctx->recv_cb) {
        // Assert the time has arrived
        ctx->owner->rx_frames++; ctx->owner->rx_bytes += msg->len;
        trace_pdes_link_rx(ctx->owner->link_idx, msg->len, ctx->timestamp_ns);
        ctx->recv_cb(ctx->recv_opaque, msg->data, msg->len);
    }else{
        // Should not get here
        assert(false && "process_message_at_virtual_time called with invalid message or no recv_cb");
    }


    pdes_inflight_remove(&ctx->msg, ctx->timestamp_ns, ctx->owner);
    timer_free(ctx->one_time_poll_timer);
    g_free(ctx);
}


void sync_count_increment(GHashTable *table, uint64_t round) {
    gpointer key = GUINT_TO_POINTER((guint)round);
    gpointer val = g_hash_table_lookup(table, key);
    int count = val ? GPOINTER_TO_INT(val) : 0;
    g_hash_table_insert(table, key, GINT_TO_POINTER(count + 1));
}

int64_t get_universal_virtual_time(void) {
    // get current time
    int64_t current_time = qemu_clock_get_ns(QEMU_CLOCK_VIRTUAL);

    // Transform to the machine's frame (universal VT = local VT - engine vt_base)
    return current_time - pdes_engine_get()->vt_base;
}

int sync_count_get(GHashTable *table, uint64_t round) {
    gpointer key = GUINT_TO_POINTER((guint)round);
    gpointer val = g_hash_table_lookup(table, key);
    return val ? GPOINTER_TO_INT(val) : 0;
}
