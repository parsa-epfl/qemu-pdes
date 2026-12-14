#include "qemu/osdep.h"
#include "net/pdes-checkpoint.h"
#include "net/pdes-log.h"
#include "qemu/queue.h"
#include "qemu/timer.h"
#include "qemu/atomic.h"

// In-flight tracking: messages sent during the checkpoint round deliver in the NEXT round
// (ts = send + latency), so they are genuinely in flight at the barrier. pdes_inflight_add
// (scheduling site) / pdes_inflight_remove (delivery) keep this list ≡ the undelivered set;
// pdes_drain persists it at savevm and pdes_inflight_restore_and_schedule replays it at loadvm.
typedef struct ScheduledMessage {
    Message msg;
    int64_t scheduled_time_ns;
    PDESLink *owner;   // link this message is in flight on (per-link save/restore)
    QLIST_ENTRY(ScheduledMessage) next;
} ScheduledMessage;

// TODO change this to hashmap to be faster with lower overhead
static QLIST_HEAD(, ScheduledMessage) pending_messages = QLIST_HEAD_INITIALIZER(pending_messages);
static int pending_count = 0;

int get_number_of_inflight_messages() {
    return pending_count;
}

void pdes_inflight_add(Message *msg, int64_t scheduled_time_ns, PDESLink *owner) {
    ScheduledMessage *entry = g_new0(ScheduledMessage, 1);
    entry->msg = *msg;
    entry->scheduled_time_ns = scheduled_time_ns;
    entry->owner = owner;
    QLIST_INSERT_HEAD(&pending_messages, entry, next);
    pending_count++;
    // printf("PEDS pending message added, total pending count: %d\n", pending_count);
}

int pdes_inflight_count_link(PDESLink *owner) {
    ScheduledMessage *entry;
    int count = 0;
    QLIST_FOREACH(entry, &pending_messages, next) {
        if (entry->owner == owner) count++;
    }
    return count;
}

void pdes_inflight_remove(Message *msg, int64_t scheduled_time_ns, PDESLink *owner) {
    ScheduledMessage *entry, *tmp;
    // TODO change to hashmap, because this for can become an overhead on each message popping
    QLIST_FOREACH_SAFE(entry, &pending_messages, next, tmp) {
        if (entry->owner == owner &&
            entry->scheduled_time_ns == scheduled_time_ns &&
            entry->msg.len == msg->len &&
            memcmp(entry->msg.data, msg->data, msg->len) == 0) {
            QLIST_REMOVE(entry, next);
            g_free(entry);
            pending_count--;
            // printf("PEDS pending message removed, total pending count: %d\n", pending_count);
            return;
        }
    }
    // Print message not found, print queried message, its time stamp and then all existing messages
    printf("PEDS pending message to remove not found. Queried message len: %u, scheduled_time_ns: %" PRId64 "\n", msg->len, scheduled_time_ns);
    QLIST_FOREACH(entry, &pending_messages, next) {
        printf("Existing message len: %u, scheduled_time_ns: %" PRId64 "\n", entry->msg.len, entry->scheduled_time_ns);
    }
    assert(false && "Message to remove not found in pending messages");
}

void pdes_inflight_array_free(InflightMessageArray *arr) {
    if (arr) {
        g_free(arr->messages);
        g_free(arr->scheduled_times);
        g_free(arr);
    }
}

InflightMessageArray *pdes_inflight_get_all(void) {
    InflightMessageArray *result = g_new0(InflightMessageArray, 1);
    result->count = pending_count;

    if (pending_count == 0) {
        result->messages = NULL;
        result->scheduled_times = NULL;
        return result;
    }

    result->messages = g_new0(Message, pending_count);
    result->scheduled_times = g_new0(int64_t, pending_count);

    ScheduledMessage *entry;
    int i = 0;
    QLIST_FOREACH(entry, &pending_messages, next) {
        result->messages[i] = entry->msg;
        result->scheduled_times[i] = entry->scheduled_time_ns;
        i++;
    }

    return result;
}

int pdes_inflight_count(void) {
    return pending_count;
}

int pdes_inflight_save_json(const char *checkpoint_name, PDESLink *owner) {
    int link_count = pdes_inflight_count_link(owner);
    char *filename = get_json_file_name_link(checkpoint_name, owner->link_idx);
    FILE *fp = fopen(filename, "w");
    if (!fp) {
        return -1;
    }

    // count first so the loader can verify it parsed every entry (hand-rolled parser).
    fprintf(fp, "{\n  \"count\": %d,\n  \"inflight_messages\": [\n", link_count);

    ScheduledMessage *entry;
    int i = 0;
    QLIST_FOREACH(entry, &pending_messages, next) {
        if (entry->owner != owner) continue;
        fprintf(fp, "    {\n");
        fprintf(fp, "      \"scheduled_time_ns\": %" PRId64 ",\n", entry->scheduled_time_ns);
        fprintf(fp, "      \"timestamp_ns\": %" PRIu64 ",\n", entry->msg.ts_ns);
        fprintf(fp, "      \"type\": %u,\n", entry->msg.type);
        fprintf(fp, "      \"len\": %u,\n", entry->msg.len);
        fprintf(fp, "      \"data\": [");
        for (uint32_t j = 0; j < entry->msg.len; j++) {
            fprintf(fp, "%u", entry->msg.data[j]);
            if (j < entry->msg.len - 1) {
                fprintf(fp, ", ");
            }
        }
        fprintf(fp, "]\n");
        fprintf(fp, "    }%s\n", (i < link_count - 1) ? "," : "");
        i++;
    }

    printf("Saved %d in-flight messages to %s\n", link_count, filename);

    fprintf(fp, "  ]\n}\n");
    fclose(fp);
    g_free(filename);
    return 0;
}

InflightMessageArray *pdes_inflight_load_json(const char *filename) {
    FILE *fp = fopen(filename, "r");
    if (!fp) {
        return NULL;
    }

    fseek(fp, 0, SEEK_END);
    long fsize = ftell(fp);
    fseek(fp, 0, SEEK_SET);

    char *content = g_malloc(fsize + 1);
    fread(content, 1, fsize, fp);
    content[fsize] = '\0';
    fclose(fp);

    int capacity = 16;
    int count = 0;
    Message *messages = g_new0(Message, capacity);
    int64_t *scheduled_times = g_new0(int64_t, capacity);

    char *ptr = content;
    while ((ptr = strstr(ptr, "\"scheduled_time_ns\":")) != NULL) {
        if (count >= capacity) {
            capacity *= 2;
            messages = g_renew(Message, messages, capacity);
            scheduled_times = g_renew(int64_t, scheduled_times, capacity);
        }

        int64_t scheduled_time;
        uint64_t timestamp;
        uint32_t type, len;

        sscanf(ptr, "\"scheduled_time_ns\": %" SCNd64, &scheduled_time);
        scheduled_times[count] = scheduled_time;

        ptr = strstr(ptr, "\"timestamp_ns\":");
        sscanf(ptr, "\"timestamp_ns\": %" SCNu64, &timestamp);
        messages[count].ts_ns = timestamp;

        ptr = strstr(ptr, "\"type\":");
        sscanf(ptr, "\"type\": %u", &type);
        messages[count].type = (uint8_t)type;

        ptr = strstr(ptr, "\"len\":");
        sscanf(ptr, "\"len\": %u", &len);
        messages[count].len = len;

        ptr = strstr(ptr, "\"data\": [");
        ptr += strlen("\"data\": [");

        for (uint32_t j = 0; j < len; j++) {
            // strtoul advances past the parsed number itself — the last byte of the last
            // message has no trailing comma, and strchr(NULL-from-no-comma) was a segfault.
            char *end;
            messages[count].data[j] = (uint8_t)strtoul(ptr, &end, 10);
            ptr = end;
            while (*ptr == ',' || *ptr == ' ' || *ptr == '\n') ptr++;
        }

        count++;
    }

    g_free(content);

    InflightMessageArray *result = g_new0(InflightMessageArray, 1);
    result->messages = messages;
    result->scheduled_times = scheduled_times;
    result->count = count;

    return result;
}

// Parse the "count" header pdes_inflight_save_json writes. -1 = header absent (old file: skip check).
static int pdes_inflight_file_count(const char *filename) {
    FILE *fp = fopen(filename, "r");
    if (!fp) return -1;
    char buf[128];
    int count = -1;
    while (fgets(buf, sizeof(buf), fp)) {
        if (sscanf(buf, " \"count\": %d", &count) == 1) break;
        if (strstr(buf, "inflight_messages")) break;   // header section over
    }
    fclose(fp);
    return count;
}

int pdes_inflight_restore_and_schedule_link(const char *checkpoint_name, PDESLink *owner) {
    PDESFinalRecvCallback recv_cb = owner->recv_cb;
    void *recv_opaque = owner->recv_opaque;
    char *filename = get_json_file_name_link(checkpoint_name, owner->link_idx);
    InflightMessageArray *arr = pdes_inflight_load_json(filename);
    if (!arr) {
        // pdes_drain writes the json only when something was in flight — a missing file means 0.
        printf("[CKPT-INFLIGHT] %s: link %d no in-flight file (0 restored)\n", checkpoint_name, owner->link_idx);
        g_free(filename);
        return 0;
    }

    // Integrity: the file's count header must match what the parser extracted, and only NORMAL
    // messages are ever saved — anything else means a truncated/corrupt file. Fail the load.
    int expected = pdes_inflight_file_count(filename);
    if (expected >= 0 && expected != arr->count) {
        printf("[CKPT-INFLIGHT] %s: ERROR file declares %d messages but parser extracted %d — corrupt in-flight file\n",
               checkpoint_name, expected, arr->count);
        pdes_inflight_array_free(arr);
        g_free(filename);
        return -1;
    }
    for (int i = 0; i < arr->count; i++) {
        if (arr->messages[i].type != MSG_TYPE_NORMAL || arr->messages[i].len == 0 ||
            arr->messages[i].len > MAX_MSG_SIZE) {
            printf("[CKPT-INFLIGHT] %s: ERROR message %d invalid (type=%u len=%u) — corrupt in-flight file\n",
                   checkpoint_name, i, arr->messages[i].type, arr->messages[i].len);
            pdes_inflight_array_free(arr);
            g_free(filename);
            return -1;
        }
    }

    int64_t now = qemu_clock_get_ns(QEMU_CLOCK_VIRTUAL);
    for (int i = 0; i < arr->count; i++) {
        MessageReceiveContext *ctx = g_new0(MessageReceiveContext, 1);
        ctx->msg = arr->messages[i];
        ctx->recv_cb = recv_cb;
        ctx->recv_opaque = recv_opaque;
        ctx->owner = owner;
        int64_t ts = arr->scheduled_times[i];
        // loadvm restores the virtual clock, so saved times should be in the future; clamp (preserving
        // order via +i) and log if one isn't — sanity signal for a clock/translation mismatch.
        if (ts <= now) {
            printf("[CKPT-INFLIGHT] %s: restored message %d has past ts %ld (now %ld), clamping\n",
                   checkpoint_name, i, ts, now);
            ts = now + 1 + i;
        }
        ctx->timestamp_ns = ts;
        ctx->one_time_poll_timer = timer_new_ns(QEMU_CLOCK_VIRTUAL,
            (QEMUTimerCB *)process_message_at_virtual_time, ctx);

        timer_mod(ctx->one_time_poll_timer, ts);

        pdes_inflight_add(&arr->messages[i], ts, owner);
    }

    int count = arr->count;
    printf("[CKPT-INFLIGHT] %s: restored %d in-flight messages\n", checkpoint_name, count);
    pdes_inflight_array_free(arr);
    g_free(filename);
    return count;
}

// Legacy name (== link 0's) — kept so existing callers and on-disk checkpoints stay valid.
char *get_json_file_name(const char *base_name){
    return g_strdup_printf("%s_in_flight.json", base_name);
}

char *get_json_file_name_link(const char *base_name, int link_idx){
    // Link 0 keeps the legacy name so existing checkpoints stay loadable; links 1+ get a suffix.
    if (link_idx == 0) {
        return get_json_file_name(base_name);
    }
    return g_strdup_printf("%s_in_flight_l%d.json", base_name, link_idx);
}


bool validate_checkpoint(const char **check_point_name){
    
    char *name = *check_point_name;

    // TODO this is a very basic implementation, need to add error handling and make it more robust later
    if (pdes_link_count() > 0) {
        if (!pdes_engine_is_master()){
            // TODO this solution needs to be improved instead of flag through string
            // check name size is at least 5 chars and the first 5 chars are "QPDES"
            if (name != NULL && strlen(name) >= 5 && strncmp(name, "QPDES", 5) == 0) {
                // This is a pdes snapshot initiated by master, we need to drain the pdes before we can save the snapshot
                // QPDESinit_warmed goes through here, but one initiated by WormCache goes through the next else if statement
                // remove "QPDES" from name to keep consistent
                *check_point_name = name + 5;
                PDES_VLOG("modified checkpoint name for PDESEngine: %s and continuing with checkpointing.\n", *check_point_name);
                return true;
            }else{
                // Not master and not a QPDES-tagged (master-initiated) checkpoint: skip — the master
                // decides when peers checkpoint, via the CTRL_CKP_REQUEST flag on the sync.
                PDES_VLOG("Skipping snapshot as not master PDESEngine\n");
                return false;
            }
        }else{
            // Master
            if (name != NULL && strcmp(name, "init_warmed") == 0){
                // Master can initiate, but only once every link's peer is ready
                if (!pdes_engine_init_peers_ready()){
                    // if neighbours not ready yet (handled by engine when we get the message)
                    PDES_VLOG("Master received checkpoint initiation signal but neighbors not ready yet, waiting for their CTRL_CKP_INIT.\n");
                    pdes_engine_get()->master_init = true;
                    // Uniform reporting: announce the master's readiness on its links too.
                    qatomic_set(&pdes_engine_get()->ckp_init, true);
                    // Once others are ready will puush through
                    return false;
                }else{
                    // Everyone is already ready just go for it
                    PDES_VLOG("Master received checkpoint initiation signal and neighbors are ready, initiating checkpoint immediately.\n");
                    return true;
                }
            }else{
                // Any other type of checkpoint can just go through
                PDES_VLOG("Master received checkpoint initiation signal for non-init checkpoint, initiating checkpoint immediately.\n");
                return true;
            }
        }
    }else{
        // not multi-node, just go through with checkpointing as normal
        PDES_VLOG("No PDESEngine found, assuming single node and allowing checkpointing to proceed as normal.\n");
        return true;
    }

}



// TODO make this a field
void create_checkpoint_bh(bool exit_after){
    PDESEngine *engine = pdes_engine_get();
    if (!engine->needs_to_checkpoint){
        // printf("[CKPT] create_checkpoint_bh fired but needs_to_checkpoint=false, SKIPPING\n");
        return;
    }

    printf("WWT: Starting checkpoint at round %lu with snapshot name %s and format %d.\n", engine->checkpoint_round, engine->checkpoint_name, engine->checkpoint_format);
    // ONE save per node — the spec lives on the node, every link is parked at the committed round.
    save_snapshot(engine->checkpoint_name, true, NULL, false, NULL, engine->checkpoint_format, NULL);
    printf("WWT: Finished checkpoint at round %lu, starting next quantum.\n", engine->checkpoint_round);
    bool fw_exit = engine->fw_exit_after_checkpoint;
    bool is_master = pdes_engine_is_master();
    bool is_init_warmed = strcmp(engine->checkpoint_name, "init_warmed") == 0;
    // Consume the spec; each holding link self-clears its own latches on rewake (sync_checkpoint_check).
    engine->needs_to_checkpoint = false;
    engine->round_committed = false;
    // Exit-checkpoint is on disk: mark this MACHINE done so the master can release everyone.
    // Every machine sets ckp_done — each link then announces CTRL_CKP_DONE on its own next sync
    // (uniform reporting; a master recipient counts them, a local pair's endpoints included). The
    // master additionally becomes self_ready (the same "I'm done" the timing path uses) and holds
    // CTRL_CLEANUP until it has counted a done-report on every link.
    if (fw_exit){
        qatomic_set(&engine->ckp_done, true);
        if (is_master){
            qatomic_set(&engine->self_ready, true);
        }
    }
    pdes_engine_clear_checkpoint_bh();

    // TODO make this check more modular (also maybe move verify function to here?)
    // If checkpoint name is init_warmed, the master used to destroy the engine and exit immediately
    // here — leaving peers blocked in sync until they were SIGKILLed. With fw_exit_after_checkpoint set
    // for init_warmed, the master instead joins the CTRL_READY/CTRL_CLEANUP handshake (self_ready was
    // set above) and terminates together with the peers in wwt_sync_check. Keep the old immediate-exit
    // path only when the handshake is NOT in play.
    // No remote peer (every neighbour id is our own): nobody to hand-shake with, exit right after the save.
    if ((is_init_warmed && is_master && !fw_exit) || (fw_exit && !pdes_link_has_remote_peer())){
        printf("Checkpoint %s is this machine's last, destroying engine and stopping simulation.\n", engine->checkpoint_name);
        pdes_engine_destroy();
    }
    if (exit_after){
        printf("Exiting after checkpointing because exit flag is set.\n");
        exit(0);
    }
}
