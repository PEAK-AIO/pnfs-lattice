/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * dyn_stripe.c -- Dynamic (progressive) FlexFiles striping engine.
 *
 * See dyn_stripe.h for the model.  Structure of this file:
 *   1. context, configuration, schedule publication, the gate
 *   2. record cache and in-flight claim table
 *   3. object sources: region-0 entry, placement, private creates
 *   4. the claim: build a candidate record, publish it, settle
 *   5. ahead-of-need: registry, workers, triggers, escalation
 *   6. release (unlink), proxy I/O, metrics
 */

#include <pthread.h>
#include <stdatomic.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "dyn_stripe.h"
#include "mds_catalogue.h"
#include "mds_cluster.h"
#include "proxy_io.h"
#include "ds_cache.h"
#include "mds_log.h"

/* -----------------------------------------------------------------------
 * 1. Context
 * ----------------------------------------------------------------------- */

#define DYN_CACHE_SLOTS          4096U   /* record cache (power of two) */
#define DYN_INFLIGHT_SLOTS       256U    /* claims in flight on this head */
#define DYN_RECENT_SLOTS         1024U   /* duplicate-grant guard */
#define DYN_AHEAD_QUEUE_MAX      1024U
#define DYN_CLAIM_ATTEMPTS       8U      /* private-coordinate collisions */
#define DYN_PUBLISH_RESENDS      3U      /* INDOUBT re-sends of one record */
#define DYN_EWMA_SHIFT           3U      /* pre-claim time average */
#define DYN_FLEET_RECHECK_NS     5000000000ULL  /* fleet gate re-check */
#define DYN_FLEET_ABSENT_NS      600000000000ULL /* absent head still counts */
#define DYN_FORMAT_VERSION       1U      /* on-disk format this build knows */
#define DYN_XATTR_INCOMPAT       DYN_XATTR_PREFIX "incompat"
#define DYN_XATTR_AWARE_FMT      DYN_XATTR_PREFIX "aware.%u"

struct cache_entry {
    uint64_t fileid;
    uint32_t region;
    struct dyn_region_record *rec;
};

struct inflight_entry {
    bool     used;
    uint64_t fileid;
    uint32_t region;
};

struct recent_entry {
    uint64_t clientid;
    uint64_t fileid;
    uint32_t region;
    uint64_t grant_offset;
    uint64_t stamp_ns;
};

enum job_state { JOB_FREE = 0, JOB_QUEUED, JOB_RUNNING };

struct ahead_job {
    enum job_state    state;
    bool              stream;        /**< queued by an escalation */
    uint64_t          fileid;
    uint32_t          region;
    uint64_t          queued_ns;
    struct mds_inode  inode;         /**< snapshot at queue time */
    struct dyn_geom   geom;
};

struct dyn_counters {
    _Atomic uint64_t claims_fg;
    _Atomic uint64_t claims_bg;
    _Atomic uint64_t claims_reuse_only;
    _Atomic uint64_t objects_created;
    _Atomic uint64_t objects_gc;
    _Atomic uint64_t publish_ok;
    _Atomic uint64_t publish_identical;
    _Atomic uint64_t publish_adopt;
    _Atomic uint64_t publish_indoubt;
    _Atomic uint64_t publish_stale;
    _Atomic uint64_t publish_io;
    _Atomic uint64_t guard_delay;
    _Atomic uint64_t ahead_queued;
    _Atomic uint64_t ahead_duplicate;
    _Atomic uint64_t ahead_dropped;
    _Atomic uint64_t ahead_done;
    _Atomic uint64_t ahead_skipped;
    _Atomic uint64_t ahead_failed;
    _Atomic uint64_t ahead_cancelled;
    _Atomic uint64_t fg_wait_found;
    _Atomic uint64_t fg_wait_claim;
    _Atomic uint64_t fg_wait_timeout;
    _Atomic uint64_t escalations;
    _Atomic uint64_t proxy_zero_reads;
    _Atomic uint64_t grow_ok;
    _Atomic uint64_t grow_failed;
    _Atomic uint64_t grow_skipped;
    _Atomic uint64_t grow_allocated;   /* unsafe sentinel: fallocate instead */
    _Atomic uint64_t claim_ns_sum;
    _Atomic uint64_t claim_count;
};

/* NOLINTNEXTLINE(clang-analyzer-optin.performance.Padding) */
struct dyn_stripe_ctx {
    struct dyn_stripe_deps deps;

    /* Configuration snapshot. */
    bool     enabled;
    uint64_t threshold;
    uint64_t unit;
    uint32_t code;
    struct dyn_schedule sched;
    uint32_t word;
    uint64_t hint;
    uint64_t lead;
    uint32_t trigger;
    uint32_t ahead;
    uint32_t ahead_wait_ms;
    uint32_t ahead_workers;
    uint32_t stream;
    uint32_t recent_ttl_ms;
    bool     synth_owner;

    /* Gate (static part, decided at start). */
    bool        gate_open;
    const char *gate_reason;

    /* Fleet gate (dynamic part): every registered head must run an
     * aware build, proven by an aware.<mds_id> marker on the root inode
     * that carries its registry boot epoch.  Re-checked lazily; the
     * cached answer is what the hot path reads. */
    bool                fleet_tracked;    /**< backend has a node registry */
    pthread_mutex_t     fleet_lock;       /**< one re-check at a time */
    _Atomic bool        fleet_aware;
    _Atomic uint64_t    fleet_checked_ns;
    _Atomic uint32_t    fleet_blocking_id;
    /* Heads seen in the registry and when (fleet_lock).  A head that
     * deregistered (clean restart) is absent for the length of its
     * start-up; it keeps blocking the gate until it is back and aware,
     * or has been gone longer than DYN_FLEET_ABSENT_NS (decommissioned). */
    struct {
        uint32_t mds_id;
        uint64_t last_seen_ns;
    }                   fleet_seen[MDS_MAX_NODES];
    uint32_t            fleet_seen_count;

    /* Schedules of other codes seen on inodes (fetched lazily). */
    pthread_mutex_t     sched_lock;
    bool                sched_known[DYN_SCHED_CODE_MAX + 1];
    struct dyn_schedule sched_by_code[DYN_SCHED_CODE_MAX + 1];

    /* Record cache + in-flight claims. */
    pthread_mutex_t     cache_lock;
    struct cache_entry  cache[DYN_CACHE_SLOTS];
    pthread_mutex_t     inflight_lock;
    pthread_cond_t      inflight_cond;
    struct inflight_entry inflight[DYN_INFLIGHT_SLOTS];

    /* Duplicate-grant guard. */
    pthread_mutex_t     recent_lock;
    struct recent_entry recent[DYN_RECENT_SLOTS];

    /* Claim id sequence. */
    _Atomic uint64_t    claim_seq;

    /* Test-only fault injection (dyn_stripe.h); fault_left is 0 unless
     * PNFS_DYN_STRIPE_FAULT was set at creation. */
    enum dyn_fault_kind fault_kind;
    _Atomic uint32_t    fault_left;

    /* Ahead-of-need registry and workers. */
    pthread_mutex_t     ahead_lock;
    pthread_cond_t      ahead_cond;       /**< workers wait for jobs */
    pthread_cond_t      ahead_done_cond;  /**< foreground waits for jobs */
    struct ahead_job   *jobs;             /**< DYN_AHEAD_QUEUE_MAX */
    uint32_t            jobs_queued;
    pthread_t           workers[8];
    uint32_t            workers_running;
    bool                stopping;
    uint64_t            preclaim_ewma_ns;

    struct dyn_counters c;
};

static uint64_t now_ns(void)
{
    struct timespec ts;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static void counter_add(_Atomic uint64_t *counter, uint64_t amount)
{
    atomic_fetch_add_explicit(counter, amount, memory_order_relaxed);
}

/* The schedule definition row on the root inode, inserted once per
 * code and verified on every start: a head whose configuration
 * disagrees with the stored definition closes its gate rather than
 * create files with a different geometry under the same code. */
static enum mds_status schedule_ensure(struct dyn_stripe_ctx *ctx)
{
    char name[DYN_XATTR_NAME_MAX];
    uint8_t wire[DYN_SCHEDULE_WIRE_LEN];
    struct mds_xattr_guard guard;
    enum mds_status st;
    void *val = NULL;
    uint32_t vallen = 0;
    struct dyn_schedule stored;

    if (!dyn_schedule_name(ctx->code, name, sizeof(name)) ||
        !dyn_schedule_encode(&ctx->sched, wire)) {
        return MDS_ERR_INVAL;
    }
    memset(&guard, 0, sizeof(guard));
    st = mds_cat_xattr_insert_if_absent(ctx->deps.cat, NULL, MDS_FILEID_ROOT,
                                        name, wire, sizeof(wire), &guard);
    if (st == MDS_ERR_INDOUBT) {
        st = mds_cat_xattr_insert_if_absent(ctx->deps.cat, NULL,
                                            MDS_FILEID_ROOT, name, wire,
                                            sizeof(wire), &guard);
    }
    if (st == MDS_OK) {
        MDS_LOG_INFO(LOG_COMP_MDS,
                     "dyn_stripe: published schedule %u = %u/%u/%u/%u",
                     (unsigned)ctx->code, (unsigned)ctx->sched.first_width,
                     (unsigned)ctx->sched.increment,
                     (unsigned)ctx->sched.max_width,
                     (unsigned)ctx->sched.cycles);
        return MDS_OK;
    }
    if (st != MDS_ERR_EXISTS) {
        return st;
    }
    st = mds_cat_xattr_get(ctx->deps.cat, MDS_FILEID_ROOT, name, &val, &vallen);
    if (st != MDS_OK) {
        return st;
    }
    if (!dyn_schedule_decode(val, vallen, &stored) ||
        memcmp(&stored, &ctx->sched, sizeof(stored)) != 0) {
        free(val);
        return MDS_ERR_EXISTS;
    }
    free(val);
    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Fleet gate.  A head that does not know the format would serve a
 * marked file as a plain 1x1 file (wrong bytes past region 0), so new
 * marked files are only created while EVERY head in the node registry
 * has proven awareness: an aware.<mds_id> root xattr whose value is
 * the boot epoch of that head's current registry row.  A head
 * restarted with an unaware build gets a new epoch and no new marker,
 * and the gate closes on the aware heads at their next re-check.
 * The incompat marker records the on-disk format version once a gate
 * has opened anywhere, so a later build can refuse a format it does
 * not know.  (An unaware build cannot be made to check either marker;
 * draining marked files before a downgrade is an operational rule.)
 * ----------------------------------------------------------------------- */

static void epoch_encode(uint64_t epoch, uint8_t out[8])
{
    int i;

    for (i = 7; i >= 0; i--) {
        out[i] = (uint8_t)(epoch & 0xFFU);
        epoch >>= 8;
    }
}

static uint64_t epoch_decode(const uint8_t *in)
{
    uint64_t v = 0;
    int i;

    for (i = 0; i < 8; i++) {
        v = (v << 8) | in[i];
    }
    return v;
}

static enum mds_status fleet_publish_aware(struct dyn_stripe_ctx *ctx)
{
    char name[DYN_XATTR_NAME_MAX];
    uint8_t wire[8];

    (void)snprintf(name, sizeof(name), DYN_XATTR_AWARE_FMT,
                   (unsigned)ctx->deps.mds_id);
    epoch_encode(ctx->deps.boot_epoch, wire);
    return mds_cat_xattr_put(ctx->deps.cat, NULL, MDS_FILEID_ROOT, name, wire,
                             sizeof(wire));
}

/* The incompat marker: refuse a format newer than this build knows;
 * publish ours when absent (insert-if-absent, so the first writer wins
 * and a newer marker is never overwritten with an older one). */
static bool fleet_format_compatible(struct dyn_stripe_ctx *ctx)
{
    struct mds_xattr_guard guard;
    uint8_t wire[4];
    void *val = NULL;
    uint32_t len = 0;
    enum mds_status st;

    st = mds_cat_xattr_get(ctx->deps.cat, MDS_FILEID_ROOT, DYN_XATTR_INCOMPAT,
                           &val, &len);
    if (st == MDS_OK) {
        uint32_t stored = UINT32_MAX;

        if (len == sizeof(wire)) {
            const uint8_t *b = val;

            stored = ((uint32_t)b[0] << 24) | ((uint32_t)b[1] << 16) |
                     ((uint32_t)b[2] << 8) | (uint32_t)b[3];
        }
        free(val);
        return stored <= DYN_FORMAT_VERSION;
    }
    if (st != MDS_ERR_NOTFOUND) {
        return false;
    }
    memset(&guard, 0, sizeof(guard));
    wire[0] = 0;
    wire[1] = 0;
    wire[2] = 0;
    wire[3] = (uint8_t)DYN_FORMAT_VERSION;
    st = mds_cat_xattr_insert_if_absent(ctx->deps.cat, NULL, MDS_FILEID_ROOT,
                                        DYN_XATTR_INCOMPAT, wire, sizeof(wire),
                                        &guard);
    return st == MDS_OK || st == MDS_ERR_EXISTS || st == MDS_ERR_INDOUBT;
}

struct fleet_scan {
    struct dyn_stripe_ctx *ctx;
    bool                   all_aware;
    uint32_t               blocking_id;
    uint64_t               now;
};

/* Remember that @p mds_id is in the registry now (fleet_lock held). */
static void fleet_seen_note(struct dyn_stripe_ctx *ctx, uint32_t mds_id,
                            uint64_t now)
{
    uint32_t i;

    for (i = 0; i < ctx->fleet_seen_count; i++) {
        if (ctx->fleet_seen[i].mds_id == mds_id) {
            ctx->fleet_seen[i].last_seen_ns = now;
            return;
        }
    }
    if (ctx->fleet_seen_count < MDS_MAX_NODES) {
        ctx->fleet_seen[ctx->fleet_seen_count].mds_id = mds_id;
        ctx->fleet_seen[ctx->fleet_seen_count].last_seen_ns = now;
        ctx->fleet_seen_count++;
    }
}

/* A head seen within DYN_FLEET_ABSENT_NS that the scan did not list
 * (fleet_lock held): 0 when none, else its id. */
static uint32_t fleet_seen_missing(const struct dyn_stripe_ctx *ctx,
                                   uint64_t now)
{
    uint32_t i;

    for (i = 0; i < ctx->fleet_seen_count; i++) {
        if (ctx->fleet_seen[i].last_seen_ns != now &&
            now - ctx->fleet_seen[i].last_seen_ns < DYN_FLEET_ABSENT_NS) {
            return ctx->fleet_seen[i].mds_id;
        }
    }
    return 0;
}

static int fleet_node_cb(uint32_t mds_id, uint64_t boot_epoch,
                         const char *hostname, uint16_t nfs_port,
                         uint16_t grpc_port, uint64_t last_heartbeat_ns,
                         void *arg)
{
    struct fleet_scan *fs = arg;
    char name[DYN_XATTR_NAME_MAX];
    void *val = NULL;
    uint32_t len = 0;
    bool aware = false;

    (void)hostname;
    (void)nfs_port;
    (void)grpc_port;
    (void)last_heartbeat_ns;
    fleet_seen_note(fs->ctx, mds_id, fs->now);
    (void)snprintf(name, sizeof(name), DYN_XATTR_AWARE_FMT, (unsigned)mds_id);
    if (mds_cat_xattr_get(fs->ctx->deps.cat, MDS_FILEID_ROOT, name, &val,
                          &len) == MDS_OK) {
        aware = (len == 8U && epoch_decode(val) == boot_epoch);
        free(val);
    }
    if (!aware) {
        fs->all_aware = false;
        fs->blocking_id = mds_id;
    }
    return 0;
}

/* One scan of the registry (fleet_lock held).  Any failure to evaluate
 * counts as "not aware" (fail closed). */
static void fleet_scan_now(struct dyn_stripe_ctx *ctx, uint64_t now,
                           struct fleet_scan *fs)
{
    uint32_t missing;

    fs->ctx = ctx;
    fs->all_aware = true;
    fs->blocking_id = 0;
    fs->now = now;
    if (mds_cluster_node_list(ctx->deps.cat, fleet_node_cb, fs) != MDS_OK) {
        fs->all_aware = false;
        return;
    }
    missing = fleet_seen_missing(ctx, now);
    if (fs->all_aware && missing != 0U) {
        fs->all_aware = false;
        fs->blocking_id = missing;
    }
}

static void fleet_log_transition(bool aware, uint32_t blocking_id)
{
    if (aware) {
        MDS_LOG_INFO(LOG_COMP_MDS,
                     "dyn_stripe: fleet gate open (every registered head is "
                     "aware)");
    } else {
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: fleet gate closed (head %u is not aware, "
                     "absent, or the registry is unreadable)",
                     (unsigned)blocking_id);
    }
}

/* Re-evaluate the fleet when the cached answer is older than the
 * re-check interval.  Only one thread re-checks; the others keep
 * using the cached answer. */
static void fleet_refresh(struct dyn_stripe_ctx *ctx)
{
    struct fleet_scan fs;
    uint64_t now;

    if (!ctx->fleet_tracked) {
        return;
    }
    now = now_ns();
    if (now - atomic_load_explicit(&ctx->fleet_checked_ns,
                                   memory_order_relaxed) <
        DYN_FLEET_RECHECK_NS) {
        return;
    }
    if (pthread_mutex_trylock(&ctx->fleet_lock) != 0) {
        return;
    }
    fleet_scan_now(ctx, now, &fs);
    if (fs.all_aware !=
        atomic_load_explicit(&ctx->fleet_aware, memory_order_relaxed)) {
        fleet_log_transition(fs.all_aware, fs.blocking_id);
    }
    atomic_store_explicit(&ctx->fleet_blocking_id, fs.blocking_id,
                          memory_order_relaxed);
    atomic_store_explicit(&ctx->fleet_aware, fs.all_aware,
                          memory_order_release);
    atomic_store_explicit(&ctx->fleet_checked_ns, now, memory_order_relaxed);
    pthread_mutex_unlock(&ctx->fleet_lock);
}

static void *ahead_worker_main(void *arg);

/* --- test-only fault injection (dyn_stripe.h) --------------------------- */

bool dyn_stripe_fault_parse(const char *spec, enum dyn_fault_kind *kind,
                            uint32_t *count)
{
    static const struct {
        const char         *name;
        enum dyn_fault_kind kind;
    } kinds[] = {
        { "lost_reply",     DYN_FAULT_LOST_REPLY },
        { "before_publish", DYN_FAULT_BEFORE_PUBLISH },
        { "publish_io",     DYN_FAULT_PUBLISH_IO },
    };
    const char *colon;
    char *end = NULL;
    unsigned long n;
    size_t i;

    if (spec == NULL || kind == NULL || count == NULL) {
        return false;
    }
    *kind = DYN_FAULT_NONE;
    *count = 0;
    colon = strchr(spec, ':');
    if (colon == NULL || colon == spec || colon[1] == '\0') {
        return false;
    }
    for (i = 0; i < sizeof(kinds) / sizeof(kinds[0]); i++) {
        size_t len = strlen(kinds[i].name);

        if ((size_t)(colon - spec) == len &&
            strncmp(spec, kinds[i].name, len) == 0) {
            *kind = kinds[i].kind;
            break;
        }
    }
    if (*kind == DYN_FAULT_NONE) {
        return false;
    }
    errno = 0;
    n = strtoul(colon + 1, &end, 10);
    if (errno != 0 || end == colon + 1 || *end != '\0' || n == 0U ||
        n > 1000U) {
        *kind = DYN_FAULT_NONE;
        return false;
    }
    *count = (uint32_t)n;
    return true;
}

/* Consume one injected fault of @p kind; false when none is armed. */
static bool fault_take(struct dyn_stripe_ctx *ctx, enum dyn_fault_kind kind)
{
    uint32_t left;

    if (ctx->fault_kind != kind) {
        return false;
    }
    left = atomic_load_explicit(&ctx->fault_left, memory_order_relaxed);
    while (left > 0U) {
        if (atomic_compare_exchange_weak_explicit(&ctx->fault_left, &left,
                                                  left - 1U,
                                                  memory_order_relaxed,
                                                  memory_order_relaxed)) {
            return true;
        }
    }
    return false;
}

static void fault_arm_from_env(struct dyn_stripe_ctx *ctx)
{
    /* Read once at engine creation, before its workers exist; nothing
     * in the daemon modifies the environment. */
    /* NOLINTNEXTLINE(concurrency-mt-unsafe) */
    const char *spec = getenv("PNFS_DYN_STRIPE_FAULT");
    enum dyn_fault_kind kind = DYN_FAULT_NONE;
    uint32_t count = 0;

    ctx->fault_kind = DYN_FAULT_NONE;
    atomic_store(&ctx->fault_left, 0U);
    if (spec == NULL || spec[0] == '\0') {
        return;
    }
    if (!dyn_stripe_fault_parse(spec, &kind, &count)) {
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: PNFS_DYN_STRIPE_FAULT '%s' not understood; "
                     "no fault armed", spec);
        return;
    }
    ctx->fault_kind = kind;
    atomic_store(&ctx->fault_left, count);
    MDS_LOG_WARN(LOG_COMP_MDS,
                 "dyn_stripe: TEST FAULT armed: %s x %u (publish path)", spec,
                 (unsigned)count);
}

/* The static gate: geometry, backend, owner mode, schedule, format.
 * Returns a catalogue error only when the schedule could not be
 * checked (the context is not usable then). */
static enum mds_status gate_decide(struct dyn_stripe_ctx *ctx,
                                   const struct mds_config *cfg)
{
    enum mds_status st;

    ctx->gate_open = false;
    ctx->gate_reason = "disabled";
    if (!dyn_word_encode(ctx->threshold, ctx->unit, ctx->code, &ctx->word)) {
        ctx->gate_reason = "geometry does not encode";
        return MDS_OK;
    }
    if (!mds_cat_xattr_insert_if_absent_supported(ctx->deps.cat)) {
        ctx->gate_reason = "catalogue backend lacks xattr_insert_if_absent";
        return MDS_OK;
    }
    if (cfg->ds_synth_secret_len > 0U) {
        ctx->gate_reason = "ds_synth_secret (HMAC owner mode) not supported";
        return MDS_OK;
    }
    if (!ctx->enabled) {
        return MDS_OK;
    }
    st = schedule_ensure(ctx);
    if (st == MDS_ERR_EXISTS) {
        ctx->gate_reason = "schedule code already defined differently";
        return MDS_OK;
    }
    if (st != MDS_OK) {
        return st;
    }
    if (!fleet_format_compatible(ctx)) {
        ctx->gate_reason = "on-disk format newer than this build";
        return MDS_OK;
    }
    ctx->gate_open = true;
    ctx->gate_reason = "open";
    return MDS_OK;
}

/* Fleet markers: an aware build announces itself whether or not the
 * feature is enabled here (another head may have it on), and the gate
 * additionally needs every registered head to be aware. */
static void fleet_init(struct dyn_stripe_ctx *ctx)
{
    enum mds_status st;

    ctx->fleet_tracked = mds_cluster_supported(ctx->deps.cat);
    atomic_store(&ctx->fleet_aware, !ctx->fleet_tracked);
    atomic_store(&ctx->fleet_checked_ns, 0U);
    if (!ctx->fleet_tracked) {
        return;
    }
    st = fleet_publish_aware(ctx);
    if (st != MDS_OK) {
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: could not publish the aware marker (%d); "
                     "this head will not count as aware", (int)st);
    }
    fleet_refresh(ctx);
}

enum mds_status dyn_stripe_create(const struct mds_config *cfg,
                                  const struct dyn_stripe_deps *deps,
                                  struct dyn_stripe_ctx **out)
{
    struct dyn_stripe_ctx *ctx;
    enum mds_status st;

    if (cfg == NULL || deps == NULL || out == NULL || deps->cat == NULL) {
        return MDS_ERR_INVAL;
    }
    *out = NULL;
    ctx = calloc(1, sizeof(*ctx));
    if (ctx == NULL) {
        return MDS_ERR_NOMEM;
    }
    ctx->jobs = calloc(DYN_AHEAD_QUEUE_MAX, sizeof(*ctx->jobs));
    if (ctx->jobs == NULL) {
        free(ctx);
        return MDS_ERR_NOMEM;
    }
    ctx->deps = *deps;
    ctx->enabled = cfg->dyn_stripe.enabled;
    ctx->threshold = cfg->dyn_stripe.threshold_bytes;
    ctx->unit = cfg->dyn_stripe.unit_bytes;
    ctx->code = cfg->dyn_stripe.schedule_code;
    ctx->sched.first_width = cfg->dyn_stripe.sched_first_width;
    ctx->sched.increment = cfg->dyn_stripe.sched_increment;
    ctx->sched.max_width = cfg->dyn_stripe.sched_max_width;
    ctx->sched.cycles = cfg->dyn_stripe.sched_cycles;
    ctx->hint = cfg->dyn_stripe.hint_bytes;
    ctx->lead = cfg->dyn_stripe.lead_bytes;
    ctx->trigger = cfg->dyn_stripe.trigger;
    ctx->ahead = cfg->dyn_stripe.ahead;
    ctx->ahead_wait_ms = cfg->dyn_stripe.ahead_wait_ms;
    ctx->ahead_workers = cfg->dyn_stripe.ahead_workers;
    ctx->stream = cfg->dyn_stripe.stream;
    ctx->recent_ttl_ms = cfg->dyn_stripe.layout_recent_ttl_ms;
    ctx->synth_owner = cfg->ds_synth_owner;
    if (ctx->ahead_workers == 0U) {
        ctx->ahead_workers = 1U;
    }
    if (ctx->ahead_workers > 8U) {
        ctx->ahead_workers = 8U;
    }
    pthread_mutex_init(&ctx->sched_lock, NULL);
    pthread_mutex_init(&ctx->cache_lock, NULL);
    pthread_mutex_init(&ctx->inflight_lock, NULL);
    pthread_cond_init(&ctx->inflight_cond, NULL);
    pthread_mutex_init(&ctx->recent_lock, NULL);
    pthread_mutex_init(&ctx->ahead_lock, NULL);
    pthread_cond_init(&ctx->ahead_cond, NULL);
    pthread_cond_init(&ctx->ahead_done_cond, NULL);
    pthread_mutex_init(&ctx->fleet_lock, NULL);
    atomic_store(&ctx->claim_seq, 1U);
    fault_arm_from_env(ctx);

    st = gate_decide(ctx, cfg);
    if (st != MDS_OK) {
        dyn_stripe_destroy(ctx);
        return st;
    }
    ctx->sched_known[ctx->code] = ctx->gate_open;
    ctx->sched_by_code[ctx->code] = ctx->sched;
    fleet_init(ctx);
    if (ctx->enabled && !ctx->gate_open) {
        MDS_LOG_WARN(LOG_COMP_MDS, "dyn_stripe: enabled but gate closed: %s",
                     ctx->gate_reason);
    }
    *out = ctx;
    return MDS_OK;
}

static void ahead_stop(struct dyn_stripe_ctx *ctx)
{
    uint32_t i;

    pthread_mutex_lock(&ctx->ahead_lock);
    ctx->stopping = true;
    pthread_cond_broadcast(&ctx->ahead_cond);
    pthread_mutex_unlock(&ctx->ahead_lock);
    for (i = 0; i < ctx->workers_running; i++) {
        (void)pthread_join(ctx->workers[i], NULL);
    }
    ctx->workers_running = 0;
}

void dyn_stripe_destroy(struct dyn_stripe_ctx *ctx)
{
    uint32_t i;

    if (ctx == NULL) {
        return;
    }
    ahead_stop(ctx);
    for (i = 0; i < DYN_CACHE_SLOTS; i++) {
        free(ctx->cache[i].rec);
    }
    pthread_cond_destroy(&ctx->ahead_done_cond);
    pthread_cond_destroy(&ctx->ahead_cond);
    pthread_mutex_destroy(&ctx->ahead_lock);
    pthread_mutex_destroy(&ctx->fleet_lock);
    pthread_mutex_destroy(&ctx->recent_lock);
    pthread_cond_destroy(&ctx->inflight_cond);
    pthread_mutex_destroy(&ctx->inflight_lock);
    pthread_mutex_destroy(&ctx->cache_lock);
    pthread_mutex_destroy(&ctx->sched_lock);
    free(ctx->jobs);
    free(ctx);
}

bool dyn_stripe_enabled(const struct dyn_stripe_ctx *ctx)
{
    return ctx != NULL && ctx->enabled && ctx->gate_open &&
           atomic_load_explicit(&ctx->fleet_aware, memory_order_acquire);
}

const char *dyn_stripe_gate_reason(const struct dyn_stripe_ctx *ctx)
{
    if (ctx == NULL) {
        return "no engine";
    }
    if (ctx->enabled && ctx->gate_open &&
        !atomic_load_explicit(&ctx->fleet_aware, memory_order_acquire)) {
        return "fleet: a registered head is not aware";
    }
    return ctx->gate_reason;
}

uint32_t dyn_stripe_create_flags(struct dyn_stripe_ctx *ctx)
{
    if (ctx == NULL || !ctx->enabled || !ctx->gate_open) {
        return 0U;
    }
    fleet_refresh(ctx);
    return dyn_stripe_enabled(ctx) ? ctx->word : 0U;
}

uint64_t dyn_stripe_threshold(const struct dyn_stripe_ctx *ctx)
{
    return dyn_stripe_enabled(ctx) ? ctx->threshold : 0U;
}

/* Schedule behind @p code: the configured one, or one read from the
 * catalogue (another head's configuration of an earlier life). */
static bool schedule_for_code(struct dyn_stripe_ctx *ctx, uint32_t code,
                              struct dyn_schedule *out)
{
    char name[DYN_XATTR_NAME_MAX];
    void *val = NULL;
    uint32_t vallen = 0;
    struct dyn_schedule sched;
    bool known;

    if (code < DYN_SCHED_CODE_MIN || code > DYN_SCHED_CODE_MAX) {
        return false;
    }
    pthread_mutex_lock(&ctx->sched_lock);
    known = ctx->sched_known[code];
    if (known) {
        *out = ctx->sched_by_code[code];
    }
    pthread_mutex_unlock(&ctx->sched_lock);
    if (known) {
        return true;
    }
    if (!dyn_schedule_name(code, name, sizeof(name)) ||
        mds_cat_xattr_get(ctx->deps.cat, MDS_FILEID_ROOT, name, &val,
                          &vallen) != MDS_OK) {
        return false;
    }
    known = dyn_schedule_decode(val, vallen, &sched);
    free(val);
    if (!known) {
        return false;
    }
    pthread_mutex_lock(&ctx->sched_lock);
    ctx->sched_known[code] = true;
    ctx->sched_by_code[code] = sched;
    pthread_mutex_unlock(&ctx->sched_lock);
    *out = sched;
    return true;
}

enum mds_status dyn_stripe_geom_of(struct dyn_stripe_ctx *ctx,
                                   const struct mds_inode *inode,
                                   struct dyn_geom *geom)
{
    uint64_t threshold;
    uint64_t unit;
    uint32_t code;
    struct dyn_schedule sched;

    if (ctx == NULL || inode == NULL || geom == NULL) {
        return MDS_ERR_INVAL;
    }
    if (!dyn_flags_marked(inode->flags)) {
        return MDS_ERR_INVAL;
    }
    if (!dyn_word_decode(inode->flags, &threshold, &unit, &code) ||
        !schedule_for_code(ctx, code, &sched) ||
        !dyn_geom_init(geom, inode->flags, &sched)) {
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: inode %llu carries an unreadable geometry "
                     "word 0x%08x; failing closed",
                     (unsigned long long)inode->fileid,
                     (unsigned)(inode->flags & MDS_IFLAG_DYN_WORD_MASK));
        return MDS_ERR_IO;
    }
    return MDS_OK;
}

enum dyn_range_status dyn_stripe_select_grant(const struct dyn_stripe_ctx *ctx,
                                              const struct dyn_geom *geom,
                                              uint64_t offset,
                                              uint64_t minlength,
                                              uint64_t max_grant,
                                              uint32_t *region,
                                              uint64_t *grant_offset,
                                              uint64_t *grant_length)
{
    uint64_t hint;
    uint64_t lead;

    if (ctx == NULL) {
        return DYN_RANGE_INVAL;
    }
    hint = (ctx->trigger == DYN_TRIGGER_HINT) ? ctx->hint : 0U;
    lead = (ctx->ahead == DYN_AHEAD_PRECLAIM) ? ctx->lead : 0U;
    return dyn_select_grant(geom, offset, minlength, max_grant, hint, lead,
                            region, grant_offset, grant_length);
}

/* -----------------------------------------------------------------------
 * 2. Record cache and in-flight claims
 * ----------------------------------------------------------------------- */

static uint32_t cache_index(uint64_t fileid, uint32_t region)
{
    uint64_t h = fileid * 0x9E3779B97F4A7C15ULL ^ ((uint64_t)region << 32);

    h ^= h >> 29;
    return (uint32_t)(h & (DYN_CACHE_SLOTS - 1U));
}

static struct dyn_region_record *cache_get(struct dyn_stripe_ctx *ctx,
                                           uint64_t fileid, uint32_t region)
{
    const struct cache_entry *e = &ctx->cache[cache_index(fileid, region)];
    struct dyn_region_record *copy = NULL;

    pthread_mutex_lock(&ctx->cache_lock);
    if (e->rec != NULL && e->fileid == fileid && e->region == region) {
        copy = dyn_record_dup(e->rec);
    }
    pthread_mutex_unlock(&ctx->cache_lock);
    return copy;
}

static void cache_put(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                      const struct dyn_region_record *rec)
{
    struct cache_entry *e = &ctx->cache[cache_index(fileid, rec->region)];
    struct dyn_region_record *copy = dyn_record_dup(rec);

    if (copy == NULL) {
        return;
    }
    pthread_mutex_lock(&ctx->cache_lock);
    free(e->rec);
    e->rec = copy;
    e->fileid = fileid;
    e->region = rec->region;
    pthread_mutex_unlock(&ctx->cache_lock);
}

void dyn_stripe_forget(struct dyn_stripe_ctx *ctx, uint64_t fileid)
{
    uint32_t i;

    if (ctx == NULL) {
        return;
    }
    pthread_mutex_lock(&ctx->cache_lock);
    for (i = 0; i < DYN_CACHE_SLOTS; i++) {
        if (ctx->cache[i].rec != NULL && ctx->cache[i].fileid == fileid) {
            free(ctx->cache[i].rec);
            ctx->cache[i].rec = NULL;
        }
    }
    pthread_mutex_unlock(&ctx->cache_lock);
}

/* Mark (fileid, region) as being claimed on this head.  False when it
 * already is (the caller waits) or the table is full (the caller
 * answers DELAY). */
static bool inflight_enter(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                           uint32_t region, bool *already)
{
    uint32_t i;
    int free_slot = -1;

    *already = false;
    pthread_mutex_lock(&ctx->inflight_lock);
    for (i = 0; i < DYN_INFLIGHT_SLOTS; i++) {
        if (!ctx->inflight[i].used) {
            if (free_slot < 0) {
                free_slot = (int)i;
            }
        } else if (ctx->inflight[i].fileid == fileid &&
                   ctx->inflight[i].region == region) {
            *already = true;
            pthread_mutex_unlock(&ctx->inflight_lock);
            return false;
        }
    }
    if (free_slot < 0) {
        pthread_mutex_unlock(&ctx->inflight_lock);
        return false;
    }
    ctx->inflight[free_slot].used = true;
    ctx->inflight[free_slot].fileid = fileid;
    ctx->inflight[free_slot].region = region;
    pthread_mutex_unlock(&ctx->inflight_lock);
    return true;
}

static void inflight_leave(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                           uint32_t region)
{
    uint32_t i;

    pthread_mutex_lock(&ctx->inflight_lock);
    for (i = 0; i < DYN_INFLIGHT_SLOTS; i++) {
        if (ctx->inflight[i].used && ctx->inflight[i].fileid == fileid &&
            ctx->inflight[i].region == region) {
            ctx->inflight[i].used = false;
        }
    }
    pthread_cond_broadcast(&ctx->inflight_cond);
    pthread_mutex_unlock(&ctx->inflight_lock);
}

/* Wait up to @p wait_ms for an in-flight claim of (fileid, region) to
 * finish.  True when it finished within the wait. */
static bool inflight_wait(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                          uint32_t region, uint32_t wait_ms)
{
    struct timespec deadline;
    bool busy = true;

    (void)clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += wait_ms / 1000U;
    deadline.tv_nsec += (long)(wait_ms % 1000U) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec += 1;
        deadline.tv_nsec -= 1000000000L;
    }
    pthread_mutex_lock(&ctx->inflight_lock);
    for (;;) {
        uint32_t i;

        busy = false;
        for (i = 0; i < DYN_INFLIGHT_SLOTS; i++) {
            if (ctx->inflight[i].used && ctx->inflight[i].fileid == fileid &&
                ctx->inflight[i].region == region) {
                busy = true;
                break;
            }
        }
        if (!busy) {
            break;
        }
        if (pthread_cond_timedwait(&ctx->inflight_cond, &ctx->inflight_lock,
                                   &deadline) != 0) {
            break;
        }
    }
    pthread_mutex_unlock(&ctx->inflight_lock);
    return !busy;
}

/* Read a region record from the catalogue (NOTFOUND when unpublished;
 * IO for a malformed or foreign record). */
static enum mds_status record_read(struct dyn_stripe_ctx *ctx,
                                   const struct dyn_geom *geom,
                                   uint64_t fileid, uint32_t region,
                                   struct dyn_region_record **out)
{
    char name[DYN_XATTR_NAME_MAX];
    void *val = NULL;
    uint32_t vallen = 0;
    enum mds_status st;

    *out = NULL;
    if (!dyn_record_name(region, name, sizeof(name))) {
        return MDS_ERR_INVAL;
    }
    st = mds_cat_xattr_get(ctx->deps.cat, fileid, name, &val, &vallen);
    if (st != MDS_OK) {
        return st;
    }
    st = dyn_record_decode(val, vallen, geom, out);
    free(val);
    if (st != MDS_OK) {
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: record %s of inode %llu is unreadable (%d)",
                     name, (unsigned long long)fileid, (int)st);
    }
    return st;
}

/* Cache first, then the catalogue. */
static enum mds_status record_lookup(struct dyn_stripe_ctx *ctx,
                                     const struct dyn_geom *geom,
                                     uint64_t fileid, uint32_t region,
                                     struct dyn_region_record **out)
{
    enum mds_status st;

    *out = cache_get(ctx, fileid, region);
    if (*out != NULL) {
        return MDS_OK;
    }
    st = record_read(ctx, geom, fileid, region, out);
    if (st == MDS_OK) {
        cache_put(ctx, fileid, *out);
    }
    return st;
}

/* -----------------------------------------------------------------------
 * 3. Object sources
 * ----------------------------------------------------------------------- */

/* Slot 0 of every region is the region-0 object: the inline stripe
 * entry of the inode, or the single entry of a 1x1 stripe map row. */
static enum mds_status region0_entry(struct dyn_stripe_ctx *ctx,
                                     const struct mds_inode *inode,
                                     struct dyn_region_slot *slot)
{
    struct mds_ds_map_entry *entries = NULL;
    uint32_t sc = 0;
    uint64_t su = 0;
    uint32_t mc = 0;
    enum mds_status st;

    memset(slot, 0, sizeof(*slot));
    if ((inode->flags & MDS_IFLAG_INLINE_STRIPE) != 0U &&
        (inode->flags & MDS_IFLAG_DS_PENDING) == 0U &&
        inode->inline_fh_len > 0U && inode->inline_fh_len <= MDS_NFS_FH_MAX) {
        slot->ds_id = inode->inline_ds_id;
        slot->coord = 0;
        slot->fh_len = inode->inline_fh_len;
        memcpy(slot->fh, inode->inline_fh, slot->fh_len);
        return MDS_OK;
    }
    st = mds_cat_stripe_map_get(ctx->deps.cat, inode->fileid, &sc, &su, &mc,
                                &entries);
    if (st != MDS_OK) {
        return (st == MDS_ERR_NOTFOUND) ? MDS_ERR_DELAY : st;
    }
    if (sc != 1U || mc != 1U || entries == NULL || entries[0].nfs_fh_len == 0U ||
        entries[0].nfs_fh_len > MDS_NFS_FH_MAX) {
        free(entries);
        return MDS_ERR_DELAY;
    }
    slot->ds_id = entries[0].ds_id;
    slot->coord = 0;
    slot->fh_len = entries[0].nfs_fh_len;
    memcpy(slot->fh, entries[0].nfs_fh, slot->fh_len);
    free(entries);
    return MDS_OK;
}

/* ONLINE generic DSs mounted on this head, sorted by id. */
static uint32_t usable_ds_list(struct dyn_stripe_ctx *ctx, uint32_t *ids,
                               uint32_t cap)
{
    uint32_t n = 0;
    uint32_t i;
    uint32_t j;

    if (ctx->deps.ds_cache != NULL) {
        uint32_t all[MDS_MAX_DS_NODES];
        uint32_t count = ds_cache_snapshot_ids(ctx->deps.ds_cache, all,
                                               MDS_MAX_DS_NODES);

        for (i = 0; i < count && n < cap; i++) {
            struct mds_ds_info info;

            if (!ds_cache_is_online(ctx->deps.ds_cache, all[i]) ||
                ds_cache_get(ctx->deps.ds_cache, all[i], &info) != MDS_OK ||
                info.mode != DS_MODE_GENERIC ||
                !mds_proxy_is_mounted(ctx->deps.proxy, all[i])) {
                continue;
            }
            ids[n++] = all[i];
        }
    } else {
        struct mds_ds_info *list = NULL;
        uint32_t count = 0;

        if (mds_cat_ds_list(ctx->deps.cat, &list, &count) != MDS_OK) {
            return 0;
        }
        for (i = 0; i < count && n < cap; i++) {
            if (list[i].state != DS_ONLINE || list[i].mode != DS_MODE_GENERIC ||
                !mds_proxy_is_mounted(ctx->deps.proxy, list[i].ds_id)) {
                continue;
            }
            ids[n++] = list[i].ds_id;
        }
        free(list);
    }
    /* Insertion sort by id: the list is short and order must be the
     * same on every head so placements agree. */
    for (i = 1; i < n; i++) {
        uint32_t v = ids[i];

        for (j = i; j > 0 && ids[j - 1] > v; j--) {
            ids[j] = ids[j - 1];
        }
        ids[j] = v;
    }
    return n;
}

/* Rotate the usable list so slot s lands on usable[(base + s) mod n]
 * with base = the index of the region-0 DS.  DELAY when that DS is
 * not usable from here. */
static enum mds_status placement(struct dyn_stripe_ctx *ctx,
                                 uint32_t region0_ds, uint32_t width,
                                 uint32_t *slot_ds)
{
    uint32_t usable[MDS_MAX_DS_NODES];
    uint32_t n = usable_ds_list(ctx, usable, MDS_MAX_DS_NODES);
    uint32_t base = n;
    uint32_t i;

    for (i = 0; i < n; i++) {
        if (usable[i] == region0_ds) {
            base = i;
            break;
        }
    }
    if (n == 0U || base == n) {
        return MDS_ERR_DELAY;
    }
    for (i = 0; i < width; i++) {
        slot_ds[i] = usable[(base + i) % n];
    }
    return MDS_OK;
}

static uint32_t private_coord(const struct dyn_claim_id *claim, uint32_t slot,
                              uint32_t attempt)
{
    uint64_t h = claim->seq * 0x9E3779B97F4A7C15ULL;

    h ^= (uint64_t)claim->mds_id << 48;
    h ^= claim->boot_epoch;
    h += (uint64_t)slot * 0xBF58476D1CE4E5B9ULL + (uint64_t)attempt * 97U;
    h ^= h >> 31;
    return DYN_COORD_PRIVATE_MIN +
           (uint32_t)(h % (DYN_COORD_PRIVATE_MAX - DYN_COORD_PRIVATE_MIN + 1U));
}

static void gc_object(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                      const struct dyn_region_slot *slot)
{
    enum mds_status st;

    st = mds_cat_gc_enqueue_hint(ctx->deps.cat, NULL, fileid, slot->ds_id,
                                 slot->fh, slot->fh_len,
                                 MDS_GC_SWEEP_SLOT(slot->coord, 0U));
    if (st != MDS_OK) {
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: GC enqueue of %llu_%u_0 on ds %u failed "
                     "(%d); object left for the scrub",
                     (unsigned long long)fileid, (unsigned)slot->coord,
                     (unsigned)slot->ds_id, (int)st);
        return;
    }
    counter_add(&ctx->c.objects_gc, 1);
}

/*
 * Object lengths.  The objects of a grown region are sparse DS files
 * written at logical file offsets, and the Linux client takes the data
 * server's EOF as the truth for O_DIRECT reads: a read that meets a DS
 * EOF inside the file stops short, a read past the file end only stops
 * when the DS says EOF.  So every object must end exactly where the
 * file's data ends on it: dyn_slot_local_len() of the current size, the
 * maximum over the regions naming the object.  The client's own writes
 * keep that true for the object they land on; the engine keeps it true
 * for the others:
 *   - a new private object is set to its length before it is published
 *     (nobody else can write it yet, truncate(2) is safe);
 *   - an object that may already carry client data (the region-0
 *     object, a slot reused from another region, every object when the
 *     size grows) is only ever grown, with a sentinel: one zero byte
 *     written at the object's needed length.  That offset is the first
 *     byte of the next stripe unit.  Inside the region that unit is
 *     another slot's, so another object's, and no client write can
 *     collide with the byte; a write never shrinks anything -- unlike a
 *     stat-then-truncate, which could cut a write that landed in
 *     between.  The sentinel is never placed at the file's own end (that
 *     byte is client data of the object holding the last byte, whose
 *     length the client set).
 *   - at a region boundary the next unit is the first unit of a later
 *     region, and there the same slot index is the same object (slot 0
 *     is the region-0 object in every region; a claim reuses slot s of
 *     a published region as its own slot s): with such a schedule (for
 *     example 7/1/16/8, where slot 0 owns the last unit of region 1 and
 *     the first unit of region 2) the byte would land on data the client
 *     already wrote into the same object.  sentinel_safe() therefore
 *     proves before every write that the unit at the sentinel offset
 *     belongs to another object, and the byte is not written when it
 *     cannot.  What is still safe then is an allocation that never
 *     writes a byte (mds_proxy_extend_ds_file: fallocate over the last
 *     byte of the needed length, which only extends the object's end
 *     and leaves every byte already there alone); it is tried where the
 *     DS mount offers it (NFSv4.2 ALLOCATE), and without it (NFSv3
 *     mounts) that object stays one unit short, so an O_DIRECT read of
 *     that single never-written unit may come back short, which is
 *     what every system without object sizing does, and no data can be
 *     touched.  Each outcome is counted (grow_total: ok / allocated /
 *     skipped / failed).
 * SETATTR(size) is the one path that sets lengths exactly, in both
 * directions (dyn_stripe_truncate).
 */
static enum mds_status sentinel_extend(const struct dyn_stripe_ctx *ctx,
                                       uint64_t fileid,
                                       const struct dyn_region_slot *slot,
                                       uint64_t need)
{
    static const uint8_t zero = 0U;

    return mds_proxy_write_direct(ctx->deps.proxy, slot->ds_id, fileid,
                                  slot->coord, 0U, need, &zero, 1U);
}

/*
 * True when the stripe unit at @p need is proven to belong to an object
 * other than @p slot, the object of (@p region, @p s):
 *   - another slot index owns it (dyn_sentinel_collides() false): the
 *     slots of a region are distinct objects, and a later region only
 *     ever reuses an object under the same index;
 *   - the same index owns it in a later region whose published record
 *     names a different (ds, coord) for that slot.
 * False otherwise: the same object (a width-1 region, or a later region
 * that reuses this object), a later region that is not published yet
 * (its claim would reuse this object under that index, and could race
 * the byte with the client's first data there), or a record that cannot
 * be read.  Never claims anything.
 */
static bool sentinel_safe(struct dyn_stripe_ctx *ctx,
                          const struct dyn_geom *geom, uint64_t fileid,
                          uint32_t region, uint32_t s,
                          const struct dyn_region_slot *slot, uint64_t need)
{
    struct dyn_region_record *other = NULL;
    uint32_t owner_region = 0;
    uint32_t owner_slot = 0;
    bool other_object;

    if (!dyn_sentinel_collides(geom, region, s, need)) {
        return true;
    }
    dyn_unit_owner(geom, need, &owner_region, &owner_slot);
    if (owner_region <= region) {
        return false;
    }
    if (record_lookup(ctx, geom, fileid, owner_region, &other) != MDS_OK) {
        return false;
    }
    if (owner_slot >= other->width) {
        free(other);
        return false;   /* record shorter than the geometry: prove nothing */
    }
    other_object = other->slots[owner_slot].ds_id != slot->ds_id ||
                   other->slots[owner_slot].coord != slot->coord;
    free(other);
    return other_object;
}

/* The sentinel of (@p region, @p s) at @p need, when it is proven safe
 * (sentinel_safe).  Otherwise an allocation that writes no byte, where
 * the mount offers one; a skip is counted and is not an error. */
static enum mds_status sentinel_write(struct dyn_stripe_ctx *ctx,
                                      const struct dyn_geom *geom,
                                      uint64_t fileid, uint32_t region,
                                      uint32_t s,
                                      const struct dyn_region_slot *slot,
                                      uint64_t need)
{
    enum mds_status st;

    if (!sentinel_safe(ctx, geom, fileid, region, s, slot, need)) {
        st = mds_proxy_extend_ds_file(ctx->deps.proxy, slot->ds_id, fileid,
                                      slot->coord, 0U, need);
        if (st == MDS_OK) {
            counter_add(&ctx->c.grow_allocated, 1);
            return MDS_OK;
        }
        if (st != MDS_ERR_NOSUPPORT) {
            MDS_LOG_WARN(LOG_COMP_MDS,
                         "dyn_stripe: allocating %llu_%u_0 on ds %u to %llu "
                         "failed (%d); object left short",
                         (unsigned long long)fileid, (unsigned)slot->coord,
                         (unsigned)slot->ds_id, (unsigned long long)need,
                         (int)st);
        }
        counter_add(&ctx->c.grow_skipped, 1);
        return MDS_OK;
    }
    st = sentinel_extend(ctx, fileid, slot, need);
    counter_add(st == MDS_OK ? &ctx->c.grow_ok : &ctx->c.grow_failed, 1);
    return st;
}

/* Grow @p slot of @p region to what @p size needs, unless the object
 * holds the file's last byte (the writer sized it). */
static enum mds_status grow_slot(struct dyn_stripe_ctx *ctx,
                                 uint64_t fileid, const struct dyn_geom *geom,
                                 uint32_t region, uint32_t s,
                                 const struct dyn_region_slot *slot,
                                 uint64_t size)
{
    uint64_t need = dyn_slot_local_len(geom, region, s, size);

    if (need == 0U || need >= size) {
        return MDS_OK;
    }
    return sentinel_write(ctx, geom, fileid, region, s, slot, need);
}

/* Create one private object for @p slot on @p ds_id: exclusive create
 * with handle capture, owner, and the exact length @p size needs. */
static enum mds_status create_slot_object(struct dyn_stripe_ctx *ctx,
                                          const struct mds_inode *inode,
                                          const struct dyn_geom *geom,
                                          uint32_t region, uint32_t s,
                                          uint32_t ds_id,
                                          const struct dyn_claim_id *claim,
                                          uint64_t size,
                                          struct dyn_region_slot *slot)
{
    uint32_t attempt;
    uint64_t need;
    enum mds_status st = MDS_ERR_EXISTS;

    memset(slot, 0, sizeof(*slot));
    slot->ds_id = ds_id;
    for (attempt = 0; attempt < DYN_CLAIM_ATTEMPTS && st == MDS_ERR_EXISTS;
         attempt++) {
        slot->coord = private_coord(claim, s, attempt);
        slot->fh_len = MDS_NFS_FH_MAX;
        st = mds_proxy_create_ds_file_excl_fh(ctx->deps.proxy, ds_id,
                                              inode->fileid, slot->coord, 0U,
                                              slot->fh, &slot->fh_len);
    }
    if (st != MDS_OK) {
        return (st == MDS_ERR_EXISTS) ? MDS_ERR_DELAY : st;
    }
    counter_add(&ctx->c.objects_created, 1);
    if (ctx->synth_owner && inode->synth_suid != 0U) {
        st = mds_proxy_set_ds_owner_explicit(ctx->deps.proxy, ds_id,
                                             inode->fileid, slot->coord, 0U,
                                             (uid_t)inode->synth_suid,
                                             (gid_t)inode->synth_sgid);
    }
    need = dyn_slot_local_len(geom, region, s, size);
    if (st == MDS_OK && need > 0U) {
        st = mds_proxy_truncate_ds_file_to(ctx->deps.proxy, ds_id,
                                           inode->fileid, slot->coord, 0U,
                                           need);
    }
    if (st != MDS_OK) {
        gc_object(ctx, inode->fileid, slot);
    }
    return st;
}

/* -----------------------------------------------------------------------
 * 4. The claim
 * ----------------------------------------------------------------------- */

/* Lower regions being claimed on this head right now (a streaming
 * escalation queues several at once): give each a bounded chance to
 * publish first, so this claim reuses their slots instead of creating
 * a parallel set of objects.  Waits are one-directional (only lower
 * regions), so claims never wait on each other in a cycle. */
static void wait_lower_inflight(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                                uint32_t region)
{
    uint32_t k;

    for (k = 1; k < region; k++) {
        (void)inflight_wait(ctx, fileid, k, ctx->ahead_wait_ms);
    }
}

/* Slots a published record of another region already created: a
 * later region reuses slot s of any published region that has it.  The
 * slot that would hold the file's last byte (size already inside this
 * region, which only SETATTR can have done) is not reused: a reused
 * object may be shorter than the size and can only be grown by the
 * sentinel, which must not be placed at the file's end; a fresh object
 * is sized exactly instead. */
static void reuse_from_published(struct dyn_stripe_ctx *ctx,
                                 const struct dyn_geom *geom,
                                 uint64_t fileid, uint32_t region,
                                 uint64_t size,
                                 struct dyn_region_record *rec,
                                 bool *have)
{
    uint32_t count = dyn_region_count(geom);
    uint32_t k;

    for (k = 1; k < count; k++) {
        struct dyn_region_record *other = NULL;
        uint32_t s;

        if (k == region) {
            continue;
        }
        if (record_lookup(ctx, geom, fileid, k, &other) != MDS_OK) {
            continue;
        }
        for (s = 1; s < rec->width && s < other->width; s++) {
            uint64_t need = dyn_slot_local_len(geom, region, s, size);

            if (!have[s] && (need == 0U || need < size)) {
                rec->slots[s] = other->slots[s];
                have[s] = true;
            }
        }
        free(other);
    }
}

/* Grow the region-0 object and the reused slots to what @p size needs
 * in @p region before the record is published. */
static enum mds_status grow_reused_slots(struct dyn_stripe_ctx *ctx,
                                         uint64_t fileid,
                                         const struct dyn_geom *geom,
                                         const struct dyn_region_record *rec,
                                         const bool *have, uint64_t size)
{
    uint32_t s;

    for (s = 0; s < rec->width; s++) {
        enum mds_status st;

        if (!have[s]) {
            continue;
        }
        st = grow_slot(ctx, fileid, geom, rec->region, s, &rec->slots[s],
                       size);
        if (st != MDS_OK) {
            MDS_LOG_WARN(LOG_COMP_MDS,
                         "dyn_stripe: growing %llu_%u_0 on ds %u for region "
                         "%u failed (%d); claim deferred",
                         (unsigned long long)fileid,
                         (unsigned)rec->slots[s].coord,
                         (unsigned)rec->slots[s].ds_id, (unsigned)rec->region,
                         (int)st);
            return (st == MDS_ERR_NOTFOUND) ? MDS_ERR_DELAY : st;
        }
    }
    return MDS_OK;
}

/* True when @p rec names the object (ds, coord) in one of its slots. */
static bool record_names_object(const struct dyn_region_record *rec,
                                const struct dyn_region_slot *slot)
{
    uint32_t t;

    for (t = 1; t < rec->width; t++) {
        if (rec->slots[t].ds_id == slot->ds_id &&
            rec->slots[t].coord == slot->coord) {
            return true;
        }
    }
    return false;
}

/* Queue for GC every object the candidate @p rec created that @p keep
 * (the record in force; NULL = none) does not name. */
static void gc_created_objects(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                               const struct dyn_region_record *rec,
                               const bool *created,
                               const struct dyn_region_record *keep)
{
    uint32_t s;

    for (s = 1; s < rec->width; s++) {
        if (!created[s]) {
            continue;
        }
        if (keep != NULL && record_names_object(keep, &rec->slots[s])) {
            continue;
        }
        gc_object(ctx, fileid, &rec->slots[s]);
    }
}

/* The insert found a record: ours (an INDOUBT re-send that had landed)
 * or another claimer's, which is adopted after our own new objects it
 * does not name are reclaimed. */
static enum mds_status publish_settle_exists(struct dyn_stripe_ctx *ctx,
                                             const struct mds_inode *inode,
                                             const struct dyn_geom *geom,
                                             struct dyn_region_record *rec,
                                             const bool *created,
                                             struct dyn_region_record **rec_out)
{
    struct dyn_region_record *stored = NULL;
    enum mds_status st;

    st = record_read(ctx, geom, inode->fileid, rec->region, &stored);
    if (st != MDS_OK) {
        /* Gone or unreadable between the insert and the read: keep
         * the objects (a retry resolves it). */
        return (st == MDS_ERR_NOTFOUND) ? MDS_ERR_DELAY : st;
    }
    if (dyn_record_same(stored, rec, geom)) {
        counter_add(&ctx->c.publish_identical, 1);
        free(stored);
        *rec_out = rec;
        return MDS_OK;
    }
    counter_add(&ctx->c.publish_adopt, 1);
    gc_created_objects(ctx, inode->fileid, rec, created, stored);
    free(rec);
    *rec_out = stored;
    return MDS_OK;
}

/* One conditional insert, with the test-only faults (dyn_stripe.h)
 * that stand in for a definite failure and a lost reply. */
static enum mds_status publish_insert_once(struct dyn_stripe_ctx *ctx,
                                           uint64_t fileid, uint32_t region,
                                           const char *name,
                                           const uint8_t *wire, uint32_t len,
                                           const struct mds_xattr_guard *guard)
{
    enum mds_status st;

    if (fault_take(ctx, DYN_FAULT_PUBLISH_IO)) {
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: TEST FAULT publish_io: region %u of inode "
                     "%llu", (unsigned)region, (unsigned long long)fileid);
        return MDS_ERR_IO;
    }
    st = mds_cat_xattr_insert_if_absent(ctx->deps.cat, NULL, fileid, name,
                                        wire, len, guard);
    if (st == MDS_OK && fault_take(ctx, DYN_FAULT_LOST_REPLY)) {
        /* The row is there, the reply is reported lost. */
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: TEST FAULT lost_reply: region %u of inode "
                     "%llu inserted, reported INDOUBT", (unsigned)region,
                     (unsigned long long)fileid);
        st = MDS_ERR_INDOUBT;
    }
    return st;
}

/* The conditional insert of a record with the INDOUBT re-sends.
 * Returns the catalogue's answer: OK, EXISTS, STALE, INDOUBT (after the
 * re-sends), IO; DELAY for a simulated crash before the insert. */
static enum mds_status publish_insert(struct dyn_stripe_ctx *ctx,
                                      uint64_t fileid, uint32_t region,
                                      const char *name, const uint8_t *wire,
                                      uint32_t len)
{
    struct mds_xattr_guard guard;
    enum mds_status st = MDS_ERR_IO;
    uint32_t resend;

    guard.required_type = (uint8_t)MDS_FTYPE_REG;
    guard.required_flags = MDS_IFLAG_DYN_STRIPE;
    guard.forbidden_flags = MDS_IFLAG_DELETE_PENDING | MDS_IFLAG_UNLINK_ORPHAN;
    if (fault_take(ctx, DYN_FAULT_BEFORE_PUBLISH)) {
        /* As if this head had died before the insert: unknown outcome,
         * nothing written, the objects left for the scrub. */
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: TEST FAULT before_publish: region %u of "
                     "inode %llu left unpublished", (unsigned)region,
                     (unsigned long long)fileid);
        return MDS_ERR_DELAY;
    }
    for (resend = 0; resend <= DYN_PUBLISH_RESENDS; resend++) {
        st = publish_insert_once(ctx, fileid, region, name, wire, len,
                                 &guard);
        if (st != MDS_ERR_INDOUBT) {
            break;
        }
        counter_add(&ctx->c.publish_indoubt, 1);
    }
    return st;
}

/*
 * Publish @p rec.  On success *@p rec_out is the record now in force
 * (the candidate, or the adopted stored one); objects the candidate
 * created that the stored record does not name are reclaimed.
 */
static enum mds_status publish(struct dyn_stripe_ctx *ctx,
                               const struct mds_inode *inode,
                               const struct dyn_geom *geom,
                               struct dyn_region_record *rec,
                               const bool *created,
                               struct dyn_region_record **rec_out)
{
    char name[DYN_XATTR_NAME_MAX];
    uint8_t *wire;
    uint32_t len;
    enum mds_status st;

    *rec_out = NULL;
    len = dyn_record_wire_len(rec);
    if (len == 0U || !dyn_record_name(rec->region, name, sizeof(name))) {
        return MDS_ERR_INVAL;
    }
    wire = malloc(len);
    if (wire == NULL) {
        return MDS_ERR_NOMEM;
    }
    if (dyn_record_encode(rec, geom, wire, len) != len) {
        free(wire);
        return MDS_ERR_INVAL;
    }
    st = publish_insert(ctx, inode->fileid, rec->region, name, wire, len);
    free(wire);

    if (st == MDS_OK) {
        counter_add(&ctx->c.publish_ok, 1);
        *rec_out = rec;
        return MDS_OK;
    }
    if (st == MDS_ERR_EXISTS) {
        return publish_settle_exists(ctx, inode, geom, rec, created, rec_out);
    }
    if (st == MDS_ERR_INDOUBT) {
        /* The row may or may not be there; the objects stay (a later
         * claim re-reads the record or the scrub reclaims them). */
        return MDS_ERR_DELAY;
    }
    /* STALE (file being deleted) or a definite failure: nothing was
     * written, our objects are reclaimed. */
    counter_add(st == MDS_ERR_STALE ? &ctx->c.publish_stale : &ctx->c.publish_io,
                1);
    gc_created_objects(ctx, inode->fileid, rec, created, NULL);
    return st;
}

/* Freshest size for the claim: a background claim must not race a
 * writer that already reached the region (MDS_ERR_NOTFOUND = skip).
 * STALE once the file is being deleted. */
static enum mds_status claim_size(struct dyn_stripe_ctx *ctx,
                                  const struct mds_inode *inode,
                                  bool background, uint64_t region_start,
                                  uint64_t *size)
{
    struct mds_inode fresh;

    *size = inode->size;
    if (mds_cat_ns_getattr(ctx->deps.cat, inode->fileid, &fresh) == MDS_OK) {
        if ((fresh.flags & (MDS_IFLAG_DELETE_PENDING |
                            MDS_IFLAG_UNLINK_ORPHAN)) != 0U) {
            return MDS_ERR_STALE;
        }
        if (fresh.size > *size) {
            *size = fresh.size;
        }
    }
    if (background && *size > region_start) {
        return MDS_ERR_NOTFOUND;
    }
    return MDS_OK;
}

/* Create the objects of every slot not reused from another record.
 * On failure everything created here is queued for GC. */
static enum mds_status create_missing_slots(struct dyn_stripe_ctx *ctx,
                                            const struct mds_inode *inode,
                                            const struct dyn_geom *geom,
                                            struct dyn_region_record *rec,
                                            const uint32_t *slot_ds,
                                            bool *have, bool *created,
                                            uint64_t size)
{
    uint32_t s;

    for (s = 1; s < rec->width; s++) {
        enum mds_status st;

        if (have[s]) {
            continue;
        }
        st = create_slot_object(ctx, inode, geom, rec->region, s, slot_ds[s],
                                &rec->claim, size, &rec->slots[s]);
        if (st != MDS_OK) {
            gc_created_objects(ctx, inode->fileid, rec, created, NULL);
            return st;
        }
        created[s] = true;
        have[s] = true;
    }
    return MDS_OK;
}

/* Pre-claim wall time average (EWMA) feeding the escalation rule. */
static void note_preclaim_time(struct dyn_stripe_ctx *ctx, uint64_t took)
{
    pthread_mutex_lock(&ctx->ahead_lock);
    ctx->preclaim_ewma_ns = (ctx->preclaim_ewma_ns == 0U)
        ? took
        : ctx->preclaim_ewma_ns - (ctx->preclaim_ewma_ns >> DYN_EWMA_SHIFT) +
              (took >> DYN_EWMA_SHIFT);
    pthread_mutex_unlock(&ctx->ahead_lock);
}

/*
 * Build and publish the record of @p region.  Background claims give
 * up (SKIPPED, MDS_ERR_NOTFOUND) when the file already reaches into the
 * region, so they size nothing; a foreground claim sizes every slot to
 * the size the file already has before the record is published.  After
 * publication only size growth (dyn_stripe_size_grew) and SETATTR
 * (dyn_stripe_truncate) touch object lengths.
 */
static enum mds_status claim_region(struct dyn_stripe_ctx *ctx,
                                    const struct mds_inode *inode,
                                    const struct dyn_geom *geom,
                                    uint32_t region, bool background,
                                    struct dyn_region_record **out)
{
    struct dyn_region_record *rec;
    struct dyn_region_slot slot0;
    uint64_t size = 0;
    uint32_t slot_ds[DYN_MAX_WIDTH];
    bool have[DYN_MAX_WIDTH];
    bool created[DYN_MAX_WIDTH];
    bool any_new = false;
    uint64_t t0 = now_ns();
    enum mds_status st;
    uint32_t s;

    *out = NULL;
    if (ctx->deps.proxy == NULL) {
        return MDS_ERR_DELAY;
    }
    rec = dyn_record_alloc(geom, region);
    if (rec == NULL) {
        return MDS_ERR_INVAL;
    }
    memset(have, 0, sizeof(have));
    memset(created, 0, sizeof(created));

    st = region0_entry(ctx, inode, &slot0);
    if (st == MDS_OK) {
        rec->slots[0] = slot0;
        have[0] = true;
        st = claim_size(ctx, inode, background, rec->start, &size);
    }
    if (st == MDS_OK) {
        wait_lower_inflight(ctx, inode->fileid, region);
        reuse_from_published(ctx, geom, inode->fileid, region, size, rec,
                             have);
        st = grow_reused_slots(ctx, inode->fileid, geom, rec, have, size);
    }
    if (st == MDS_OK) {
        st = placement(ctx, slot0.ds_id, rec->width, slot_ds);
    }
    if (st == MDS_OK) {
        rec->claim.mds_id = ctx->deps.mds_id;
        rec->claim.boot_epoch = ctx->deps.boot_epoch;
        rec->claim.seq = atomic_fetch_add(&ctx->claim_seq, 1U);
        st = create_missing_slots(ctx, inode, geom, rec, slot_ds, have,
                                  created, size);
    }
    if (st != MDS_OK) {
        free(rec);
        return st;
    }
    counter_add(background ? &ctx->c.claims_bg : &ctx->c.claims_fg, 1);
    for (s = 1; s < rec->width; s++) {
        any_new = any_new || created[s];
    }
    if (!any_new) {
        counter_add(&ctx->c.claims_reuse_only, 1);
    }
    st = publish(ctx, inode, geom, rec, created, out);
    if (st != MDS_OK) {
        /* publish() never takes the candidate on failure; on a definite
         * failure it has already queued the new objects for GC, on
         * DELAY (unknown outcome) they stay for a later claim or the
         * scrub. */
        free(rec);
        return st;
    }
    cache_put(ctx, inode->fileid, *out);
    counter_add(&ctx->c.claim_ns_sum, now_ns() - t0);
    counter_add(&ctx->c.claim_count, 1);
    if (background) {
        note_preclaim_time(ctx, now_ns() - t0);
    }
    return MDS_OK;
}

/* Ahead-registry helpers used by the foreground path (section 5). */
static enum job_state ahead_job_state(struct dyn_stripe_ctx *ctx,
                                      uint64_t fileid, uint32_t region,
                                      uint64_t *queued_ns, bool cancel_queued);
static void ahead_escalate(struct dyn_stripe_ctx *ctx,
                           const struct mds_inode *inode,
                           const struct dyn_geom *geom, uint32_t region);
static void ahead_wait_job(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                           uint32_t region, uint32_t wait_ms);

/*
 * The region's pre-claim is running on this head: wait for it (bounded
 * by ahead_wait_ms).  MDS_OK with the record when it published in
 * time, MDS_ERR_NOTFOUND when the wait ran out (the caller claims
 * itself), another status when the lookup failed.  A writer that
 * caught up with a job queued less than a third of the average
 * pre-claim time ago has outrun the one-region lookahead: escalate.
 */
static enum mds_status region_wait_running(struct dyn_stripe_ctx *ctx,
                                           const struct mds_inode *inode,
                                           const struct dyn_geom *geom,
                                           uint32_t region, uint64_t queued_ns,
                                           struct dyn_region_record **out)
{
    enum mds_status st;
    bool early;

    pthread_mutex_lock(&ctx->ahead_lock);
    early = ctx->preclaim_ewma_ns != 0U && queued_ns != 0U &&
            now_ns() - queued_ns < ctx->preclaim_ewma_ns / 3U;
    pthread_mutex_unlock(&ctx->ahead_lock);
    ahead_wait_job(ctx, inode->fileid, region, ctx->ahead_wait_ms);
    st = record_lookup(ctx, geom, inode->fileid, region, out);
    if (st == MDS_OK) {
        counter_add(&ctx->c.fg_wait_found, 1);
    } else if (st == MDS_ERR_NOTFOUND) {
        counter_add(&ctx->c.fg_wait_timeout, 1);
    }
    if (early && (st == MDS_OK || st == MDS_ERR_NOTFOUND)) {
        ahead_escalate(ctx, inode, geom, region);
    }
    return st;
}

enum mds_status dyn_stripe_region_get(struct dyn_stripe_ctx *ctx,
                                      const struct mds_inode *inode,
                                      const struct dyn_geom *geom,
                                      uint32_t region, bool claim,
                                      struct dyn_region_record **out)
{
    enum mds_status st;
    bool already = false;
    bool waited = false;
    uint64_t queued_ns = 0;
    enum job_state job;

    if (ctx == NULL || inode == NULL || geom == NULL || out == NULL ||
        region == 0U || region >= dyn_region_count(geom)) {
        return MDS_ERR_INVAL;
    }
    *out = NULL;
    st = record_lookup(ctx, geom, inode->fileid, region, out);
    if (st != MDS_ERR_NOTFOUND) {
        return st;
    }
    if (!claim) {
        return MDS_ERR_NOTFOUND;
    }

    /* A background job for this region on this head: wait for a
     * running one (bounded), cancel a queued one and do it here. */
    job = ahead_job_state(ctx, inode->fileid, region, &queued_ns, true);
    if (job == JOB_RUNNING) {
        st = region_wait_running(ctx, inode, geom, region, queued_ns, out);
        if (st != MDS_ERR_NOTFOUND) {
            return st;
        }
        waited = true;
    } else if (job == JOB_QUEUED) {
        counter_add(&ctx->c.ahead_cancelled, 1);
    }

    /* Foreground claim, one per (file, region) on this head. */
    if (!inflight_enter(ctx, inode->fileid, region, &already)) {
        if (!already) {
            return MDS_ERR_DELAY;
        }
        if (!inflight_wait(ctx, inode->fileid, region, ctx->ahead_wait_ms)) {
            return MDS_ERR_DELAY;
        }
        st = record_lookup(ctx, geom, inode->fileid, region, out);
        return (st == MDS_ERR_NOTFOUND) ? MDS_ERR_DELAY : st;
    }
    /* Re-check under the in-flight mark: another thread may have
     * published while we were waiting for the mark. */
    st = record_lookup(ctx, geom, inode->fileid, region, out);
    if (st == MDS_ERR_NOTFOUND) {
        st = claim_region(ctx, inode, geom, region, false, out);
        if (st == MDS_OK && waited) {
            counter_add(&ctx->c.fg_wait_claim, 1);
        }
    }
    inflight_leave(ctx, inode->fileid, region);
    return st;
}

/* -----------------------------------------------------------------------
 * Duplicate-grant guard
 * ----------------------------------------------------------------------- */

static uint32_t recent_index(uint64_t clientid, uint64_t fileid,
                             uint32_t region, uint64_t grant_offset)
{
    uint64_t h = clientid * 0x9E3779B97F4A7C15ULL;

    h ^= fileid * 0xBF58476D1CE4E5B9ULL;
    h ^= (uint64_t)region << 40;
    h ^= grant_offset * 0x94D049BB133111EBULL;
    h ^= h >> 29;
    return (uint32_t)(h & (DYN_RECENT_SLOTS - 1U));
}

bool dyn_stripe_grant_recent(struct dyn_stripe_ctx *ctx, uint64_t clientid,
                             uint64_t fileid, uint32_t region,
                             uint64_t grant_offset)
{
    const struct recent_entry *e;
    bool recent = false;

    if (ctx == NULL || ctx->recent_ttl_ms == 0U) {
        return false;
    }
    e = &ctx->recent[recent_index(clientid, fileid, region, grant_offset)];
    pthread_mutex_lock(&ctx->recent_lock);
    if (e->clientid == clientid && e->fileid == fileid && e->region == region &&
        e->grant_offset == grant_offset && e->stamp_ns != 0U &&
        now_ns() - e->stamp_ns < (uint64_t)ctx->recent_ttl_ms * 1000000ULL) {
        recent = true;
    }
    pthread_mutex_unlock(&ctx->recent_lock);
    if (recent) {
        counter_add(&ctx->c.guard_delay, 1);
    }
    return recent;
}

void dyn_stripe_grant_note(struct dyn_stripe_ctx *ctx, uint64_t clientid,
                           uint64_t fileid, uint32_t region,
                           uint64_t grant_offset)
{
    struct recent_entry *e;

    if (ctx == NULL || ctx->recent_ttl_ms == 0U) {
        return;
    }
    e = &ctx->recent[recent_index(clientid, fileid, region, grant_offset)];
    pthread_mutex_lock(&ctx->recent_lock);
    e->clientid = clientid;
    e->fileid = fileid;
    e->region = region;
    e->grant_offset = grant_offset;
    e->stamp_ns = now_ns();
    pthread_mutex_unlock(&ctx->recent_lock);
}

/* -----------------------------------------------------------------------
 * 5. Ahead-of-need
 * ----------------------------------------------------------------------- */

static int ahead_find_locked(const struct dyn_stripe_ctx *ctx, uint64_t fileid,
                             uint32_t region)
{
    uint32_t i;

    for (i = 0; i < DYN_AHEAD_QUEUE_MAX; i++) {
        if (ctx->jobs[i].state != JOB_FREE && ctx->jobs[i].fileid == fileid &&
            ctx->jobs[i].region == region) {
            return (int)i;
        }
    }
    return -1;
}

static enum job_state ahead_job_state(struct dyn_stripe_ctx *ctx,
                                      uint64_t fileid, uint32_t region,
                                      uint64_t *queued_ns, bool cancel_queued)
{
    enum job_state state = JOB_FREE;
    int idx;

    *queued_ns = 0;
    pthread_mutex_lock(&ctx->ahead_lock);
    idx = ahead_find_locked(ctx, fileid, region);
    if (idx >= 0) {
        state = ctx->jobs[idx].state;
        *queued_ns = ctx->jobs[idx].queued_ns;
        if (state == JOB_QUEUED && cancel_queued) {
            ctx->jobs[idx].state = JOB_FREE;
            ctx->jobs_queued--;
        }
    }
    pthread_mutex_unlock(&ctx->ahead_lock);
    return state;
}

static void ahead_wait_job(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                           uint32_t region, uint32_t wait_ms)
{
    struct timespec deadline;

    (void)clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += wait_ms / 1000U;
    deadline.tv_nsec += (long)(wait_ms % 1000U) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec += 1;
        deadline.tv_nsec -= 1000000000L;
    }
    pthread_mutex_lock(&ctx->ahead_lock);
    while (ahead_find_locked(ctx, fileid, region) >= 0) {
        if (pthread_cond_timedwait(&ctx->ahead_done_cond, &ctx->ahead_lock,
                                   &deadline) != 0) {
            break;
        }
    }
    pthread_mutex_unlock(&ctx->ahead_lock);
}

static bool ahead_start_workers_locked(struct dyn_stripe_ctx *ctx)
{
    while (ctx->workers_running < ctx->ahead_workers) {
        if (pthread_create(&ctx->workers[ctx->workers_running], NULL,
                           ahead_worker_main, ctx) != 0) {
            break;
        }
        ctx->workers_running++;
    }
    return ctx->workers_running > 0U;
}

/* Queue the pre-claim of @p region (duplicates dropped, full queue
 * dropped).  Never blocks. */
static void ahead_queue(struct dyn_stripe_ctx *ctx,
                        const struct mds_inode *inode,
                        const struct dyn_geom *geom, uint32_t region,
                        bool stream)
{
    uint32_t i;
    int free_idx = -1;

    if (ctx->ahead != DYN_AHEAD_PRECLAIM || region == 0U ||
        region >= dyn_region_count(geom)) {
        return;
    }
    pthread_mutex_lock(&ctx->ahead_lock);
    if (ctx->stopping) {
        pthread_mutex_unlock(&ctx->ahead_lock);
        return;
    }
    if (ahead_find_locked(ctx, inode->fileid, region) >= 0) {
        pthread_mutex_unlock(&ctx->ahead_lock);
        counter_add(&ctx->c.ahead_duplicate, 1);
        return;
    }
    for (i = 0; i < DYN_AHEAD_QUEUE_MAX; i++) {
        if (ctx->jobs[i].state == JOB_FREE) {
            free_idx = (int)i;
            break;
        }
    }
    if (free_idx < 0 || !ahead_start_workers_locked(ctx)) {
        pthread_mutex_unlock(&ctx->ahead_lock);
        counter_add(&ctx->c.ahead_dropped, 1);
        return;
    }
    ctx->jobs[free_idx].state = JOB_QUEUED;
    ctx->jobs[free_idx].stream = stream;
    ctx->jobs[free_idx].fileid = inode->fileid;
    ctx->jobs[free_idx].region = region;
    ctx->jobs[free_idx].queued_ns = now_ns();
    ctx->jobs[free_idx].inode = *inode;
    ctx->jobs[free_idx].inode.ds_map = NULL;
    ctx->jobs[free_idx].geom = *geom;
    ctx->jobs_queued++;
    pthread_cond_signal(&ctx->ahead_cond);
    pthread_mutex_unlock(&ctx->ahead_lock);
    counter_add(&ctx->c.ahead_queued, 1);
}

/* Streaming escalation: a writer outran the one-region lookahead, so
 * keep the next regions pre-claimed (TWO: two more; REMAINING: all). */
static void ahead_escalate(struct dyn_stripe_ctx *ctx,
                           const struct mds_inode *inode,
                           const struct dyn_geom *geom, uint32_t region)
{
    uint32_t count = dyn_region_count(geom);
    uint32_t last;
    uint32_t k;

    if (ctx->stream == DYN_STREAM_OFF || count == 0U) {
        return;
    }
    last = (ctx->stream == DYN_STREAM_TWO) ? region + 2U : count - 1U;
    if (last > count - 1U) {
        last = count - 1U;
    }
    counter_add(&ctx->c.escalations, 1);
    for (k = region + 1U; k <= last; k++) {
        ahead_queue(ctx, inode, geom, k, true);
    }
}

/* Take the oldest queued job (marked RUNNING, copied to @p job).
 * False when the engine is stopping. */
static bool ahead_take_job(struct dyn_stripe_ctx *ctx, struct ahead_job *job,
                           int *idx_out)
{
    pthread_mutex_lock(&ctx->ahead_lock);
    for (;;) {
        int idx = -1;
        uint32_t i;

        while (!ctx->stopping && ctx->jobs_queued == 0U) {
            pthread_cond_wait(&ctx->ahead_cond, &ctx->ahead_lock);
        }
        if (ctx->stopping) {
            pthread_mutex_unlock(&ctx->ahead_lock);
            return false;
        }
        for (i = 0; i < DYN_AHEAD_QUEUE_MAX; i++) {
            if (ctx->jobs[i].state == JOB_QUEUED &&
                (idx < 0 || ctx->jobs[i].queued_ns < ctx->jobs[idx].queued_ns)) {
                idx = (int)i;
            }
        }
        if (idx >= 0) {
            ctx->jobs[idx].state = JOB_RUNNING;
            ctx->jobs_queued--;
            *job = ctx->jobs[idx];
            *idx_out = idx;
            pthread_mutex_unlock(&ctx->ahead_lock);
            return true;
        }
        /* Counter and table disagree (cannot happen; defensive):
         * resync instead of spinning. */
        ctx->jobs_queued = 0;
    }
}

/* Run one pre-claim: publish the region unless it already is. */
static enum mds_status ahead_run_job(struct dyn_stripe_ctx *ctx,
                                     const struct ahead_job *job)
{
    struct dyn_region_record *rec = NULL;
    enum mds_status st;
    bool already = false;

    st = record_lookup(ctx, &job->geom, job->fileid, job->region, &rec);
    if (st == MDS_ERR_NOTFOUND) {
        if (inflight_enter(ctx, job->fileid, job->region, &already)) {
            st = claim_region(ctx, &job->inode, &job->geom, job->region, true,
                              &rec);
            inflight_leave(ctx, job->fileid, job->region);
        } else {
            st = MDS_ERR_DELAY;
        }
    }
    free(rec);
    return st;
}

static void *ahead_worker_main(void *arg)
{
    struct dyn_stripe_ctx *ctx = arg;
    struct ahead_job job;
    int idx = -1;

    while (ahead_take_job(ctx, &job, &idx)) {
        enum mds_status st = ahead_run_job(ctx, &job);

        if (st == MDS_OK) {
            counter_add(&ctx->c.ahead_done, 1);
        } else if (st == MDS_ERR_NOTFOUND || st == MDS_ERR_STALE) {
            counter_add(&ctx->c.ahead_skipped, 1);
        } else {
            counter_add(&ctx->c.ahead_failed, 1);
        }
        pthread_mutex_lock(&ctx->ahead_lock);
        ctx->jobs[idx].state = JOB_FREE;
        pthread_cond_broadcast(&ctx->ahead_done_cond);
        pthread_mutex_unlock(&ctx->ahead_lock);
    }
    return NULL;
}

void dyn_stripe_region0_grant(struct dyn_stripe_ctx *ctx,
                              const struct mds_inode *inode,
                              const struct dyn_geom *geom,
                              uint64_t grant_offset, uint64_t grant_length)
{
    (void)grant_length;
    if (ctx == NULL || inode == NULL || geom == NULL ||
        ctx->trigger != DYN_TRIGGER_HINT || ctx->hint == 0U) {
        return;
    }
    /* Only the [H, T) grant: a file that never passes H never gets a
     * speculative region. */
    if (grant_offset >= ctx->hint) {
        ahead_queue(ctx, inode, geom, 1U, false);
    }
}

void dyn_stripe_ahead(struct dyn_stripe_ctx *ctx,
                      const struct mds_inode *inode,
                      const struct dyn_geom *geom, uint32_t region,
                      uint64_t grant_offset, uint64_t grant_length)
{
    if (ctx == NULL || inode == NULL || geom == NULL ||
        ctx->ahead != DYN_AHEAD_PRECLAIM) {
        return;
    }
    if (dyn_grant_is_tail(geom, region, ctx->lead, grant_offset, grant_length)) {
        ahead_queue(ctx, inode, geom, region + 1U, false);
    }
}

/* -----------------------------------------------------------------------
 * 6. Release, proxy I/O, metrics
 * ----------------------------------------------------------------------- */

/* Objects named by several regions (slot reuse) are listed once. */
static bool object_list_add(struct dyn_object_list *list,
                            const struct dyn_region_slot *slot)
{
    struct dyn_region_slot *grown;
    uint32_t i;

    for (i = 0; i < list->count; i++) {
        if (list->slots[i].ds_id == slot->ds_id &&
            list->slots[i].coord == slot->coord) {
            return true;
        }
    }
    if (list->count >= DYN_MAX_REGIONS * DYN_MAX_WIDTH) {
        return false;
    }
    grown = realloc(list->slots, (size_t)(list->count + 1U) * sizeof(*grown));
    if (grown == NULL) {
        return false;
    }
    list->slots = grown;
    list->slots[list->count] = *slot;
    list->count++;
    return true;
}

/* Which regions have a record row, from one listing of the inode's
 * xattrs: one catalogue round trip instead of one read per region, so
 * the unlink of a file that never grew (the common small file) costs
 * one listing, not count-1 reads plus count-1 deletes.  Fails closed:
 * when the listing fails every region is assumed present and the
 * per-region reads decide. */
struct record_scan {
    uint32_t count;
    bool     present[DYN_MAX_REGIONS];
};

static int record_scan_cb(const char *name, size_t name_len, void *arg)
{
    static const char prefix[] = DYN_XATTR_PREFIX "p";
    const size_t plen = sizeof(prefix) - 1U;
    struct record_scan *scan = arg;
    char digits[16];
    char *end = NULL;
    unsigned long region;

    if (name_len <= plen || name_len - plen >= sizeof(digits) ||
        strncmp(name, prefix, plen) != 0) {
        return 0;
    }
    memcpy(digits, name + plen, name_len - plen);
    digits[name_len - plen] = '\0';
    region = strtoul(digits, &end, 10);
    if (end == digits || *end != '\0' || region == 0U ||
        region >= scan->count) {
        return 0;
    }
    scan->present[region] = true;
    return 0;
}

static void record_scan_run(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                            uint32_t count, struct record_scan *scan)
{
    memset(scan, 0, sizeof(*scan));
    scan->count = (count < DYN_MAX_REGIONS) ? count : DYN_MAX_REGIONS;
    if (mds_cat_xattr_list(ctx->deps.cat, fileid, record_scan_cb, scan) !=
        MDS_OK) {
        uint32_t k;

        for (k = 1; k < scan->count; k++) {
            scan->present[k] = true;
        }
    }
}

/* The private objects of every record readable now (straight from the
 * catalogue, not the cache), merged into @p list; *@p scan tells which
 * regions were found.  Unpublished regions are skipped; the first other
 * error is returned after every region was tried. */
static enum mds_status collect_objects(struct dyn_stripe_ctx *ctx,
                                       const struct mds_inode *inode,
                                       const struct dyn_geom *geom,
                                       struct dyn_object_list *list,
                                       struct record_scan *scan)
{
    enum mds_status first = MDS_OK;
    uint32_t k;

    record_scan_run(ctx, inode->fileid, dyn_region_count(geom), scan);
    for (k = 1; k < scan->count; k++) {
        struct dyn_region_record *rec = NULL;
        enum mds_status st;
        uint32_t s;

        if (!scan->present[k]) {
            continue;
        }
        st = record_read(ctx, geom, inode->fileid, k, &rec);
        if (st == MDS_ERR_NOTFOUND) {
            continue;
        }
        if (st != MDS_OK) {
            if (first == MDS_OK) {
                first = st;
            }
            continue;
        }
        for (s = 1; s < rec->width; s++) {
            if (!object_list_add(list, &rec->slots[s]) && first == MDS_OK) {
                first = MDS_ERR_NOMEM;
            }
        }
        free(rec);
    }
    return first;
}

enum mds_status dyn_stripe_objects_snapshot(struct dyn_stripe_ctx *ctx,
                                            const struct mds_inode *inode,
                                            struct dyn_object_list *out)
{
    struct dyn_geom geom;
    enum mds_status st;

    if (out == NULL) {
        return MDS_ERR_INVAL;
    }
    memset(out, 0, sizeof(*out));
    if (ctx == NULL || inode == NULL) {
        return MDS_ERR_INVAL;
    }
    if (!dyn_flags_marked(inode->flags)) {
        return MDS_OK;
    }
    st = dyn_stripe_geom_of(ctx, inode, &geom);
    if (st != MDS_OK) {
        return st;
    }
    {
        struct record_scan scan;

        st = collect_objects(ctx, inode, &geom, out, &scan);
    }
    if (st != MDS_OK) {
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: object snapshot of inode %llu incomplete "
                     "(%d); unlisted objects wait for the scrub",
                     (unsigned long long)inode->fileid, (int)st);
    }
    return st;
}

void dyn_stripe_objects_clear(struct dyn_object_list *list)
{
    if (list == NULL) {
        return;
    }
    free(list->slots);
    list->slots = NULL;
    list->count = 0;
}

/* Delete the record rows the scan found (absent rows are fine). */
static void delete_records(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                           const struct record_scan *scan)
{
    uint32_t k;

    for (k = 1; k < scan->count; k++) {
        char name[DYN_XATTR_NAME_MAX];
        enum mds_status st;

        if (!scan->present[k] || !dyn_record_name(k, name, sizeof(name))) {
            continue;
        }
        st = mds_cat_xattr_del(ctx->deps.cat, NULL, fileid, name);
        if (st != MDS_OK && st != MDS_ERR_NOTFOUND) {
            MDS_LOG_WARN(LOG_COMP_MDS,
                         "dyn_stripe: record %s of unlinked inode %llu not "
                         "deleted (%d)",
                         name, (unsigned long long)fileid, (int)st);
        }
    }
}

void dyn_stripe_unlinked(struct dyn_stripe_ctx *ctx,
                         const struct mds_inode *inode,
                         const struct dyn_object_list *snapshot)
{
    struct dyn_object_list all;
    struct dyn_geom geom;
    uint32_t i;

    if (ctx == NULL || inode == NULL || !dyn_flags_marked(inode->flags)) {
        return;
    }
    memset(&all, 0, sizeof(all));
    if (snapshot != NULL) {
        for (i = 0; i < snapshot->count; i++) {
            (void)object_list_add(&all, &snapshot->slots[i]);
        }
    }
    if (dyn_stripe_geom_of(ctx, inode, &geom) == MDS_OK) {
        struct record_scan scan;

        /* Records still readable: a claim that published after the
         * snapshot, or a backend that keeps xattr rows past the inode. */
        (void)collect_objects(ctx, inode, &geom, &all, &scan);
        delete_records(ctx, inode->fileid, &scan);
    }
    for (i = 0; i < all.count; i++) {
        gc_object(ctx, inode->fileid, &all.slots[i]);
    }
    dyn_stripe_forget(ctx, inode->fileid);
    dyn_stripe_objects_clear(&all);
}

/* Per-object sparse length a size needs: the maximum over the regions
 * that name the object (slot 0 of every region is the region-0 object). */
struct trunc_plan {
    struct dyn_object_list objects;
    uint64_t              *lens;       /**< parallel to objects.slots */
};

static bool trunc_plan_add(struct trunc_plan *plan,
                           const struct dyn_region_slot *slot, uint64_t len)
{
    uint32_t i;

    for (i = 0; i < plan->objects.count; i++) {
        if (plan->objects.slots[i].ds_id == slot->ds_id &&
            plan->objects.slots[i].coord == slot->coord) {
            if (len > plan->lens[i]) {
                plan->lens[i] = len;
            }
            return true;
        }
    }
    if (!object_list_add(&plan->objects, slot)) {
        return false;
    }
    {
        uint64_t *grown = realloc(plan->lens,
                                  (size_t)plan->objects.count * sizeof(*grown));

        if (grown == NULL) {
            plan->objects.count--;
            return false;
        }
        plan->lens = grown;
        plan->lens[plan->objects.count - 1U] = len;
    }
    return true;
}

/* Every slot of every published record, with the length @p new_size
 * needs for it. */
static enum mds_status trunc_plan_records(struct dyn_stripe_ctx *ctx,
                                          const struct mds_inode *inode,
                                          const struct dyn_geom *geom,
                                          uint64_t new_size,
                                          struct trunc_plan *plan)
{
    uint32_t count = dyn_region_count(geom);
    uint32_t k;

    for (k = 1; k < count; k++) {
        struct dyn_region_record *rec = NULL;
        enum mds_status st;
        uint32_t s;

        st = record_read(ctx, geom, inode->fileid, k, &rec);
        if (st == MDS_ERR_NOTFOUND) {
            continue;
        }
        if (st != MDS_OK) {
            return st;
        }
        for (s = 0; s < rec->width; s++) {
            if (!trunc_plan_add(plan, &rec->slots[s],
                                dyn_slot_local_len(geom, k, s, new_size))) {
                free(rec);
                return MDS_ERR_NOMEM;
            }
        }
        free(rec);
    }
    return MDS_OK;
}

/* Apply the plan: set every object to the length the new size needs,
 * in either direction.  The first failure is returned after every
 * object was tried. */
static enum mds_status trunc_plan_apply(const struct dyn_stripe_ctx *ctx,
                                        uint64_t fileid,
                                        const struct trunc_plan *plan)
{
    enum mds_status first = MDS_OK;
    uint32_t i;

    for (i = 0; i < plan->objects.count; i++) {
        const struct dyn_region_slot *slot = &plan->objects.slots[i];
        enum mds_status st;

        /* A DS this head has no mount for cannot be sized; that is a
         * failure, unlike an object that is not there (NOTFOUND from
         * the truncate), which holds nothing. */
        if (!mds_proxy_is_mounted(ctx->deps.proxy, slot->ds_id)) {
            st = MDS_ERR_NOTFOUND;
        } else {
            st = mds_proxy_truncate_ds_file_to(ctx->deps.proxy, slot->ds_id,
                                               fileid, slot->coord, 0U,
                                               plan->lens[i]);
            if (st == MDS_OK || st == MDS_ERR_NOTFOUND) {
                continue;
            }
        }
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: truncate of %llu_%u_0 on ds %u to %llu "
                     "failed (%d)",
                     (unsigned long long)fileid, (unsigned)slot->coord,
                     (unsigned)slot->ds_id, (unsigned long long)plan->lens[i],
                     (int)st);
        if (first == MDS_OK) {
            first = st;
        }
    }
    return first;
}

/* The region-0 object's length for @p size: region 0's own bytes and
 * its slot-0 units of every region up to the one holding the size,
 * published or not.  Slot 0 of every region is this object, so SETATTR
 * sizes it for claims that have not happened yet (a reused private
 * slot is sized by its claim instead; see reuse_from_published). */
static uint64_t region0_len_for(const struct dyn_geom *geom, uint64_t size)
{
    uint64_t len = (size < geom->threshold) ? size : geom->threshold;
    uint32_t count = dyn_region_count(geom);
    uint32_t k;

    for (k = 1; k < count; k++) {
        uint64_t start = 0;
        uint64_t need;

        if (!dyn_region_bounds(geom, k, &start, NULL, NULL) || start >= size) {
            break;
        }
        need = dyn_slot_local_len(geom, k, 0, size);
        if (need > len) {
            len = need;
        }
    }
    return len;
}

enum mds_status dyn_stripe_truncate(struct dyn_stripe_ctx *ctx,
                                    const struct mds_inode *inode,
                                    uint64_t new_size)
{
    struct trunc_plan plan;
    struct dyn_region_slot slot0;
    struct dyn_geom geom;
    enum mds_status st;

    if (ctx == NULL || inode == NULL || !dyn_flags_marked(inode->flags)) {
        return MDS_ERR_INVAL;
    }
    if (ctx->deps.proxy == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    st = dyn_stripe_geom_of(ctx, inode, &geom);
    if (st != MDS_OK) {
        return st;
    }
    st = region0_entry(ctx, inode, &slot0);
    if (st != MDS_OK) {
        return st;
    }
    memset(&plan, 0, sizeof(plan));
    if (!trunc_plan_add(&plan, &slot0, region0_len_for(&geom, new_size))) {
        st = MDS_ERR_NOMEM;
    } else {
        st = trunc_plan_records(ctx, inode, &geom, new_size, &plan);
    }
    if (st == MDS_OK) {
        st = trunc_plan_apply(ctx, inode->fileid, &plan);
    }
    dyn_stripe_objects_clear(&plan.objects);
    free(plan.lens);
    return st;
}

/* Grow the slots of one published record whose needed length changed
 * between @p old_size and @p new_size; the slot holding the file's last
 * byte is the writer's.  First error after every slot was tried. */
static enum mds_status grow_record_slots(struct dyn_stripe_ctx *ctx,
                                         uint64_t fileid,
                                         const struct dyn_geom *geom,
                                         const struct dyn_region_record *rec,
                                         uint64_t old_size, uint64_t new_size)
{
    enum mds_status first = MDS_OK;
    uint32_t s;

    for (s = 0; s < rec->width; s++) {
        uint64_t need = dyn_slot_local_len(geom, rec->region, s, new_size);
        enum mds_status st;

        if (need == 0U || need >= new_size ||
            need <= dyn_slot_local_len(geom, rec->region, s, old_size)) {
            continue;
        }
        st = sentinel_write(ctx, geom, fileid, rec->region, s, &rec->slots[s],
                            need);
        if (st == MDS_OK) {
            continue;
        }
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "dyn_stripe: growing %llu_%u_0 on ds %u to %llu failed (%d)",
                     (unsigned long long)fileid, (unsigned)rec->slots[s].coord,
                     (unsigned)rec->slots[s].ds_id, (unsigned long long)need,
                     (int)st);
        if (first == MDS_OK) {
            first = st;
        }
    }
    return first;
}

enum mds_status dyn_stripe_size_grew(struct dyn_stripe_ctx *ctx,
                                     const struct mds_inode *inode,
                                     uint64_t old_size, uint64_t new_size)
{
    struct dyn_geom geom;
    enum mds_status first = MDS_OK;
    enum mds_status st;
    uint32_t count;
    uint32_t k;

    if (ctx == NULL || inode == NULL || !dyn_flags_marked(inode->flags)) {
        return MDS_ERR_INVAL;
    }
    if (new_size <= old_size) {
        return MDS_OK;
    }
    if (ctx->deps.proxy == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    st = dyn_stripe_geom_of(ctx, inode, &geom);
    if (st != MDS_OK) {
        return st;
    }
    count = dyn_region_count(&geom);
    for (k = 1; k < count; k++) {
        struct dyn_region_record *rec = NULL;
        uint64_t start = 0;

        if (!dyn_region_bounds(&geom, k, &start, NULL, NULL) ||
            start >= new_size) {
            break;
        }
        st = record_lookup(ctx, &geom, inode->fileid, k, &rec);
        if (st == MDS_OK) {
            st = grow_record_slots(ctx, inode->fileid, &geom, rec, old_size,
                                   new_size);
            free(rec);
        } else if (st == MDS_ERR_NOTFOUND) {
            st = MDS_OK;    /* unclaimed: its claim sizes the objects */
        }
        if (st != MDS_OK && first == MDS_OK) {
            first = st;
        }
    }
    return first;
}

bool dyn_stripe_object_named(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                             uint32_t ds_id, uint32_t coord)
{
    struct mds_inode inode;
    struct dyn_geom geom;
    enum mds_status st;
    uint32_t count;
    uint32_t k;

    if (ctx == NULL) {
        return true;
    }
    st = mds_cat_ns_getattr(ctx->deps.cat, fileid, &inode);
    if (st == MDS_ERR_NOTFOUND) {
        return false;    /* inode gone: nothing can name it */
    }
    if (st != MDS_OK || !dyn_flags_marked(inode.flags) ||
        dyn_stripe_geom_of(ctx, &inode, &geom) != MDS_OK) {
        return true;
    }
    count = dyn_region_count(&geom);
    for (k = 1; k < count; k++) {
        struct dyn_region_record *rec = NULL;
        struct dyn_region_slot probe;
        bool named;

        st = record_read(ctx, &geom, fileid, k, &rec);
        if (st == MDS_ERR_NOTFOUND) {
            continue;
        }
        if (st != MDS_OK) {
            return true;
        }
        memset(&probe, 0, sizeof(probe));
        probe.ds_id = ds_id;
        probe.coord = coord;
        named = record_names_object(rec, &probe);
        free(rec);
        if (named) {
            return true;
        }
    }
    return false;
}

/* One stripe unit of proxy I/O: the slot object holding @p offset in
 * @p region (region 0 = the inline object). */
static enum mds_status unit_target(struct dyn_stripe_ctx *ctx,
                                   const struct mds_inode *inode,
                                   const struct dyn_geom *geom,
                                   uint32_t region, uint64_t offset,
                                   bool claim, struct dyn_region_slot *slot,
                                   bool *unclaimed)
{
    struct dyn_region_record *rec = NULL;
    enum mds_status st;

    *unclaimed = false;
    if (region == 0U) {
        return region0_entry(ctx, inode, slot);
    }
    st = dyn_stripe_region_get(ctx, inode, geom, region, claim, &rec);
    if (st == MDS_ERR_NOTFOUND) {
        *unclaimed = true;
        return MDS_OK;
    }
    if (st != MDS_OK) {
        return st;
    }
    *slot = rec->slots[dyn_slot_of(geom, region, offset)];
    free(rec);
    return MDS_OK;
}

enum mds_status dyn_stripe_proxy_read(struct dyn_stripe_ctx *ctx,
                                      const struct mds_inode *inode,
                                      uint64_t logical_size,
                                      uint64_t offset, uint32_t count,
                                      void *buf, uint32_t *bytes_read,
                                      bool *eof)
{
    struct dyn_geom geom;
    enum mds_status st;
    uint32_t total = 0;
    uint8_t *out = buf;

    if (ctx == NULL || inode == NULL || buf == NULL || bytes_read == NULL ||
        eof == NULL) {
        return MDS_ERR_INVAL;
    }
    *bytes_read = 0;
    *eof = false;
    if (offset >= logical_size) {
        *eof = true;
        return MDS_OK;
    }
    if ((uint64_t)count > logical_size - offset) {
        count = (uint32_t)(logical_size - offset);
    }
    st = dyn_stripe_geom_of(ctx, inode, &geom);
    if (st != MDS_OK) {
        return st;
    }
    while (total < count) {
        uint64_t pos = offset + total;
        uint32_t region = dyn_region_of(&geom, pos);
        uint64_t end;
        uint64_t chunk_lim;
        uint32_t chunk;
        struct dyn_region_slot slot;
        bool unclaimed = false;
        uint32_t got = 0;
        bool ds_eof = false;

        (void)dyn_region_bounds(&geom, region, NULL, &end, NULL);
        /* The chunk ends at the next unit boundary or the region end. */
        chunk_lim = (pos / geom.unit + 1U) * geom.unit;
        if (chunk_lim > end) {
            chunk_lim = end;
        }
        chunk = count - total;
        if ((uint64_t)chunk > chunk_lim - pos) {
            chunk = (uint32_t)(chunk_lim - pos);
        }
        st = unit_target(ctx, inode, &geom, region, pos, false, &slot,
                         &unclaimed);
        if (st != MDS_OK) {
            return st;
        }
        if (unclaimed) {
            memset(out + total, 0, chunk);
            counter_add(&ctx->c.proxy_zero_reads, 1);
            total += chunk;
            continue;
        }
        st = mds_proxy_read_direct(ctx->deps.proxy, slot.ds_id, inode->fileid,
                                   slot.coord, 0U, pos, out + total, chunk,
                                   &got, &ds_eof);
        if (st == MDS_ERR_NOTFOUND) {
            got = 0;   /* object absent: a hole below EOF */
        } else if (st != MDS_OK) {
            return st;
        }
        if (got < chunk) {
            memset(out + total + got, 0, chunk - got);
        }
        total += chunk;
    }
    *bytes_read = total;
    *eof = (offset + total >= logical_size);
    return MDS_OK;
}

enum mds_status dyn_stripe_proxy_write(struct dyn_stripe_ctx *ctx,
                                       const struct mds_inode *inode,
                                       uint64_t offset, const void *data,
                                       uint32_t data_len,
                                       uint32_t *bytes_written)
{
    struct dyn_geom geom;
    enum mds_status st;
    uint32_t total = 0;
    const uint8_t *in = data;

    if (ctx == NULL || inode == NULL || bytes_written == NULL ||
        (data == NULL && data_len > 0U)) {
        return MDS_ERR_INVAL;
    }
    *bytes_written = 0;
    st = dyn_stripe_geom_of(ctx, inode, &geom);
    if (st != MDS_OK) {
        return st;
    }
    while (total < data_len) {
        uint64_t pos = offset + total;
        uint32_t region = dyn_region_of(&geom, pos);
        uint64_t end;
        uint64_t chunk_lim;
        uint32_t chunk;
        struct dyn_region_slot slot;
        bool unclaimed = false;

        (void)dyn_region_bounds(&geom, region, NULL, &end, NULL);
        chunk_lim = (pos / geom.unit + 1U) * geom.unit;
        if (chunk_lim > end) {
            chunk_lim = end;
        }
        chunk = data_len - total;
        if ((uint64_t)chunk > chunk_lim - pos) {
            chunk = (uint32_t)(chunk_lim - pos);
        }
        st = unit_target(ctx, inode, &geom, region, pos, true, &slot,
                         &unclaimed);
        if (st != MDS_OK) {
            return st;
        }
        if (unclaimed) {
            return MDS_ERR_DELAY;
        }
        st = mds_proxy_write_direct(ctx->deps.proxy, slot.ds_id, inode->fileid,
                                    slot.coord, 0U, pos, in + total, chunk);
        if (st != MDS_OK) {
            return st;
        }
        total += chunk;
    }
    *bytes_written = total;
    return MDS_OK;
}

int dyn_stripe_metrics_render(const struct dyn_stripe_ctx *ctx, char *buf,
                              size_t cap)
{
    int n;

    if (ctx == NULL || buf == NULL) {
        return 0;
    }
#define C(name) ((unsigned long)atomic_load_explicit(&ctx->c.name, memory_order_relaxed))
    n = snprintf(buf, cap,
        "# HELP pnfs_mds_dyn_stripe_gate_open 1 when new files are dynamically striped\n"
        "# TYPE pnfs_mds_dyn_stripe_gate_open gauge\n"
        "pnfs_mds_dyn_stripe_gate_open %u\n"
        "# HELP pnfs_mds_dyn_stripe_claims_total region claims by source\n"
        "# TYPE pnfs_mds_dyn_stripe_claims_total counter\n"
        "pnfs_mds_dyn_stripe_claims_total{kind=\"foreground\"} %lu\n"
        "pnfs_mds_dyn_stripe_claims_total{kind=\"background\"} %lu\n"
        "pnfs_mds_dyn_stripe_claims_total{kind=\"reuse_only\"} %lu\n"
        "# HELP pnfs_mds_dyn_stripe_objects_total private objects created / queued for GC\n"
        "# TYPE pnfs_mds_dyn_stripe_objects_total counter\n"
        "pnfs_mds_dyn_stripe_objects_total{kind=\"created\"} %lu\n"
        "pnfs_mds_dyn_stripe_objects_total{kind=\"gc\"} %lu\n"
        "# HELP pnfs_mds_dyn_stripe_publish_total record publication outcomes\n"
        "# TYPE pnfs_mds_dyn_stripe_publish_total counter\n"
        "pnfs_mds_dyn_stripe_publish_total{outcome=\"ok\"} %lu\n"
        "pnfs_mds_dyn_stripe_publish_total{outcome=\"identical\"} %lu\n"
        "pnfs_mds_dyn_stripe_publish_total{outcome=\"adopt\"} %lu\n"
        "pnfs_mds_dyn_stripe_publish_total{outcome=\"indoubt\"} %lu\n"
        "pnfs_mds_dyn_stripe_publish_total{outcome=\"stale\"} %lu\n"
        "pnfs_mds_dyn_stripe_publish_total{outcome=\"io\"} %lu\n"
        "# HELP pnfs_mds_dyn_stripe_guard_delay_total LAYOUTGETs answered DELAY by "
        "the duplicate-grant guard\n"
        "# TYPE pnfs_mds_dyn_stripe_guard_delay_total counter\n"
        "pnfs_mds_dyn_stripe_guard_delay_total %lu\n"
        "# HELP pnfs_mds_dyn_stripe_ahead_total ahead-of-need job outcomes\n"
        "# TYPE pnfs_mds_dyn_stripe_ahead_total counter\n"
        "pnfs_mds_dyn_stripe_ahead_total{outcome=\"queued\"} %lu\n"
        "pnfs_mds_dyn_stripe_ahead_total{outcome=\"duplicate\"} %lu\n"
        "pnfs_mds_dyn_stripe_ahead_total{outcome=\"dropped\"} %lu\n"
        "pnfs_mds_dyn_stripe_ahead_total{outcome=\"done\"} %lu\n"
        "pnfs_mds_dyn_stripe_ahead_total{outcome=\"skipped\"} %lu\n"
        "pnfs_mds_dyn_stripe_ahead_total{outcome=\"failed\"} %lu\n"
        "pnfs_mds_dyn_stripe_ahead_total{outcome=\"cancelled\"} %lu\n"
        "# HELP pnfs_mds_dyn_stripe_fg_wait_total foreground claims that met a running job\n"
        "# TYPE pnfs_mds_dyn_stripe_fg_wait_total counter\n"
        "pnfs_mds_dyn_stripe_fg_wait_total{outcome=\"found\"} %lu\n"
        "pnfs_mds_dyn_stripe_fg_wait_total{outcome=\"claim\"} %lu\n"
        "pnfs_mds_dyn_stripe_fg_wait_total{outcome=\"timeout\"} %lu\n"
        "# HELP pnfs_mds_dyn_stripe_escalations_total streaming escalations\n"
        "# TYPE pnfs_mds_dyn_stripe_escalations_total counter\n"
        "pnfs_mds_dyn_stripe_escalations_total %lu\n"
        "# HELP pnfs_mds_dyn_stripe_proxy_zero_reads_total proxy READ units of unclaimed regions\n"
        "# TYPE pnfs_mds_dyn_stripe_proxy_zero_reads_total counter\n"
        "pnfs_mds_dyn_stripe_proxy_zero_reads_total %lu\n"
        "# HELP pnfs_mds_dyn_stripe_grow_total objects grown to a new size "
        "(sentinel writes; allocated = fallocate where the byte may not be written)\n"
        "# TYPE pnfs_mds_dyn_stripe_grow_total counter\n"
        "pnfs_mds_dyn_stripe_grow_total{outcome=\"ok\"} %lu\n"
        "pnfs_mds_dyn_stripe_grow_total{outcome=\"failed\"} %lu\n"
        "pnfs_mds_dyn_stripe_grow_total{outcome=\"skipped\"} %lu\n"
        "pnfs_mds_dyn_stripe_grow_total{outcome=\"allocated\"} %lu\n"
        "# HELP pnfs_mds_dyn_stripe_claim_seconds_total claim wall time (sum) and count\n"
        "# TYPE pnfs_mds_dyn_stripe_claim_seconds_total counter\n"
        "pnfs_mds_dyn_stripe_claim_seconds_total %.6f\n"
        "pnfs_mds_dyn_stripe_claim_count_total %lu\n",
        dyn_stripe_enabled(ctx) ? 1U : 0U,
        C(claims_fg), C(claims_bg), C(claims_reuse_only),
        C(objects_created), C(objects_gc),
        C(publish_ok), C(publish_identical), C(publish_adopt),
        C(publish_indoubt), C(publish_stale), C(publish_io),
        C(guard_delay),
        C(ahead_queued), C(ahead_duplicate), C(ahead_dropped), C(ahead_done),
        C(ahead_skipped), C(ahead_failed), C(ahead_cancelled),
        C(fg_wait_found), C(fg_wait_claim), C(fg_wait_timeout),
        C(escalations), C(proxy_zero_reads), C(grow_ok), C(grow_failed),
        C(grow_skipped), C(grow_allocated),
        (double)C(claim_ns_sum) / 1e9, C(claim_count));
#undef C
    if (n < 0 || (size_t)n >= cap) {
        return -1;
    }
    return n;
}
