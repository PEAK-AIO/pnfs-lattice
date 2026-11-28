/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * ds_prealloc.c -- ring-buffered DS pre-creation pool (ENABLE_DS_PREALLOC=ON).
 *
 * Design: docs/prealloc-gc-design.md S4.
 *
 * Goal: a CREATE burst sees a ~100% fast-path hit by keeping rings of
 * already-created DS stub files (0-byte files with a captured NFS FH and
 * a reserved fileid) ready to hand out.  On pop() the OPEN(CREATE) path
 * pays no DS round-trip: it takes a ready (fileid, ds_id, nfs_fh) slot
 * and ns_create persists it as the inode's stripe-map row.
 *
 * Structure:
 *   - R independent rings (cfg.prealloc_ring_count, default 4), each with
 *     its own lock + refill worker thread, so producers and consumers do
 *     not contend across rings.
 *   - DS ownership: the registry snapshot is sorted by ds_id and the DS
 *     at position p belongs to MDS (p % cluster_size), so every MDS head
 *     computes the same split whatever order the backend returns.  With
 *     fewer DSes (D) than MDS heads, MDS m shares DS (m - 1) % D, so every
 *     head has a DS.
 *   - Ring mapping: with E DSes owned by this MDS and R rings, ring r
 *     serves the owned DSes whose index q has q % R == r when E >= R, and
 *     owned DS r % E when E < R.  Every ring has work, the whole pool is
 *     usable, and a dead DS stalls only the rings that serve it.
 *   - Refill workers sleep on a condition variable: a full ring wakes on
 *     the next pop or after a 1 s health tick, a ring with no usable DS
 *     waits 1 s, and failures back off from 20 ms to 1 s.
 *   - pop() round-robins rings for an O(1) take; if every ring is empty
 *     it falls back to a synchronous select+create (correctness first).
 *
 * DS health and identity:
 *   The registry -- where ds_health records ONLINE/OFFLINE -- is re-read
 *   at most once per second, by a monitor thread that never touches a DS
 *   (so a dead DS behind a hard NFS mount, which can block every refill
 *   worker, cannot delay it).  A slot is handed out only while its DS is
 *   usable: registered, ONLINE and verified.  Slots of a DS that is not
 *   usable are parked: kept, never handed out.  When the DS is ONLINE
 *   again, a worker looks up the file handle of one parked slot on the
 *   DS: if it still matches, the parked slots go back into the rings; if
 *   not, they are dropped (see Persistence).  A DS whose address or
 *   export changes is treated the same way.  A worker blocked inside one
 *   DS does not hold up the check of another (rings_ready_for()).
 *
 * Generations:
 *   Each DS has a generation, bumped whenever it stops being usable or
 *   changes address or export, and each slot records the generation
 *   under which its file is known to be on the DS's current storage
 *   (made then, or confirmed by a check since).  Only a slot of its DS's
 *   current generation is handed out, put into a ring or reclaimed
 *   through the GC; any other slot -- one that was in flight while its
 *   DS changed, say -- is parked or dropped.
 *
 * Persistence:
 *   Every produced slot is written to the catalogue mds_prealloc_pool
 *   table; its row is deleted when the slot is handed out (by pop() or in
 *   the caller's create transaction, see ds_prealloc_pop_ex()).  A slot
 *   that is never handed out and whose file is known to be on its DS's
 *   current storage is destroyed only by mds_cat_prealloc_pool_reclaim(),
 *   which inserts the GC record and deletes the pool row in one
 *   transaction, and only while its DS is usable.  A crash therefore
 *   leaves either the row or the GC record of such a slot, never both
 *   and never neither.  Any other unused slot is dropped: only its pool
 *   row is deleted and its file, if any, is left alone.  The GC unlinks
 *   by name on whatever storage the DS id points to when it runs, and a
 *   replaced or re-addressed DS may hold an unrelated file under that
 *   name.  At init the rows of this MDS are scanned, rows whose fileid is
 *   already an inode (consumed) are deleted without touching their DS
 *   file, and the rest are parked until their DS has been verified:
 *   catalogue reads only, no DS I/O at start.  Backends without the pool
 *   ops run with in-memory rings only.
 *
 * Locking (always taken in this order, never the reverse):
 *   refresh_lock -> ring->lock -> ds_lock
 *   refresh_lock serialises registry reads, ring->lock protects one ring,
 *   and ds_lock protects the snapshot, the per-DS table and the parked
 *   and reclaim lists.  monitor_lock only guards the monitor's sleep and
 *   is never held with another lock.  The usable flags and the state
 *   epoch are atomics written under ds_lock and read without it.  Apart
 *   from the registry read under refresh_lock, no lock is held across
 *   catalogue or DS I/O.
 */
#include "ds_prealloc.h"

#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>
#include <pthread.h>
#include <time.h>
#include <errno.h>

#include "mds_catalogue.h"
#include "ds_cache.h"
#include "placement.h"
#include "proxy_io.h"
#include "mds_log.h"
#include "mds_metrics.h"
#include "pnfs_mds.h"
#include "synth_uid.h"    /* mds_ds_synth_gen */

#define DS_PREALLOC_DEFAULT_STRIPE_UNIT  ((uint32_t)(64U * 1024U))
#define DS_PREALLOC_DEFAULT_RING_COUNT   4U
#define DS_PREALLOC_MAX_RING_COUNT       64U
#define DS_PREALLOC_MIN_RING_DEPTH       8U
/* Exclusive bound on a slot's ds_id; also the size of ctx->usable[]. */
#define DS_PREALLOC_DS_ID_LIMIT          65536U
/* Health tick: registry TTL, idle wait and verification retry delay. */
#define DS_PREALLOC_TICK_NS              (1000LL * 1000LL * 1000LL)
/* Refill failure backoff, doubling from MIN up to MAX. */
#define DS_PREALLOC_BACKOFF_MIN_NS       (20LL * 1000LL * 1000LL)
#define DS_PREALLOC_BACKOFF_MAX_NS       DS_PREALLOC_TICK_NS
/* Slots a worker prepares before it looks at DS state again. */
#define DS_PREALLOC_ROUND_MAX            64U
/* Queued slots a worker reclaims per round. */
#define DS_PREALLOC_RECLAIM_BATCH        64U
/* DS returns / verifications a worker handles per round. */
#define DS_PREALLOC_SERVICE_MAX          64U
/* Pool-row delete failures one pop tolerates before it falls back. */
#define DS_PREALLOC_POP_DELETE_TRIES     2U
/* DS state changes listed in the log per registry refresh. */
#define DS_PREALLOC_MAX_EVENTS           16U
/* Most slots a parked or reclaim list holds (far above any pool size). */
#define DS_PREALLOC_VEC_MAX              (1U << 22)
/* Slot generation: its file is not known to be on its DS's storage. */
#define DS_PREALLOC_GEN_UNKNOWN          UINT32_MAX

struct prealloc_slot {
    uint64_t                fileid;
    uint32_t                stripe_unit;
    /* Generation of its DS (ds_track.gen) under which its file is known
     * to be on the DS's current storage, or DS_PREALLOC_GEN_UNKNOWN. */
    uint32_t                gen;
    bool                    has_row;   /* its mds_prealloc_pool row exists */
    struct mds_ds_map_entry entry;     /* ds_id + nfs_fh(_len) */
};

/* A full list is at most 1 GiB, so its byte size fits any size_t. */
_Static_assert(sizeof(struct prealloc_slot) <= 256U,
               "a full slot list must stay within 1 GiB");

/* Growable array of slots: the parked and reclaim lists. */
struct slot_vec {
    struct prealloc_slot *items;
    uint32_t              count;
    uint32_t              cap;
};

/* The rings that serve one DS: first, first + step, ... (count rings). */
struct ring_span {
    uint32_t first;
    uint32_t step;
    uint32_t count;            /* 0 when no ring serves the DS */
};

/*
 * What the pool knows about one DS (ds_lock).  An entry is created the
 * first time its ds_id is seen and is never removed, so slots parked for
 * a DS that left the registry stay accounted for.
 */
struct ds_track {
    uint32_t           ds_id;
    bool               registered;  /* in the latest registry snapshot */
    bool               online;      /* registered and DS_ONLINE */
    bool               verified;    /* identity checked since the DS was
                                     * last unavailable, or nothing to
                                     * check (no parked slots) */
    bool               verifying;   /* a worker is checking it now */
    bool               returning;   /* its verified slots are going back
                                     * into the rings: no new slots on it
                                     * until they are all in */
    int32_t            elig_idx;    /* index among this MDS's DSes, -1 */
    uint32_t           gen;         /* generation: bumped whenever the DS
                                     * stops being usable or moves; a
                                     * check started under an older gen
                                     * is ignored, and only slots of this
                                     * gen are used (see Generations) */
    uint64_t           invalid_epoch; /* epoch at which it was last
                                       * invalidated: it is verified only
                                       * once every ring has synced to it
                                       * or is busy inside another DS
                                       * (see rings_ready_for()) */
    uint32_t           parked;      /* slots of this DS in ctx->parked */
    struct timespec    retry_at;    /* next verification attempt */
    struct mds_ds_info info;        /* latest registry entry */
};

struct ds_prealloc_ctx;

struct prealloc_ring {
    struct ds_prealloc_ctx *ctx;       /* back-pointer (borrowed) */
    uint32_t                index;

    pthread_mutex_t         lock;
    pthread_cond_t          not_full;  /* wakes the refill worker */
    bool                    lock_ready;/* lock + not_full initialised */
    struct prealloc_slot   *slots;
    uint32_t                cap;
    uint32_t                head;
    uint32_t                tail;
    uint32_t                count;

    /* Refill-worker private: the usable DSes this ring produces on. */
    struct mds_ds_info     *ds_buf;
    uint32_t                ds_buf_count;
    uint32_t                ds_buf_cap;
    /* Epoch this ring last synced to (written by its worker only;
     * UINT64_MAX until the first sync). */
    _Atomic uint64_t        seen_epoch;
    /* DS (ds_id + 1) whose file system this ring's worker is in -- making
     * a slot or checking the DS, possibly blocked behind a hard mount --
     * or 0.  Set by the worker under ds_lock, cleared without it. */
    _Atomic uint32_t        busy_ds;

    pthread_t               refill;
    bool                    refill_started;
};

/* Fields are ordered by size to avoid padding; the comments say which
 * lock, if any, protects them. */
struct ds_prealloc_ctx {
    const struct mds_catalogue *cat;
    struct mds_proxy_ctx       *proxy;
    /* Attached after init, while the workers already run: atomic. */
    const struct ds_cache * _Atomic cache;
    struct prealloc_ring       *rings;
    uint64_t                    capacity;      /* slots over all rings */
    enum mds_placement_policy   policy;
    uint32_t                    stripe_unit;
    uint32_t                    self_mds_id;   /* 0 = single-MDS */
    uint32_t                    cluster_size;  /* >=1 */
    uint32_t                    ring_count;
    _Atomic uint32_t            pop_rr;

    /* refresh_lock: registry reads and their time stamp (and snap_read,
     * below). */
    pthread_mutex_t             refresh_lock;
    struct timespec             snap_stamp;    /* CLOCK_MONOTONIC */

    /* DS state monitor: re-reads the registry every tick. */
    pthread_mutex_t             monitor_lock;
    pthread_cond_t              monitor_cond;  /* signalled on stop */
    pthread_t                   monitor;

    /* ds_lock: the fields below, up to the atomics. */
    pthread_mutex_t             ds_lock;
    struct mds_ds_info         *snap;          /* registry, by ds_id */
    uint32_t                    snap_count;
    uint32_t                    elig_count;    /* DSes owned by this MDS */
    struct ds_track            *tracks;        /* sorted by ds_id */
    uint32_t                    track_count;
    uint32_t                    track_cap;
    struct slot_vec             parked;        /* held until DS usable */
    struct slot_vec             reclaim;       /* to destroy (DS online) */
    struct timespec             reclaim_retry_at;

    _Atomic uint64_t            epoch;         /* bumped on DS changes */
    _Atomic uint64_t            kick;          /* bumped to wake workers */
    /* [DS_PREALLOC_DS_ID_LIMIT]: gen + 1 while the DS is usable, else 0 */
    _Atomic uint32_t           *usable;

    bool                        snap_read;     /* refresh_lock */
    bool                        monitor_ready; /* lock + cond initialised */
    bool                        monitor_started;
    bool                        locks_ready;   /* set once, at init */
    _Atomic bool                stop;
    /* Both set after init, while the workers already run: atomic. */
    _Atomic bool                synthetic_fh;
    _Atomic bool                synth_owner;   /* v8: ds_synth_owner mode */
};

/* -----------------------------------------------------------------------
 * Small helpers
 * ----------------------------------------------------------------------- */

static void mfetch_add(_Atomic uint64_t *c, uint64_t v)
{
    atomic_fetch_add_explicit(c, v, memory_order_relaxed);
}

static void mfetch_sub(_Atomic uint64_t *c, uint64_t v)
{
    atomic_fetch_sub_explicit(c, v, memory_order_relaxed);
}

static bool pool_stopping(struct ds_prealloc_ctx *ctx)
{
    return atomic_load_explicit(&ctx->stop, memory_order_acquire);
}

static void epoch_bump(struct ds_prealloc_ctx *ctx)
{
    atomic_fetch_add_explicit(&ctx->epoch, 1, memory_order_acq_rel);
}

/* Deterministic synthetic FH for test fixtures with no live proxy. */
static void synth_fh(struct mds_ds_map_entry *e, uint64_t fileid)
{
    memset(e->nfs_fh, 0, sizeof(e->nfs_fh));
    e->nfs_fh_len = 16;
    for (uint32_t i = 0; i < 8; i++) {
        e->nfs_fh[i]     = (uint8_t)(fileid >> (8 * i));
        e->nfs_fh[8 + i] = (uint8_t)(e->ds_id >> ((8 * i) & 24));
    }
}

/* Read CLOCK_MONOTONIC; false (and *now zeroed) without a clock. */
static bool mono_now(struct timespec *now)
{
    if (clock_gettime(CLOCK_MONOTONIC, now) == 0) {
        return true;
    }
    now->tv_sec = 0;
    now->tv_nsec = 0;
    return false;
}

/* Nanoseconds from @a to @b, or 0 if @b is earlier. */
static uint64_t ts_since_ns(const struct timespec *a,
                            const struct timespec *b)
{
    int64_t delta = ((int64_t)(b->tv_sec - a->tv_sec) * 1000000000LL) +
                    (int64_t)(b->tv_nsec - a->tv_nsec);

    return (delta < 0) ? 0U : (uint64_t)delta;
}

/* True when @a is earlier than @b. */
static bool ts_before(const struct timespec *a, const struct timespec *b)
{
    return (a->tv_sec < b->tv_sec) ||
           (a->tv_sec == b->tv_sec && a->tv_nsec < b->tv_nsec);
}

/* @ts plus @ns nanoseconds (@ns >= 0). */
static struct timespec ts_add_ns(struct timespec ts, int64_t ns)
{
    ts.tv_sec += (time_t)(ns / 1000000000LL);
    ts.tv_nsec += (long)(ns % 1000000000LL);
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec += 1;
        ts.tv_nsec -= 1000000000L;
    }
    return ts;
}

/* Monotonic deadline @ns from now.  Without a clock it is the epoch, so a
 * wait on it returns at once instead of never. */
static struct timespec deadline_after(int64_t ns)
{
    struct timespec now;

    if (!mono_now(&now)) {
        return now;
    }
    return ts_add_ns(now, ns);
}

/* -----------------------------------------------------------------------
 * Slot lists
 * ----------------------------------------------------------------------- */

/*
 * Make room for @extra more slots; false when memory runs out or the
 * list would exceed DS_PREALLOC_VEC_MAX slots.
 */
static bool slot_vec_reserve(struct slot_vec *vec, uint32_t extra)
{
    struct prealloc_slot *grown;
    uint32_t need;
    uint32_t new_cap;

    if (extra > DS_PREALLOC_VEC_MAX - vec->count) {
        return false;    /* count <= DS_PREALLOC_VEC_MAX always holds */
    }
    need = vec->count + extra;
    if (need <= vec->cap) {
        return true;
    }
    new_cap = (vec->cap == 0U) ? 64U : vec->cap;
    while (new_cap < need) {
        new_cap *= 2U;    /* stays below 2 * DS_PREALLOC_VEC_MAX */
    }
    if (new_cap > DS_PREALLOC_VEC_MAX) {
        new_cap = DS_PREALLOC_VEC_MAX;
    }
    grown = realloc(vec->items, (size_t)new_cap * sizeof(*grown));
    if (grown == NULL) {
        return false;
    }
    vec->items = grown;
    vec->cap = new_cap;
    return true;
}

/* Append @slot; false (nothing changed) when memory runs out. */
static bool slot_vec_push(struct slot_vec *vec,
                          const struct prealloc_slot *slot)
{
    if (!slot_vec_reserve(vec, 1U)) {
        return false;
    }
    vec->items[vec->count++] = *slot;
    return true;
}

static void slot_vec_free(struct slot_vec *vec)
{
    free(vec->items);
    vec->items = NULL;
    vec->count = 0;
    vec->cap = 0;
}

/* -----------------------------------------------------------------------
 * Per-DS state (all with ds_lock held)
 * ----------------------------------------------------------------------- */

/* Position of @ds_id in ctx->tracks, or where it would be inserted. */
static uint32_t track_lower_bound(const struct ds_prealloc_ctx *ctx,
                                  uint32_t ds_id)
{
    uint32_t lo = 0;
    uint32_t hi = ctx->track_count;

    while (lo < hi) {
        uint32_t mid = lo + ((hi - lo) / 2U);

        if (ctx->tracks[mid].ds_id < ds_id) {
            lo = mid + 1U;
        } else {
            hi = mid;
        }
    }
    return lo;
}

/* The entry for @ds_id, or NULL when it has never been seen. */
static struct ds_track *track_find(struct ds_prealloc_ctx *ctx,
                                   uint32_t ds_id)
{
    uint32_t pos = track_lower_bound(ctx, ds_id);

    if (pos < ctx->track_count && ctx->tracks[pos].ds_id == ds_id) {
        return &ctx->tracks[pos];
    }
    return NULL;
}

/*
 * The entry for @ds_id, created (unregistered, unverified) when new; NULL
 * for a ds_id at or above DS_PREALLOC_DS_ID_LIMIT or when memory runs
 * out.  Creating an entry moves the later ones, so no pointer into
 * ctx->tracks survives this call.
 */
static struct ds_track *track_get(struct ds_prealloc_ctx *ctx,
                                  uint32_t ds_id)
{
    struct ds_track *trk;
    uint32_t pos;

    if (ds_id >= DS_PREALLOC_DS_ID_LIMIT) {
        return NULL;
    }
    pos = track_lower_bound(ctx, ds_id);
    if (pos < ctx->track_count && ctx->tracks[pos].ds_id == ds_id) {
        return &ctx->tracks[pos];
    }
    if (ctx->track_count == ctx->track_cap) {
        /* At most DS_PREALLOC_DS_ID_LIMIT distinct ids: no overflow. */
        uint32_t new_cap = (ctx->track_cap == 0U) ? 8U
                                                  : ctx->track_cap * 2U;
        struct ds_track *grown = realloc(ctx->tracks,
                                         (size_t)new_cap * sizeof(*grown));

        if (grown == NULL) {
            return NULL;
        }
        ctx->tracks = grown;
        ctx->track_cap = new_cap;
    }
    memmove(&ctx->tracks[pos + 1U], &ctx->tracks[pos],
            (size_t)(ctx->track_count - pos) * sizeof(*ctx->tracks));
    ctx->track_count++;
    trk = &ctx->tracks[pos];
    memset(trk, 0, sizeof(*trk));
    trk->ds_id = ds_id;
    trk->elig_idx = -1;
    return trk;
}

static bool track_usable(const struct ds_track *trk)
{
    return trk->registered && trk->online && trk->verified;
}

/*
 * Publish whether @trk is usable, and under which generation, to the
 * lock-free word pop() reads.  Returns +1 when it became usable, -1 when
 * it stopped being usable, 0 when neither.
 */
static int track_publish(struct ds_prealloc_ctx *ctx,
                         const struct ds_track *trk)
{
    /* gen is never DS_PREALLOC_GEN_UNKNOWN, so gen + 1 is never 0. */
    uint32_t now = track_usable(trk) ? trk->gen + 1U : 0U;
    uint32_t before = atomic_exchange_explicit(&ctx->usable[trk->ds_id],
                                               now, memory_order_acq_rel);

    if ((before != 0U) == (now != 0U)) {
        return 0;
    }
    return (now != 0U) ? 1 : -1;
}

/* Start a new generation of @trk: none of its slots is known to be on its
 * storage any more.  ds_lock held. */
static void track_new_gen(struct ds_track *trk)
{
    trk->gen = (trk->gen + 1U == DS_PREALLOC_GEN_UNKNOWN) ? 0U
                                                          : trk->gen + 1U;
}

/*
 * Can the DS @ds_id, invalidated at @epoch, be checked now?  Every ring
 * must have synced to @epoch, i.e. parked its slots of DSes unusable by
 * then -- except a ring whose worker is inside another DS (making a slot
 * or checking it, possibly blocked behind a hard mount): that worker is
 * not making a slot of @ds_id, and rings_help_busy() parks the unusable
 * slots of its ring on its behalf.  Whatever of @ds_id is still in such a
 * ring belongs to an older generation and is never handed out.  A ring
 * that never synced has never produced.  ds_lock held.
 */
static bool rings_ready_for(struct ds_prealloc_ctx *ctx, uint64_t epoch,
                            uint32_t ds_id)
{
    for (uint32_t i = 0; i < ctx->ring_count; i++) {
        const struct prealloc_ring *ring = &ctx->rings[i];
        uint64_t seen = atomic_load_explicit(&ring->seen_epoch,
                                             memory_order_acquire);
        uint32_t busy;

        if (seen == UINT64_MAX || seen >= epoch) {
            continue;
        }
        busy = atomic_load_explicit(&ring->busy_ds, memory_order_acquire);
        if (busy != 0U && busy != ds_id + 1U) {
            continue;
        }
        return false;
    }
    return true;
}

/*
 * May @slot be handed out or put into a ring now: is its DS usable and
 * the slot of the DS's current generation?  Lock-free; safe from any
 * thread.
 */
static bool slot_ds_usable(struct ds_prealloc_ctx *ctx,
                           const struct prealloc_slot *slot)
{
    return slot->entry.ds_id < DS_PREALLOC_DS_ID_LIMIT &&
           slot->gen != DS_PREALLOC_GEN_UNKNOWN &&
           atomic_load_explicit(&ctx->usable[slot->entry.ds_id],
                                memory_order_acquire) == slot->gen + 1U;
}

/* Does ring @r produce on the owned DS with index @q (-1: not owned)? */
static bool ring_serves(const struct ds_prealloc_ctx *ctx, uint32_t r,
                        int32_t q)
{
    uint32_t owned = ctx->elig_count;

    if (q < 0 || owned == 0U) {
        return false;
    }
    if (owned >= ctx->ring_count) {
        return ((uint32_t)q % ctx->ring_count) == r;
    }
    return (uint32_t)q == (r % owned);
}

/* The rings that serve the owned DS with index @q (none when -1). */
static struct ring_span ring_span_for(const struct ds_prealloc_ctx *ctx,
                                      int32_t q)
{
    struct ring_span span = {0U, 1U, 0U};
    uint32_t owned = ctx->elig_count;

    if (q < 0 || (uint32_t)q >= owned) {
        return span;
    }
    if (owned >= ctx->ring_count) {
        span.first = (uint32_t)q % ctx->ring_count;
        span.step = ctx->ring_count;
        span.count = 1U;
    } else {
        span.first = (uint32_t)q;
        span.step = owned;
        span.count = (ctx->ring_count - (uint32_t)q + owned - 1U) / owned;
    }
    return span;
}

/*
 * Park @slot until its DS is usable again.  Returns false when the slot
 * cannot be kept (bad ds_id or no memory): it is then only forgotten in
 * memory -- its pool row stays, and the next start recovers it.
 */
static bool park_slot_locked(struct ds_prealloc_ctx *ctx,
                             const struct prealloc_slot *slot)
{
    struct ds_track *trk = track_get(ctx, slot->entry.ds_id);

    if (trk == NULL || !slot_vec_push(&ctx->parked, slot)) {
        return false;
    }
    trk->parked++;
    mfetch_add(&g_branch_metrics.prealloc_parked_entries, 1);
    return true;
}

/*
 * Move the parked slots of @trk to @dst, stamped with generation @stamp.
 * With @current_only, only those of the DS's current generation go to
 * @dst; the others go to the reclaim list stamped unknown, so that only
 * their pool rows are deleted, and are counted in *stale.  A slot a list
 * has no room for stays parked.  Returns how many went to @dst.  ds_lock
 * held.
 */
static uint32_t parked_take(struct ds_prealloc_ctx *ctx,
                            struct ds_track *trk, struct slot_vec *dst,
                            uint32_t stamp, bool current_only,
                            uint32_t *stale)
{
    uint32_t kept = 0;
    uint32_t moved = 0;
    uint32_t dropped = 0;

    for (uint32_t i = 0; i < ctx->parked.count; i++) {
        struct prealloc_slot slot = ctx->parked.items[i];
        bool ours = (slot.entry.ds_id == trk->ds_id);

        if (ours && current_only && slot.gen != trk->gen) {
            slot.gen = DS_PREALLOC_GEN_UNKNOWN;
            if (slot_vec_push(&ctx->reclaim, &slot)) {
                dropped++;
                continue;
            }
        } else if (ours) {
            slot.gen = stamp;
            if (slot_vec_push(dst, &slot)) {
                moved++;
                continue;
            }
        }
        /* kept <= i: this never overwrites a slot not yet read. */
        ctx->parked.items[kept++] = ctx->parked.items[i];
    }
    ctx->parked.count = kept;
    trk->parked = (moved + dropped <= trk->parked)
                      ? (trk->parked - moved - dropped) : 0U;
    mfetch_sub(&g_branch_metrics.prealloc_parked_entries, moved + dropped);
    *stale = dropped;
    return moved;
}

/* Copy the first parked slot of @ds_id into @out. */
static bool parked_first(const struct ds_prealloc_ctx *ctx, uint32_t ds_id,
                         struct prealloc_slot *out)
{
    for (uint32_t i = 0; i < ctx->parked.count; i++) {
        if (ctx->parked.items[i].entry.ds_id == ds_id) {
            *out = ctx->parked.items[i];
            return true;
        }
    }
    return false;
}

/* -----------------------------------------------------------------------
 * DS registry snapshot
 * ----------------------------------------------------------------------- */

enum ds_event_kind {
    DS_EVENT_USABLE,
    DS_EVENT_UNUSABLE,
    DS_EVENT_MOVED,
    DS_EVENT_UNTRACKED      /* no memory to track it: ignored for now */
};

/* DS changes seen by one registry refresh, logged after ds_lock. */
struct ds_events {
    uint32_t           ds_id[DS_PREALLOC_MAX_EVENTS];
    enum ds_event_kind kind[DS_PREALLOC_MAX_EVENTS];
    uint32_t           count;
    uint32_t           unlisted;     /* changes beyond the arrays */
};

static void ds_events_add(struct ds_events *events, uint32_t ds_id,
                          enum ds_event_kind kind)
{
    if (events->count >= DS_PREALLOC_MAX_EVENTS) {
        events->unlisted++;
        return;
    }
    events->ds_id[events->count] = ds_id;
    events->kind[events->count] = kind;
    events->count++;
}

static const char *ds_event_text(enum ds_event_kind kind)
{
    switch (kind) {
    case DS_EVENT_USABLE:
        return "available for pre-creation";
    case DS_EVENT_UNUSABLE:
        return "unavailable (offline, draining or removed): its slots are "
               "held back";
    case DS_EVENT_MOVED:
        return "address or export changed: its slots are held until it is "
               "verified";
    case DS_EVENT_UNTRACKED:
        return "not tracked (out of memory): ignored until the next "
               "registry read";
    default:
        return "changed";
    }
}

/* Log one DS change: becoming available is news, the rest a warning. */
static void log_ds_event(uint32_t ds_id, enum ds_event_kind kind)
{
    if (kind == DS_EVENT_USABLE) {
        MDS_LOG_INFO(LOG_COMP_MDS, "ds_prealloc: DS %u %s",
                     (unsigned)ds_id, ds_event_text(kind));
    } else {
        MDS_LOG_WARN(LOG_COMP_MDS, "ds_prealloc: DS %u %s",
                     (unsigned)ds_id, ds_event_text(kind));
    }
}

static void ds_events_log(const struct ds_events *events)
{
    for (uint32_t i = 0; i < events->count; i++) {
        log_ds_event(events->ds_id[i], events->kind[i]);
    }
    if (events->unlisted > 0U) {
        MDS_LOG_INFO(LOG_COMP_MDS,
            "ds_prealloc: %u more DS changes not listed",
            (unsigned)events->unlisted);
    }
}

static int ds_info_cmp(const void *a, const void *b)
{
    const struct mds_ds_info *da = a;
    const struct mds_ds_info *db = b;

    return (da->ds_id > db->ds_id) - (da->ds_id < db->ds_id);
}

static bool str_field_equal(const char *a, const char *b, size_t size)
{
    return strncmp(a, b, size) == 0;
}

/* Same DS endpoint: address, host, export and ports. */
static bool ds_identity_equal(const struct mds_ds_info *a,
                              const struct mds_ds_info *b)
{
    return a->port == b->port && a->tcp_port == b->tcp_port &&
           str_field_equal(a->addr, b->addr, sizeof(a->addr)) &&
           str_field_equal(a->host, b->host, sizeof(a->host)) &&
           str_field_equal(a->export_path, b->export_path,
                           sizeof(a->export_path));
}

/* Every field placement or the pool reads (struct padding ignored). */
static bool ds_info_equal(const struct mds_ds_info *a,
                          const struct mds_ds_info *b)
{
    return a->ds_id == b->ds_id && a->state == b->state &&
           a->tier == b->tier && a->total_bytes == b->total_bytes &&
           a->used_bytes == b->used_bytes && a->mode == b->mode &&
           a->transport == b->transport && a->rdma_port == b->rdma_port &&
           a->capabilities == b->capabilities && a->weight == b->weight &&
           ds_identity_equal(a, b);
}

/*
 * Keep only entries a slot can name (ds_id below the limit), sort them by
 * ds_id -- the order the ownership split is computed on -- and drop
 * repeated ids.  Returns the new count.
 */
static uint32_t snapshot_normalize(struct mds_ds_info *list, uint32_t count)
{
    uint32_t kept = 0;
    uint32_t unique = 0;

    if (list == NULL) {
        return 0;
    }
    for (uint32_t i = 0; i < count; i++) {
        if (list[i].ds_id < DS_PREALLOC_DS_ID_LIMIT) {
            list[kept++] = list[i];
        }
    }
    if (kept > 1U) {
        qsort(list, kept, sizeof(*list), ds_info_cmp);
    }
    for (uint32_t i = 0; i < kept; i++) {
        if (unique == 0U || list[unique - 1U].ds_id != list[i].ds_id) {
            list[unique++] = list[i];
        }
    }
    return unique;
}

/*
 * Fold one registry entry (@info, NULL when the DS is not registered)
 * into @trk.  Going offline, being removed or changing address/export
 * invalidates the verification as of @next_epoch, the epoch the caller
 * publishes for this change; ds_service_one() verifies the DS again.
 * Returns true when anything the pool acts on changed.  ds_lock held.
 */
static bool track_update(struct ds_prealloc_ctx *ctx, struct ds_track *trk,
                         const struct mds_ds_info *info,
                         uint64_t next_epoch, struct ds_events *events)
{
    bool reg = (info != NULL);
    bool online = reg && info->state == DS_ONLINE;
    bool moved = reg && trk->registered &&
                 !ds_identity_equal(&trk->info, info);
    bool changed = (reg != trk->registered) || (online != trk->online);
    int transition;

    if ((trk->online && !online) || moved) {
        trk->verified = false;
        track_new_gen(trk);
        trk->invalid_epoch = next_epoch;
    }
    if (moved) {
        ds_events_add(events, trk->ds_id, DS_EVENT_MOVED);
        changed = true;
    }
    if (reg && !ds_info_equal(&trk->info, info)) {
        changed = true;
    }
    trk->registered = reg;
    trk->online = online;
    if (reg) {
        trk->info = *info;
    }
    transition = track_publish(ctx, trk);
    if (transition != 0) {
        ds_events_add(events, trk->ds_id,
                      (transition > 0) ? DS_EVENT_USABLE : DS_EVENT_UNUSABLE);
        changed = true;
    }
    return changed;
}

/*
 * Index among this MDS's DSes of the DS at position @pos of the sorted
 * registry of @count DSes, or -1 when another MDS owns it.  Position p
 * belongs to MDS (p % cluster_size); with fewer DSes than MDS heads, MDS
 * m shares DS (m - 1) % count.
 */
static int32_t owned_index(const struct ds_prealloc_ctx *ctx, uint32_t pos,
                           uint32_t count)
{
    uint32_t csz = ctx->cluster_size;
    uint32_t mine = (ctx->self_mds_id >= 1U)
                        ? ((ctx->self_mds_id - 1U) % csz) : 0U;

    if (count >= csz) {
        return ((pos % csz) == mine) ? (int32_t)(pos / csz) : -1;
    }
    return (pos == (mine % count)) ? 0 : -1;
}

/*
 * Fold a fresh registry snapshot (normalized, sorted by ds_id) into the
 * per-DS table, recompute which DSes this MDS owns, and publish the
 * usable flags.  Bumps the epoch and returns true when anything changed.
 * ds_lock held.
 */
static bool apply_snapshot(struct ds_prealloc_ctx *ctx,
                           const struct mds_ds_info *fresh, uint32_t count,
                           struct ds_events *events)
{
    /* The epoch is only bumped under ds_lock, so this is the value the
     * bump at the end publishes if anything changes. */
    uint64_t next_epoch =
        atomic_load_explicit(&ctx->epoch, memory_order_acquire) + 1U;
    uint32_t owned = 0;
    uint32_t fi = 0;
    bool changed = false;

    /* Entries first: creating one moves the others. */
    for (uint32_t i = 0; i < count; i++) {
        if (track_get(ctx, fresh[i].ds_id) == NULL) {
            ds_events_add(events, fresh[i].ds_id, DS_EVENT_UNTRACKED);
        }
    }
    for (uint32_t t = 0; t < ctx->track_count; t++) {
        struct ds_track *trk = &ctx->tracks[t];
        const struct mds_ds_info *info = NULL;
        int32_t q = -1;

        while (fi < count && fresh[fi].ds_id < trk->ds_id) {
            fi++;
        }
        if (fi < count && fresh[fi].ds_id == trk->ds_id) {
            info = &fresh[fi];    /* fi: its position in the registry */
            q = owned_index(ctx, fi, count);
        }
        if (q >= 0) {
            owned++;
        }
        if (trk->elig_idx != q) {
            trk->elig_idx = q;
            changed = true;
        }
        if (track_update(ctx, trk, info, next_epoch, events)) {
            changed = true;
        }
    }
    if (ctx->elig_count != owned) {
        ctx->elig_count = owned;
        changed = true;
    }
    if (changed) {
        epoch_bump(ctx);
    }
    return changed;
}

/* Wake every refill worker.  No lock may be held by the caller. */
static void kick_workers(struct ds_prealloc_ctx *ctx)
{
    atomic_fetch_add_explicit(&ctx->kick, 1, memory_order_acq_rel);
    for (uint32_t i = 0; i < ctx->ring_count; i++) {
        pthread_mutex_lock(&ctx->rings[i].lock);
        pthread_cond_broadcast(&ctx->rings[i].not_full);
        pthread_mutex_unlock(&ctx->rings[i].lock);
    }
}

/*
 * Re-read the DS registry when the snapshot is older than a tick (or
 * @force) and fold it into the per-DS table; changes wake the workers.
 * On RonDB each read is a full scan of mds_ds_registry, hence the tick.
 * A failed read keeps the old snapshot and is retried by the next caller.
 * No lock held on entry.
 */
static enum mds_status ds_state_refresh(struct ds_prealloc_ctx *ctx,
                                        bool force)
{
    struct mds_ds_info *fresh = NULL;
    struct mds_ds_info *old;
    struct ds_events events;
    struct timespec now;
    uint32_t count = 0;
    bool have_now;
    bool changed;
    enum mds_status st;

    pthread_mutex_lock(&ctx->refresh_lock);
    have_now = mono_now(&now);
    if (!force && have_now && ctx->snap_read &&
        ts_since_ns(&ctx->snap_stamp, &now) <
            (uint64_t)DS_PREALLOC_TICK_NS) {
        pthread_mutex_unlock(&ctx->refresh_lock);
        return MDS_OK;
    }
    st = mds_cat_ds_list((struct mds_catalogue *)ctx->cat, &fresh, &count);
    if (st != MDS_OK) {
        pthread_mutex_unlock(&ctx->refresh_lock);
        free(fresh);
        return st;
    }
    count = snapshot_normalize(fresh, count);
    memset(&events, 0, sizeof(events));

    pthread_mutex_lock(&ctx->ds_lock);
    changed = apply_snapshot(ctx, fresh, count, &events);
    old = ctx->snap;
    ctx->snap = fresh;
    ctx->snap_count = count;
    pthread_mutex_unlock(&ctx->ds_lock);

    ctx->snap_stamp = now;
    ctx->snap_read = true;
    pthread_mutex_unlock(&ctx->refresh_lock);

    free(old);
    ds_events_log(&events);
    if (changed) {
        kick_workers(ctx);
    }
    return MDS_OK;
}

/*
 * Return a copy of the registry snapshot (refreshed when older than a
 * tick) for the synchronous paths: sync_pop(), peek() and
 * ds_prealloc_select_any_online() modify their copy through
 * ds_cache_overlay_weights().  The caller frees *out.  A failed registry
 * read is returned to the caller.
 */
static enum mds_status ds_list_snapshot(struct ds_prealloc_ctx *ctx,
                                        struct mds_ds_info **out,
                                        uint32_t *out_count)
{
    struct mds_ds_info *copy = NULL;
    enum mds_status st;

    *out = NULL;
    *out_count = 0;

    st = ds_state_refresh(ctx, false);
    if (st != MDS_OK) {
        return st;
    }
    pthread_mutex_lock(&ctx->ds_lock);
    if (ctx->snap != NULL && ctx->snap_count > 0) {
        size_t bytes = (size_t)ctx->snap_count * sizeof(*copy);

        copy = malloc(bytes);
        if (copy == NULL) {
            pthread_mutex_unlock(&ctx->ds_lock);
            return MDS_ERR_NOMEM;
        }
        memcpy(copy, ctx->snap, bytes);
        *out_count = ctx->snap_count;
    }
    pthread_mutex_unlock(&ctx->ds_lock);

    *out = copy;
    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Rings
 * ----------------------------------------------------------------------- */

/* Log slots that could only be forgotten in memory. */
static void log_dropped(uint32_t dropped)
{
    if (dropped > 0U) {
        MDS_LOG_WARN(LOG_COMP_MDS,
            "ds_prealloc: %u slots could not be held back and were dropped "
            "from memory; their pool rows are kept for the next start",
            (unsigned)dropped);
    }
}

/* What became of a slot offered to a ring. */
enum push_result {
    PUSH_DONE,      /* it is in the ring */
    PUSH_FULL,      /* the ring has no room: nothing changed */
    PUSH_PARKED,    /* its DS is not usable under its generation: parked */
    PUSH_LOST       /* ... and it could not be parked: forgotten in memory,
                     * its pool row is kept for the next start */
};

/*
 * Offer a ready slot to @ring.  It goes in only while its DS is usable
 * and the slot is of the DS's current generation; otherwise it is parked.
 * The check and the push are made under ring->lock and ds_lock, so they
 * are atomic with respect to DS state changes (which take ds_lock): a
 * slot that went in before its DS changed is parked by the ring's next
 * sync or purge.  No lock held.
 */
static enum push_result ring_push_checked(struct prealloc_ring *ring,
                                          const struct prealloc_slot *slot)
{
    struct ds_prealloc_ctx *ctx = ring->ctx;
    enum push_result res = PUSH_FULL;

    pthread_mutex_lock(&ring->lock);
    pthread_mutex_lock(&ctx->ds_lock);
    if (!slot_ds_usable(ctx, slot)) {
        res = park_slot_locked(ctx, slot) ? PUSH_PARKED : PUSH_LOST;
    } else if (ring->count < ring->cap) {
        ring->slots[ring->tail] = *slot;
        ring->tail = (ring->tail + 1U) % ring->cap;
        ring->count++;
        mfetch_add(&g_branch_metrics.prealloc_pool_occupancy, 1);
        res = PUSH_DONE;
    }
    pthread_mutex_unlock(&ctx->ds_lock);
    pthread_mutex_unlock(&ring->lock);
    return res;
}

/*
 * Park every slot of @ring whose DS is not usable, keeping the order of
 * the rest.  *dropped counts slots that could not be parked.  ring->lock
 * held; takes ds_lock.  Returns the number of slots taken off the ring.
 */
static uint32_t ring_purge_locked(struct prealloc_ring *ring,
                                  uint32_t *dropped)
{
    struct ds_prealloc_ctx *ctx = ring->ctx;
    uint32_t kept = 0;
    uint32_t removed = 0;

    if (ring->count == 0U) {
        return 0;
    }
    pthread_mutex_lock(&ctx->ds_lock);
    for (uint32_t i = 0; i < ring->count; i++) {
        struct prealloc_slot slot = ring->slots[(ring->head + i) % ring->cap];

        if (slot_ds_usable(ctx, &slot)) {
            /* kept <= i: this never overwrites a slot not yet read. */
            ring->slots[(ring->head + kept) % ring->cap] = slot;
            kept++;
            continue;
        }
        removed++;
        if (!park_slot_locked(ctx, &slot)) {
            (*dropped)++;
        }
    }
    pthread_mutex_unlock(&ctx->ds_lock);

    ring->count = kept;
    ring->tail = (ring->head + kept) % ring->cap;
    if (removed > 0U) {
        mfetch_sub(&g_branch_metrics.prealloc_pool_occupancy, removed);
        pthread_cond_signal(&ring->not_full);
    }
    return removed;
}

/*
 * Take the oldest slot whose DS is usable (consumer side) and wake the
 * refill worker.  The first slot found on a DS that is not usable makes
 * the whole ring park such slots once.  Returns false when the ring has
 * no usable slot; *slot is then left untouched.
 */
static bool ring_pop(struct prealloc_ring *ring, struct prealloc_slot *slot)
{
    struct ds_prealloc_ctx *ctx = ring->ctx;
    uint32_t dropped = 0;
    bool purged = false;
    bool got = false;

    pthread_mutex_lock(&ring->lock);
    while (ring->count > 0U) {
        const struct prealloc_slot *head = &ring->slots[ring->head];

        if (!slot_ds_usable(ctx, head)) {
            if (purged) {
                break;    /* DS state changed again meanwhile */
            }
            (void)ring_purge_locked(ring, &dropped);
            purged = true;
            continue;
        }
        *slot = *head;
        ring->head = (ring->head + 1U) % ring->cap;
        ring->count--;
        mfetch_sub(&g_branch_metrics.prealloc_pool_occupancy, 1);
        pthread_cond_signal(&ring->not_full);
        got = true;
        break;
    }
    pthread_mutex_unlock(&ring->lock);
    log_dropped(dropped);
    return got;
}

/*
 * Wait on the ring's condition variable until @deadline, the pool stops,
 * or a kick newer than @kick_seen arrives; with @until_space, also stop
 * waiting once the ring has room.  ring->lock held.
 */
static void ring_wait_locked(struct prealloc_ring *ring,
                             const struct timespec *deadline,
                             uint64_t kick_seen, bool until_space)
{
    struct ds_prealloc_ctx *ctx = ring->ctx;

    while (!pool_stopping(ctx) &&
           atomic_load_explicit(&ctx->kick, memory_order_acquire) ==
               kick_seen &&
           !(until_space && ring->count < ring->cap)) {
        if (pthread_cond_timedwait(&ring->not_full, &ring->lock,
                                   deadline) != 0) {
            return;    /* ETIMEDOUT (or an error): stop waiting */
        }
    }
}

/*
 * Rebuild ring->ds_buf: the usable DSes this ring serves.  Returns false,
 * leaving the ring without DSes, when memory runs out.  Refill worker
 * only.
 */
static bool ring_build_ds_buf(struct prealloc_ring *ring)
{
    struct ds_prealloc_ctx *ctx = ring->ctx;
    bool ok = true;

    pthread_mutex_lock(&ctx->ds_lock);
    ring->ds_buf_count = 0;
    if (ring->ds_buf_cap < ctx->snap_count) {
        struct mds_ds_info *grown =
            realloc(ring->ds_buf, (size_t)ctx->snap_count * sizeof(*grown));

        if (grown == NULL) {
            ok = false;
        } else {
            ring->ds_buf = grown;
            ring->ds_buf_cap = ctx->snap_count;
        }
    }
    for (uint32_t i = 0; ok && i < ctx->snap_count; i++) {
        const struct ds_track *trk = track_find(ctx, ctx->snap[i].ds_id);

        if (trk != NULL && track_usable(trk) && !trk->returning &&
            ring_serves(ctx, ring->index, trk->elig_idx)) {
            ring->ds_buf[ring->ds_buf_count++] = ctx->snap[i];
        }
    }
    pthread_mutex_unlock(&ctx->ds_lock);
    return ok;
}

/*
 * Catch the ring up with the DS state epoch: rebuild the list of usable
 * DSes it produces on and park its slots whose DS is no longer usable.
 * Refill worker only.
 */
static void ring_sync(struct prealloc_ring *ring)
{
    struct ds_prealloc_ctx *ctx = ring->ctx;
    uint64_t epoch = atomic_load_explicit(&ctx->epoch, memory_order_acquire);
    uint32_t dropped = 0;

    if (epoch == atomic_load_explicit(&ring->seen_epoch,
                                      memory_order_relaxed)) {
        return;
    }
    if (!ring_build_ds_buf(ring)) {
        return;    /* out of memory: try again next round */
    }
    pthread_mutex_lock(&ring->lock);
    (void)ring_purge_locked(ring, &dropped);
    pthread_mutex_unlock(&ring->lock);
    log_dropped(dropped);
    /* Release: the purge above happens-before a verifier that reads it. */
    atomic_store_explicit(&ring->seen_epoch, epoch, memory_order_release);
}

/*
 * Park, on behalf of workers busy inside a DS -- possibly blocked on a
 * dead one behind a hard mount -- the slots in their rings whose DS is no
 * longer usable, so that a DS that comes back can be checked without
 * waiting for them (rings_ready_for()).  No lock held.
 */
static void rings_help_busy(struct ds_prealloc_ctx *ctx)
{
    uint64_t epoch = atomic_load_explicit(&ctx->epoch, memory_order_acquire);

    for (uint32_t i = 0; i < ctx->ring_count; i++) {
        struct prealloc_ring *ring = &ctx->rings[i];
        uint64_t seen = atomic_load_explicit(&ring->seen_epoch,
                                             memory_order_acquire);
        uint32_t dropped = 0;

        if (seen == UINT64_MAX || seen >= epoch ||
            atomic_load_explicit(&ring->busy_ds,
                                 memory_order_acquire) == 0U) {
            continue;
        }
        pthread_mutex_lock(&ring->lock);
        (void)ring_purge_locked(ring, &dropped);
        pthread_mutex_unlock(&ring->lock);
        log_dropped(dropped);
    }
}

/*
 * Put a slot into a ring with room: @span's rings first (starting at an
 * offset given by @spread, so a batch is spread over them), then any
 * ring.  Returns PUSH_FULL when every ring is full; see
 * ring_push_checked() for the other results.  No lock held.
 */
static enum push_result place_slot(struct ds_prealloc_ctx *ctx,
                                   const struct ring_span *span,
                                   uint32_t spread,
                                   const struct prealloc_slot *slot)
{
    enum push_result res;

    for (uint32_t k = 0; k < span->count; k++) {
        uint32_t r = span->first + ((spread + k) % span->count) * span->step;

        if (r < ctx->ring_count) {
            res = ring_push_checked(&ctx->rings[r], slot);
            if (res != PUSH_FULL) {
                return res;
            }
        }
    }
    for (uint32_t k = 0; k < ctx->ring_count; k++) {
        res = ring_push_checked(&ctx->rings[(spread + k) % ctx->ring_count],
                                slot);
        if (res != PUSH_FULL) {
            return res;
        }
    }
    return PUSH_FULL;
}

/* -----------------------------------------------------------------------
 * Reclamation
 * ----------------------------------------------------------------------- */

/* Queue @slot for reclamation.  No lock held. */
static void reclaim_queue(struct ds_prealloc_ctx *ctx,
                          const struct prealloc_slot *slot)
{
    bool queued;

    pthread_mutex_lock(&ctx->ds_lock);
    queued = slot_vec_push(&ctx->reclaim, slot);
    pthread_mutex_unlock(&ctx->ds_lock);
    if (!queued) {
        MDS_LOG_WARN(LOG_COMP_MDS,
            "ds_prealloc: out of memory queueing slot %llu (DS %u) for "
            "reclaim; its pool row is kept for the next start",
            (unsigned long long)slot->fileid, (unsigned)slot->entry.ds_id);
    }
}

/*
 * Put verified slots back into the rings: the rings that serve their DS
 * first, then any ring with room (a slot stays usable on any online DS,
 * e.g. after the ownership split changed).  Slots that find no room are
 * queued for reclaim; slots whose DS changed again meanwhile are parked.
 * No lock held.
 */
static void slots_return(struct ds_prealloc_ctx *ctx,
                         const struct slot_vec *vec,
                         const struct ring_span *span)
{
    uint32_t overflow = 0;
    uint32_t lost = 0;

    for (uint32_t i = 0; i < vec->count; i++) {
        enum push_result res = place_slot(ctx, span, i, &vec->items[i]);

        if (res == PUSH_FULL) {
            overflow++;
            reclaim_queue(ctx, &vec->items[i]);
        } else if (res == PUSH_LOST) {
            lost++;
        }
    }
    if (overflow > 0U) {
        MDS_LOG_INFO(LOG_COMP_MDS,
            "ds_prealloc: pool full: %u returned slots queued for reclaim",
            (unsigned)overflow);
    }
    log_dropped(lost);
}

/*
 * Destroy one slot that was never handed out.  With a pool row, the GC
 * record is written and the row deleted in one transaction, and only if
 * the row still exists.  Returns false when it must be retried later.
 */
static bool slot_reclaim(struct ds_prealloc_ctx *ctx,
                         const struct prealloc_slot *slot)
{
    struct mds_catalogue *cat = (struct mds_catalogue *)ctx->cat;
    const uint32_t hint = MDS_GC_SWEEP_GEOM(1, 1);
    enum mds_status st;

    if (slot->has_row) {
        st = mds_cat_prealloc_pool_reclaim(cat, slot->fileid,
                                           slot->entry.ds_id,
                                           slot->entry.nfs_fh,
                                           slot->entry.nfs_fh_len, hint);
        if (st == MDS_OK) {
            mfetch_add(&g_branch_metrics.prealloc_discarded_entries, 1);
            return true;
        }
        /* NOTFOUND: the row is gone, so the DS file is not ours to
         * delete.  NOSUPPORT: keep the row; the next start recovers it. */
        return st == MDS_ERR_NOTFOUND || st == MDS_ERR_NOSUPPORT;
    }
    /* In-memory slot (backend without a pool table): nobody else knows
     * this fileid, so queueing the GC record directly is safe. */
    st = mds_cat_gc_enqueue_hint(cat, NULL, slot->fileid, slot->entry.ds_id,
                                 slot->entry.nfs_fh, slot->entry.nfs_fh_len,
                                 hint);
    if (st == MDS_OK) {
        mfetch_add(&g_branch_metrics.prealloc_discarded_entries, 1);
        return true;
    }
    return st == MDS_ERR_NOSUPPORT;   /* nowhere to queue: the file stays */
}

/*
 * Forget a slot whose file cannot safely be reclaimed: delete only its
 * pool row -- the slot was never handed out, so no inode uses its fileid
 * -- and leave its DS file, if any, alone.  Returns false when it must be
 * retried later.
 */
static bool slot_drop_row(struct ds_prealloc_ctx *ctx,
                          const struct prealloc_slot *slot)
{
    enum mds_status st;

    if (!slot->has_row) {
        return true;
    }
    st = mds_cat_prealloc_pool_delete((struct mds_catalogue *)ctx->cat,
                                      slot->fileid);
    return st == MDS_OK || st == MDS_ERR_NOTFOUND ||
           st == MDS_ERR_NOSUPPORT;
}

/* How a queued slot is disposed of. */
enum reclaim_kind {
    RECLAIM_WAIT,   /* its DS is not usable yet: keep it queued */
    RECLAIM_GC,     /* its file is on its DS's current storage: GC it */
    RECLAIM_ROW     /* its file is not known to be there: drop the row */
};

/*
 * Only a slot whose file is known to be on its DS's current storage (a
 * slot of the DS's current generation, DS usable) is reclaimed through
 * the GC, which unlinks by name on whatever storage the DS id points to
 * when it runs.  Any other slot only loses its pool row.  ds_lock held.
 */
static enum reclaim_kind reclaim_kind_locked(struct ds_prealloc_ctx *ctx,
                                             const struct prealloc_slot *slot)
{
    const struct ds_track *trk = track_find(ctx, slot->entry.ds_id);

    if (slot->gen == DS_PREALLOC_GEN_UNKNOWN || trk == NULL ||
        slot->gen != trk->gen) {
        return RECLAIM_ROW;
    }
    return track_usable(trk) ? RECLAIM_GC : RECLAIM_WAIT;
}

/*
 * Move up to DS_PREALLOC_RECLAIM_BATCH queued slots that can be disposed
 * of now into @batch, each with how (@kind); the rest stay queued.
 * Returns how many were taken.  ds_lock held.
 */
static uint32_t reclaim_take_locked(struct ds_prealloc_ctx *ctx,
                                    struct prealloc_slot *batch,
                                    enum reclaim_kind *kind)
{
    uint32_t taken = 0;
    uint32_t kept = 0;

    for (uint32_t i = 0; i < ctx->reclaim.count; i++) {
        struct prealloc_slot slot = ctx->reclaim.items[i];
        enum reclaim_kind how = reclaim_kind_locked(ctx, &slot);

        if (taken < DS_PREALLOC_RECLAIM_BATCH && how != RECLAIM_WAIT) {
            kind[taken] = how;
            batch[taken++] = slot;
        } else {
            ctx->reclaim.items[kept++] = slot;
        }
    }
    ctx->reclaim.count = kept;
    return taken;
}

/* Queue again the @count slots of @batch that hit a catalogue error; they
 * are retried after a tick.  No lock held. */
static void reclaim_requeue(struct ds_prealloc_ctx *ctx,
                            const struct prealloc_slot *batch,
                            uint32_t count)
{
    struct timespec now;
    bool have_now = mono_now(&now);
    uint32_t lost = 0;

    pthread_mutex_lock(&ctx->ds_lock);
    for (uint32_t i = 0; i < count; i++) {
        if (!slot_vec_push(&ctx->reclaim, &batch[i])) {
            lost++;
        }
    }
    ctx->reclaim_retry_at = have_now ? ts_add_ns(now, DS_PREALLOC_TICK_NS)
                                     : now;
    pthread_mutex_unlock(&ctx->ds_lock);
    MDS_LOG_WARN(LOG_COMP_MDS,
        "ds_prealloc: %u slots could not be reclaimed (catalogue error); "
        "retrying in 1 s", (unsigned)count);
    log_dropped(lost);
}

/*
 * Dispose of up to DS_PREALLOC_RECLAIM_BATCH queued slots: reclaim through
 * the GC those whose file is on their DS's current storage (DS usable, so
 * GC records never target a dead DS), drop the pool row of those whose
 * file is not known to be there, and keep the rest queued.  Slots that
 * hit a catalogue error are queued again and retried after a tick.  No
 * lock held.
 */
static void reclaim_some(struct ds_prealloc_ctx *ctx)
{
    struct prealloc_slot batch[DS_PREALLOC_RECLAIM_BATCH];
    enum reclaim_kind kind[DS_PREALLOC_RECLAIM_BATCH];
    struct timespec now;
    bool have_now = mono_now(&now);
    uint32_t taken = 0;
    uint32_t retry = 0;
    uint32_t rows_dropped = 0;

    pthread_mutex_lock(&ctx->ds_lock);
    if (ctx->reclaim.count > 0U &&
        !(have_now && ts_before(&now, &ctx->reclaim_retry_at))) {
        taken = reclaim_take_locked(ctx, batch, kind);
    }
    pthread_mutex_unlock(&ctx->ds_lock);

    for (uint32_t i = 0; i < taken; i++) {
        bool done = (kind[i] == RECLAIM_GC) ? slot_reclaim(ctx, &batch[i])
                                            : slot_drop_row(ctx, &batch[i]);

        if (!done) {
            batch[retry++] = batch[i];    /* retry <= i */
        } else if (kind[i] == RECLAIM_ROW) {
            rows_dropped++;
        }
    }
    if (rows_dropped > 0U) {
        MDS_LOG_WARN(LOG_COMP_MDS,
            "ds_prealloc: %u unused slots dropped: their pool rows are "
            "deleted and their DS files, if any, left alone, as they are "
            "not known to be on their DS's current storage",
            (unsigned)rows_dropped);
    }
    if (retry > 0U) {
        reclaim_requeue(ctx, batch, retry);
    }
}

/* -----------------------------------------------------------------------
 * DS verification
 * ----------------------------------------------------------------------- */

/* Outcome of checking one parked slot against its DS. */
enum verify_result {
    VERIFY_PASS,      /* the DS holds the file under the recorded FH */
    VERIFY_FAIL,      /* it does not, or it cannot be checked */
    VERIFY_RETRY      /* transient error: check again later */
};

/*
 * Check that the DS still holds @slot's file under the recorded FH: one
 * name_to_handle_at() lookup through the DS mount, never a create.
 * *what receives a short reason for the log.  No lock held: the lookup
 * can block on a hard NFS mount.
 */
static enum verify_result verify_slot(const struct ds_prealloc_ctx *ctx,
                                      const struct prealloc_slot *slot,
                                      const char **what)
{
    uint8_t fh[MDS_NFS_FH_MAX];
    uint32_t fh_len = (uint32_t)sizeof(fh);
    enum mds_status st;

    if (ctx->proxy == NULL) {
        struct mds_ds_map_entry expect;

        if (!ctx->synthetic_fh) {
            *what = "no DS attached";
            return VERIFY_PASS;
        }
        memset(&expect, 0, sizeof(expect));
        expect.ds_id = slot->entry.ds_id;
        synth_fh(&expect, slot->fileid);
        fh_len = expect.nfs_fh_len;
        memcpy(fh, expect.nfs_fh, fh_len);
        st = MDS_OK;
    } else if (slot->entry.nfs_fh_len == 0U) {
        *what = "no file handle recorded";
        return VERIFY_FAIL;
    } else {
        st = mds_proxy_ds_file_fh_lookup(ctx->proxy, slot->entry.ds_id,
                                         slot->fileid, 0, 0, fh, &fh_len);
    }

    switch (st) {
    case MDS_OK:
        if (fh_len == slot->entry.nfs_fh_len && fh_len <= sizeof(fh) &&
            memcmp(fh, slot->entry.nfs_fh, fh_len) == 0) {
            *what = "file handle unchanged";
            return VERIFY_PASS;
        }
        *what = "file handle changed";
        return VERIFY_FAIL;
    case MDS_ERR_NOTFOUND:
        *what = "file or DS mount missing";
        return VERIFY_FAIL;
    case MDS_ERR_NOSUPPORT:
        *what = "file handle cannot be checked";
        return VERIFY_FAIL;
    case MDS_ERR_IO:
        *what = "I/O error";
        return VERIFY_RETRY;
    default:
        *what = "lookup failed";
        return VERIFY_FAIL;
    }
}

/* What ds_service_one() found to do for one DS. */
enum ds_work_kind {
    DS_WORK_NONE,
    DS_WORK_RETURN,     /* usable again: put its parked slots back */
    DS_WORK_ACCEPT,     /* nothing parked: usable without a check */
    DS_WORK_VERIFY      /* check one of its parked slots on the DS */
};

struct ds_work {
    enum ds_work_kind    kind;
    uint32_t             ds_id;
    uint32_t             gen;      /* VERIFY: trk->gen when it started */
    uint32_t             moved;    /* slots taken off the parked list */
    uint32_t             stale;    /* older-generation slots dropped */
    struct ring_span     span;     /* rings that serve the DS */
    struct slot_vec      take;     /* slots to put back into the rings */
    struct prealloc_slot sample;   /* VERIFY: the slot to check */
};

/* Outcome of a verification once applied to the DS's state. */
enum verdict_outcome {
    VERDICT_STALE,      /* the DS changed state meanwhile: decide again */
    VERDICT_DEFERRED,   /* transient error or no memory: retry later */
    VERDICT_PASSED,
    VERDICT_FAILED
};

/*
 * Decide what @trk needs and claim it in @work: a usable DS with parked
 * slots gets back those of its current generation (older ones are
 * dropped); an online DS that is not verified is handled once the rings
 * are ready (rings_ready_for(): its slots are parked) -- accepted at once
 * with nothing parked, otherwise one parked slot is checked.  Returns
 * true when it claimed work.  ds_lock held.
 */
static bool ds_work_claim(struct ds_prealloc_ctx *ctx, struct ds_track *trk,
                          const struct timespec *now, bool have_now,
                          struct ds_work *work)
{
    if (trk->verifying) {
        return false;
    }
    if (track_usable(trk)) {
        if (trk->parked == 0U ||
            !slot_vec_reserve(&work->take, trk->parked) ||
            !slot_vec_reserve(&ctx->reclaim, trk->parked)) {
            return false;
        }
        work->kind = DS_WORK_RETURN;
        work->ds_id = trk->ds_id;
        work->span = ring_span_for(ctx, trk->elig_idx);
        work->moved = parked_take(ctx, trk, &work->take, trk->gen, true,
                                  &work->stale);
        return true;
    }
    if (!trk->online || trk->verified ||
        (have_now && ts_before(now, &trk->retry_at)) ||
        !rings_ready_for(ctx, trk->invalid_epoch, trk->ds_id)) {
        return false;
    }
    work->ds_id = trk->ds_id;
    if (trk->parked == 0U) {
        /* Nothing parked to check.  A slot of it still in the ring of a
         * busy worker is of an older generation and never handed out. */
        trk->verified = true;
        (void)track_publish(ctx, trk);
        epoch_bump(ctx);
        work->kind = DS_WORK_ACCEPT;
        return true;
    }
    if (!parked_first(ctx, trk->ds_id, &work->sample)) {
        return false;
    }
    work->gen = trk->gen;
    trk->verifying = true;
    work->kind = DS_WORK_VERIFY;
    return true;
}

/*
 * Apply @result to @work's DS: pass moves its parked slots into
 * @work->take as slots of its current generation; fail queues them to be
 * dropped (pool rows deleted, files left alone: they are not on the DS's
 * current storage, which may hold an unrelated file under the same
 * name).  Either way the DS is then usable for fresh slots.  ds_lock
 * held.
 */
static enum verdict_outcome ds_verdict_apply_locked(
    struct ds_prealloc_ctx *ctx, struct ds_work *work,
    enum verify_result result, const struct timespec *now, bool have_now)
{
    struct ds_track *trk = track_find(ctx, work->ds_id);

    if (trk == NULL) {
        return VERDICT_STALE;    /* entries are never removed */
    }
    trk->verifying = false;
    if (trk->gen != work->gen || !trk->online) {
        return VERDICT_STALE;
    }
    if (result == VERIFY_PASS && slot_vec_reserve(&work->take, trk->parked)) {
        work->span = ring_span_for(ctx, trk->elig_idx);
        work->moved = parked_take(ctx, trk, &work->take, trk->gen, false,
                                  &work->stale);
    } else if (result == VERIFY_FAIL &&
               slot_vec_reserve(&ctx->reclaim, trk->parked)) {
        work->moved = parked_take(ctx, trk, &ctx->reclaim,
                                  DS_PREALLOC_GEN_UNKNOWN, false,
                                  &work->stale);
    } else {
        trk->retry_at = have_now ? ts_add_ns(*now, DS_PREALLOC_TICK_NS) : *now;
        return VERDICT_DEFERRED;
    }
    trk->verified = true;
    /* Fresh slots on this DS would take the room its verified slots are
     * about to go back into; ring_build_ds_buf() skips it until then. */
    trk->returning = (result == VERIFY_PASS);
    (void)track_publish(ctx, trk);
    epoch_bump(ctx);
    return (result == VERIFY_PASS) ? VERDICT_PASSED : VERDICT_FAILED;
}

/* The verified slots of @ds_id are back in the rings: let it produce. */
static void ds_returned(struct ds_prealloc_ctx *ctx, uint32_t ds_id)
{
    struct ds_track *trk;

    pthread_mutex_lock(&ctx->ds_lock);
    trk = track_find(ctx, ds_id);
    if (trk != NULL) {
        trk->returning = false;
    }
    epoch_bump(ctx);
    pthread_mutex_unlock(&ctx->ds_lock);
}

/* Check @work's sample slot on its DS and act on the verdict.  No lock
 * held: the lookup can block on a hard NFS mount. */
static void ds_work_verify(struct ds_prealloc_ctx *ctx, struct ds_work *work)
{
    const char *what = "";
    enum verify_result result = verify_slot(ctx, &work->sample, &what);
    enum verdict_outcome outcome;
    struct timespec now;
    bool have_now = mono_now(&now);

    pthread_mutex_lock(&ctx->ds_lock);
    outcome = ds_verdict_apply_locked(ctx, work, result, &now, have_now);
    pthread_mutex_unlock(&ctx->ds_lock);

    if (outcome == VERDICT_PASSED) {
        MDS_LOG_INFO(LOG_COMP_MDS,
            "ds_prealloc: DS %u verified (%s): %u held-back slots returned "
            "to the pool", (unsigned)work->ds_id, what,
            (unsigned)work->moved);
        slots_return(ctx, &work->take, &work->span);
        ds_returned(ctx, work->ds_id);
        kick_workers(ctx);
    } else if (outcome == VERDICT_FAILED) {
        MDS_LOG_WARN(LOG_COMP_MDS,
            "ds_prealloc: DS %u failed verification (%s): %u held-back "
            "slots will be dropped (pool rows deleted, DS files left "
            "alone)", (unsigned)work->ds_id, what, (unsigned)work->moved);
        kick_workers(ctx);
    } else if (outcome == VERDICT_DEFERRED) {
        MDS_LOG_INFO(LOG_COMP_MDS,
            "ds_prealloc: DS %u verification deferred (%s)",
            (unsigned)work->ds_id,
            (result == VERIFY_RETRY) ? what : "out of memory");
    }
}

/*
 * One step of DS bookkeeping for @ring's refill worker; see
 * ds_work_claim().  While it checks a DS it marks the ring busy inside
 * that DS, so the checks of other DSes need not wait for it.  Returns true
 * when it did something.  No lock held on entry or exit.
 */
static bool ds_service_one(struct ds_prealloc_ctx *ctx,
                           struct prealloc_ring *ring)
{
    struct ds_work work;
    struct timespec now;
    bool have_now = mono_now(&now);

    memset(&work, 0, sizeof(work));
    work.kind = DS_WORK_NONE;
    work.span.step = 1U;
    pthread_mutex_lock(&ctx->ds_lock);
    for (uint32_t t = 0; t < ctx->track_count; t++) {
        if (ds_work_claim(ctx, &ctx->tracks[t], &now, have_now, &work)) {
            break;
        }
    }
    if (work.kind == DS_WORK_VERIFY) {
        atomic_store_explicit(&ring->busy_ds, work.ds_id + 1U,
                              memory_order_release);
    }
    pthread_mutex_unlock(&ctx->ds_lock);

    switch (work.kind) {
    case DS_WORK_RETURN:
        slots_return(ctx, &work.take, &work.span);
        if (work.moved > 0U) {
            MDS_LOG_INFO(LOG_COMP_MDS,
                "ds_prealloc: DS %u: %u held-back slots returned to the "
                "pool", (unsigned)work.ds_id, (unsigned)work.moved);
        }
        if (work.stale > 0U) {
            MDS_LOG_WARN(LOG_COMP_MDS,
                "ds_prealloc: DS %u: %u held-back slots of an older "
                "generation will be dropped (pool rows deleted, DS files "
                "left alone)", (unsigned)work.ds_id, (unsigned)work.stale);
        }
        break;
    case DS_WORK_ACCEPT:
        log_ds_event(work.ds_id, DS_EVENT_USABLE);
        kick_workers(ctx);
        break;
    case DS_WORK_VERIFY:
        ds_work_verify(ctx, &work);
        atomic_store_explicit(&ring->busy_ds, 0U, memory_order_release);
        break;
    default:
        break;
    }
    slot_vec_free(&work.take);
    return work.kind != DS_WORK_NONE;
}

/* -----------------------------------------------------------------------
 * Refill
 * ----------------------------------------------------------------------- */

/*
 * Dispose of a slot whose pool-row insert failed, so the row may or may
 * not exist.  Its fileid was never handed out and nobody else knows it,
 * so its DS file is ours alone: reclaim it atomically if the row exists,
 * otherwise queue the GC record directly -- unless its DS changed while
 * the slot was made, when the file is not known to be on the DS's
 * current storage and only the row (if the insert landed) is deleted.
 */
static void discard_unpublished(struct ds_prealloc_ctx *ctx,
                                const struct prealloc_slot *slot,
                                enum mds_status insert_st)
{
    struct mds_catalogue *cat = (struct mds_catalogue *)ctx->cat;
    const uint32_t hint = MDS_GC_SWEEP_GEOM(1, 1);
    enum reclaim_kind kind;
    enum mds_status st;

    pthread_mutex_lock(&ctx->ds_lock);
    kind = reclaim_kind_locked(ctx, slot);
    pthread_mutex_unlock(&ctx->ds_lock);
    if (kind != RECLAIM_GC) {
        st = mds_cat_prealloc_pool_delete(cat, slot->fileid);
        MDS_LOG_WARN(LOG_COMP_MDS,
            "ds_prealloc: pool row insert for slot %llu on DS %u failed "
            "(status %d) while the DS changed; its DS file is left alone "
            "(row delete status %d)", (unsigned long long)slot->fileid,
            (unsigned)slot->entry.ds_id, (int)insert_st, (int)st);
        return;
    }
    st = mds_cat_prealloc_pool_reclaim(cat, slot->fileid, slot->entry.ds_id,
                                       slot->entry.nfs_fh,
                                       slot->entry.nfs_fh_len, hint);
    if (st == MDS_ERR_NOTFOUND) {
        st = mds_cat_gc_enqueue_hint(cat, NULL, slot->fileid,
                                     slot->entry.ds_id, slot->entry.nfs_fh,
                                     slot->entry.nfs_fh_len, hint);
    }
    if (st == MDS_OK) {
        mfetch_add(&g_branch_metrics.prealloc_discarded_entries, 1);
        return;
    }
    MDS_LOG_WARN(LOG_COMP_MDS,
        "ds_prealloc: pool row insert for slot %llu on DS %u failed "
        "(status %d) and the slot could not be reclaimed (status %d); its "
        "DS file may remain", (unsigned long long)slot->fileid,
        (unsigned)slot->entry.ds_id, (int)insert_st, (int)st);
}

/*
 * Start making a slot on @ds_id: return the DS's current generation and
 * mark @ring busy inside it, or DS_PREALLOC_GEN_UNKNOWN (nothing marked)
 * when the DS is no longer usable or is getting its slots back.  Taking
 * ds_lock orders this with DS state changes: a DS invalidated after this
 * point finds the ring busy inside it, and its check waits for the slot.
 * Refill worker only.
 */
static uint32_t ring_claim_ds(struct ds_prealloc_ctx *ctx,
                              struct prealloc_ring *ring, uint32_t ds_id)
{
    const struct ds_track *trk;
    uint32_t gen = DS_PREALLOC_GEN_UNKNOWN;

    pthread_mutex_lock(&ctx->ds_lock);
    trk = track_find(ctx, ds_id);
    if (trk != NULL && track_usable(trk) && !trk->returning) {
        gen = trk->gen;
        atomic_store_explicit(&ring->busy_ds, ds_id + 1U,
                              memory_order_release);
    }
    pthread_mutex_unlock(&ctx->ds_lock);
    return gen;
}

/*
 * Produce ONE ready slot on one of the usable DSes this ring serves:
 * reserve a fileid, pre-create the 0-byte DS file and capture its FH,
 * and persist the pool row.  Returns 0 on success, -1 when no slot was
 * produced, 1 when the chosen DS changed since the ring synced (sync
 * first).  The ring may be left marked busy: the caller clears it once
 * the slot is published.  Refill worker only.
 */
static int produce_slot(struct ds_prealloc_ctx *ctx,
                        struct prealloc_ring *ring,
                        struct prealloc_slot *slot)
{
    struct mds_catalogue *cat = (struct mds_catalogue *)ctx->cat;
    const struct ds_cache *cache = ctx->cache;
    struct mds_ds_map_entry entry;
    uint64_t fileid = 0;
    uint32_t gen;
    enum mds_status st;

    memset(&entry, 0, sizeof(entry));
    if (ring->ds_buf_count == 0U) {
        return -1;
    }
    if (cache != NULL) {
        ds_cache_overlay_weights(cache, ring->ds_buf, ring->ds_buf_count);
    }
    st = placement_select_ex(ctx->policy, ring->ds_buf, ring->ds_buf_count,
                             1, 1, ctx->stripe_unit, &entry);
    if (st != MDS_OK || entry.ds_id >= DS_PREALLOC_DS_ID_LIMIT) {
        return -1;
    }
    gen = ring_claim_ds(ctx, ring, entry.ds_id);
    if (gen == DS_PREALLOC_GEN_UNKNOWN) {
        return 1;
    }
    st = mds_cat_alloc_fileid(cat, NULL, &fileid);
    if (st != MDS_OK || fileid == 0) {
        return -1;
    }

    if (ctx->proxy != NULL) {
        uint32_t fh_len = (uint32_t)sizeof(entry.nfs_fh);
        st = mds_proxy_ensure_ds_file_fh(ctx->proxy, entry.ds_id, fileid,
                                         0, 0, entry.nfs_fh, &fh_len);
        if (st == MDS_OK && fh_len > 0 && fh_len <= sizeof(entry.nfs_fh)) {
            entry.nfs_fh_len = fh_len;
        } else if (ctx->synthetic_fh) {
            synth_fh(&entry, fileid);
        } else {
            /* DS create/FH-capture failed -- do not publish an
             * unusable slot; the fileid is simply abandoned. */
            return -1;
        }
    } else if (ctx->synthetic_fh) {
        synth_fh(&entry, fileid);
    }

    /*
     * v8: RFC 8435 S2.2 stored synthetic DS owner.  Generate a random
     * unguessable (suid, sgid), chown the just-created DS backing file to
     * it ONCE here in prestage (off the client RPC path), and carry the
     * pair with the slot so it lands on the inode at create and is
     * advertised by LAYOUTGET -- no per-LAYOUTGET chown, no async-chown
     * race.  Best-effort: on chown failure the pair stays 0 and this file
     * falls back to the legacy owner-aligned path.
     */
    entry.synth_suid = 0;
    entry.synth_sgid = 0;
    if (ctx->synth_owner && ctx->proxy != NULL) {
        uint32_t suid = 0, sgid = 0;
        mds_ds_synth_gen(&suid, &sgid);
        if (mds_proxy_set_ds_owner_explicit(ctx->proxy, entry.ds_id, fileid,
                0, 0, (uid_t)suid, (gid_t)sgid) == MDS_OK) {
            entry.synth_suid = suid;
            entry.synth_sgid = sgid;
        }
    }

    memset(slot, 0, sizeof(*slot));
    slot->fileid      = fileid;
    slot->stripe_unit = ctx->stripe_unit;
    slot->gen         = gen;
    slot->entry       = entry;

    /* Persist the pool row: it keeps the slot across a restart and is
     * what reclamation deletes.  v8 synth is NOT persisted here
     * (deferred) -- see rondb_shim note. */
    st = mds_cat_prealloc_pool_insert(cat, fileid, entry.ds_id,
                                      entry.nfs_fh, entry.nfs_fh_len,
                                      ctx->self_mds_id, ctx->stripe_unit);
    if (st == MDS_OK) {
        slot->has_row = true;
        return 0;
    }
    if (st == MDS_ERR_NOSUPPORT) {
        slot->has_row = false;    /* no pool table: in-memory slot */
        return 0;
    }
    discard_unpublished(ctx, slot, st);
    return -1;
}

/* The next failure backoff: 20 ms, then doubling up to 1 s. */
static int64_t next_backoff(int64_t backoff_ns)
{
    if (backoff_ns == 0) {
        return DS_PREALLOC_BACKOFF_MIN_NS;
    }
    return (backoff_ns >= DS_PREALLOC_BACKOFF_MAX_NS / 2)
               ? DS_PREALLOC_BACKOFF_MAX_NS : backoff_ns * 2;
}

/* Sleep @ns on the ring; a kick (DS change) or stop ends it early. */
static void ring_sleep(struct prealloc_ring *ring, int64_t ns,
                       uint64_t kick_seen)
{
    struct timespec deadline = deadline_after(ns);

    pthread_mutex_lock(&ring->lock);
    ring_wait_locked(ring, &deadline, kick_seen, false);
    pthread_mutex_unlock(&ring->lock);
}

/*
 * DS bookkeeping before a refill round.  This ring syncs first, and the
 * rings of workers busy inside a DS are purged on their behalf: a DS is
 * verified only once the rings have parked its slots.
 */
static void refill_housekeeping(struct prealloc_ring *ring)
{
    struct ds_prealloc_ctx *ctx = ring->ctx;

    (void)ds_state_refresh(ctx, false);
    ring_sync(ring);
    rings_help_busy(ctx);
    for (uint32_t i = 0;
         i < DS_PREALLOC_SERVICE_MAX && ds_service_one(ctx, ring); i++) {
        /* one DS returned, accepted or verified per step */
    }
    reclaim_some(ctx);
    ring_sync(ring);
}

/*
 * How many slots to make now, at most DS_PREALLOC_ROUND_MAX; 0 after a
 * wait.  A full ring waits for a pop to make room or for the health
 * tick; a ring with no usable DS waits one tick, without polling.
 */
static uint32_t ring_room_or_wait(struct prealloc_ring *ring,
                                  uint64_t kick_seen)
{
    uint32_t want = 0;

    pthread_mutex_lock(&ring->lock);
    if (ring->count < ring->cap && ring->ds_buf_count > 0U) {
        want = ring->cap - ring->count;
    } else if (!pool_stopping(ring->ctx)) {
        struct timespec deadline = deadline_after(DS_PREALLOC_TICK_NS);

        ring_wait_locked(ring, &deadline, kick_seen,
                         ring->ds_buf_count > 0U);
    }
    pthread_mutex_unlock(&ring->lock);
    return (want > DS_PREALLOC_ROUND_MAX) ? DS_PREALLOC_ROUND_MAX : want;
}

/* Publish a slot this ring's worker made; if returned slots filled the
 * ring meanwhile, another ring takes it, or it is reclaimed.  A slot
 * whose DS changed while it was made is parked instead. */
static void ring_publish_made(struct prealloc_ring *ring,
                              const struct prealloc_slot *slot)
{
    struct ds_prealloc_ctx *ctx = ring->ctx;
    struct ring_span own = {ring->index, ctx->ring_count, 1U};
    enum push_result res = ring_push_checked(ring, slot);

    if (res == PUSH_FULL) {
        res = place_slot(ctx, &own, 0U, slot);
    }
    if (res == PUSH_FULL) {
        reclaim_queue(ctx, slot);
    } else if (res == PUSH_LOST) {
        log_dropped(1U);
    }
}

/*
 * Make up to @want slots for @ring.  Stops early when the DS state
 * changes (the next round re-syncs first) or at the first failure
 * (*failed).  Returns the number of slots made.
 */
static uint32_t refill_round(struct prealloc_ring *ring, uint32_t want,
                             bool *failed)
{
    struct ds_prealloc_ctx *ctx = ring->ctx;
    uint32_t made = 0;

    *failed = false;
    for (uint32_t i = 0; i < want; i++) {
        struct prealloc_slot slot;
        int rc;

        if (pool_stopping(ctx) ||
            atomic_load_explicit(&ctx->epoch, memory_order_acquire) !=
                atomic_load_explicit(&ring->seen_epoch,
                                     memory_order_relaxed)) {
            break;
        }
        rc = produce_slot(ctx, ring, &slot);
        if (rc == 0) {
            mfetch_add(&g_branch_metrics.prealloc_refill_entries, 1);
            made++;
            ring_publish_made(ring, &slot);
        }
        /* The slot is in a ring, parked or queued (or was never made):
         * this worker is no longer inside its DS. */
        atomic_store_explicit(&ring->busy_ds, 0U, memory_order_release);
        if (rc > 0) {
            break;    /* its DS changed: sync first */
        }
        if (rc < 0) {
            mfetch_add(&g_branch_metrics.prealloc_refill_failures, 1);
            *failed = true;
            break;
        }
    }
    return made;
}

/*
 * DS state monitor: re-read the registry every tick.  It never touches a
 * DS, so it keeps running when every refill worker is blocked on a dead
 * DS behind a hard NFS mount, and the pool notices a DS that ds_health
 * marked OFFLINE within a tick whatever the workers are doing.
 */
static void *monitor_main(void *arg)
{
    struct ds_prealloc_ctx *ctx = arg;

    while (!pool_stopping(ctx)) {
        struct timespec deadline = deadline_after(DS_PREALLOC_TICK_NS);

        pthread_mutex_lock(&ctx->monitor_lock);
        while (!pool_stopping(ctx) &&
               pthread_cond_timedwait(&ctx->monitor_cond, &ctx->monitor_lock,
                                      &deadline) == 0) {
            /* woken early (not by stop): sleep out the tick */
        }
        pthread_mutex_unlock(&ctx->monitor_lock);
        if (!pool_stopping(ctx)) {
            (void)ds_state_refresh(ctx, false);
        }
    }
    return NULL;
}

/* Stop the monitor thread (if it runs) and wait for it. */
static void monitor_stop(struct ds_prealloc_ctx *ctx)
{
    if (!ctx->monitor_started) {
        return;
    }
    pthread_mutex_lock(&ctx->monitor_lock);
    pthread_cond_broadcast(&ctx->monitor_cond);
    pthread_mutex_unlock(&ctx->monitor_lock);
    pthread_join(ctx->monitor, NULL);
    ctx->monitor_started = false;
}

static void *refill_main(void *arg)
{
    struct prealloc_ring *ring = arg;
    struct ds_prealloc_ctx *ctx = ring->ctx;
    int64_t backoff_ns = 0;
    bool back_off = false;

    while (!pool_stopping(ctx)) {
        uint64_t kick_seen = atomic_load_explicit(&ctx->kick,
                                                  memory_order_acquire);
        uint32_t made;
        bool failed;

        if (back_off) {
            ring_sleep(ring, backoff_ns, kick_seen);
            back_off = false;
            continue;
        }
        refill_housekeeping(ring);
        made = refill_round(ring, ring_room_or_wait(ring, kick_seen),
                            &failed);
        if (made > 0U) {
            mfetch_add(&g_branch_metrics.prealloc_refill_batches, 1);
        }
        if (failed) {
            backoff_ns = next_backoff(backoff_ns);
            back_off = true;
        } else if (made > 0U) {
            backoff_ns = 0;
        }
    }
    return NULL;
}

/* -----------------------------------------------------------------------
 * Synchronous fallback (rings empty) -- the community-stub behaviour.
 * ----------------------------------------------------------------------- */

static int sync_pop(struct ds_prealloc_ctx *ctx,
                    struct mds_ds_map_entry *entry,
                    uint32_t *stripe_unit,
                    uint64_t *fileid_out)
{
    const struct ds_cache *cache = ctx->cache;
    struct mds_ds_info *ds_list = NULL;
    uint32_t ds_count = 0;
    uint64_t fileid = 0;
    enum mds_status st;

    if (stripe_unit != NULL) { *stripe_unit = ctx->stripe_unit; }
    if (fileid_out != NULL) { *fileid_out = 0; }
    memset(entry, 0, sizeof(*entry));

    st = ds_list_snapshot(ctx, &ds_list, &ds_count);
    if (st != MDS_OK || ds_list == NULL || ds_count == 0) {
        free(ds_list);
        return -1;
    }
    if (cache != NULL) {
        ds_cache_overlay_weights(cache, ds_list, ds_count);
    }
    st = placement_select_ex(ctx->policy, ds_list, ds_count, 1, 1,
                             ctx->stripe_unit, entry);
    free(ds_list);
    if (st != MDS_OK) {
        memset(entry, 0, sizeof(*entry));
        return -1;
    }
    st = mds_cat_alloc_fileid((struct mds_catalogue *)ctx->cat, NULL,
                              &fileid);
    if (st != MDS_OK || fileid == 0) {
        memset(entry, 0, sizeof(*entry));
        return -1;
    }
    if (ctx->proxy != NULL) {
        uint32_t fh_len = (uint32_t)sizeof(entry->nfs_fh);
        st = mds_proxy_ensure_ds_file_fh(ctx->proxy, entry->ds_id, fileid,
                                         0, 0, entry->nfs_fh, &fh_len);
        if (st == MDS_OK && fh_len > 0 && fh_len <= sizeof(entry->nfs_fh)) {
            entry->nfs_fh_len = fh_len;
        } else if (ctx->synthetic_fh) {
            synth_fh(entry, fileid);
        } else {
            entry->nfs_fh_len = 0;
        }
    } else if (ctx->synthetic_fh) {
        synth_fh(entry, fileid);
    }
    if (stripe_unit != NULL) { *stripe_unit = ctx->stripe_unit; }
    if (fileid_out != NULL) { *fileid_out = fileid; }
    return 0;
}

/* -----------------------------------------------------------------------
 * Recovery of persisted slots (init, before the workers start)
 * ----------------------------------------------------------------------- */

struct recover_stats {
    uint32_t scanned;
    uint32_t duplicate;
    uint32_t invalid;
    uint32_t consumed;       /* fileid already an inode */
    uint32_t consumed_kept;  /* ... whose row delete failed */
    uint32_t parked;
    uint32_t to_reclaim;
    uint32_t dropped;
};

static int pool_row_cmp(const void *a, const void *b)
{
    const struct mds_prealloc_pool_row *ra = a;
    const struct mds_prealloc_pool_row *rb = b;

    return (ra->fileid > rb->fileid) - (ra->fileid < rb->fileid);
}

/* Could this pool have produced @row?  Anything else is corrupt. */
static bool pool_row_valid(const struct mds_prealloc_pool_row *row)
{
    return row->fileid != 0U && row->ds_id < DS_PREALLOC_DS_ID_LIMIT &&
           row->nfs_fh_len <= MDS_NFS_FH_MAX;
}

/*
 * Sort the scanned rows by fileid and keep each fileid once (a row
 * reported twice is one row).  Rows that are not structurally valid are
 * deleted: they cannot describe a DS file this pool made.  Returns the
 * number of rows kept at the front of @rows.
 */
static uint32_t recover_filter_rows(struct ds_prealloc_ctx *ctx,
                                    struct mds_prealloc_pool_row *rows,
                                    uint32_t count,
                                    struct recover_stats *stats)
{
    uint64_t prev_fileid = 0;
    bool have_prev = false;
    uint32_t kept = 0;

    qsort(rows, count, sizeof(*rows), pool_row_cmp);
    for (uint32_t i = 0; i < count; i++) {
        if (have_prev && rows[i].fileid == prev_fileid) {
            stats->duplicate++;
            continue;
        }
        prev_fileid = rows[i].fileid;
        have_prev = true;
        if (!pool_row_valid(&rows[i])) {
            (void)mds_cat_prealloc_pool_delete(
                (struct mds_catalogue *)ctx->cat, rows[i].fileid);
            stats->invalid++;
            continue;
        }
        rows[kept++] = rows[i];
    }
    return kept;
}

/*
 * Fill @exists (may be NULL: no memory) with 1 for each row whose fileid
 * is a live inode.  Returns false, logged, when that cannot be checked.
 */
static bool recover_check_inodes(struct ds_prealloc_ctx *ctx,
                                 const struct mds_prealloc_pool_row *rows,
                                 uint32_t count, uint8_t *exists)
{
    uint64_t *fileids = NULL;
    enum mds_status st = MDS_ERR_NOMEM;

    if (exists != NULL) {
        fileids = malloc((size_t)count * sizeof(*fileids));
    }
    if (fileids != NULL) {
        for (uint32_t i = 0; i < count; i++) {
            fileids[i] = rows[i].fileid;
        }
        st = mds_cat_ns_fileids_exist((struct mds_catalogue *)ctx->cat,
                                      fileids, count, exists);
        free(fileids);
    }
    if (st != MDS_OK) {
        MDS_LOG_WARN(LOG_COMP_MDS,
            "ds_prealloc: cannot check %u pool rows against the inode table "
            "(status %d); they are kept untouched for the next start",
            (unsigned)count, (int)st);
        return false;
    }
    return true;
}

/* Consumed rows: the DS file now belongs to that inode -- delete only the
 * row, never the file. */
static void recover_drop_consumed(struct ds_prealloc_ctx *ctx,
                                  const struct mds_prealloc_pool_row *rows,
                                  uint32_t count, const uint8_t *exists,
                                  struct recover_stats *stats)
{
    for (uint32_t i = 0; i < count; i++) {
        if (exists[i] == 0U) {
            continue;
        }
        stats->consumed++;
        if (mds_cat_prealloc_pool_delete((struct mds_catalogue *)ctx->cat,
                                         rows[i].fileid) != MDS_OK) {
            stats->consumed_kept++;
        }
    }
}

/* The slot a pool row was persisted for. */
static void slot_from_row(const struct ds_prealloc_ctx *ctx,
                          const struct mds_prealloc_pool_row *row,
                          struct prealloc_slot *slot)
{
    memset(slot, 0, sizeof(*slot));
    slot->fileid = row->fileid;
    slot->stripe_unit = (row->stripe_unit != 0U) ? row->stripe_unit
                                                 : ctx->stripe_unit;
    slot->gen = DS_PREALLOC_GEN_UNKNOWN;    /* until its DS is verified */
    slot->has_row = true;
    slot->entry.ds_id = row->ds_id;
    slot->entry.nfs_fh_len = row->nfs_fh_len;    /* <= MDS_NFS_FH_MAX */
    memcpy(slot->entry.nfs_fh, row->nfs_fh, row->nfs_fh_len);
}

/*
 * Park the rows that were not consumed; with a DS attached, a row
 * without an FH can never be handed out and is queued for reclaim
 * instead.  Every DS left with parked slots is verified before any of
 * them is used.  ds_lock held.
 */
static void recover_park_locked(struct ds_prealloc_ctx *ctx,
                                const struct mds_prealloc_pool_row *rows,
                                uint32_t count, const uint8_t *exists,
                                struct recover_stats *stats)
{
    for (uint32_t i = 0; i < count; i++) {
        struct prealloc_slot slot;
        bool kept;

        if (exists[i] != 0U) {
            continue;
        }
        slot_from_row(ctx, &rows[i], &slot);
        if (ctx->proxy != NULL && slot.entry.nfs_fh_len == 0U) {
            kept = slot_vec_push(&ctx->reclaim, &slot);
            stats->to_reclaim += kept ? 1U : 0U;
        } else {
            kept = park_slot_locked(ctx, &slot);
            stats->parked += kept ? 1U : 0U;
        }
        stats->dropped += kept ? 0U : 1U;
    }
    for (uint32_t t = 0; t < ctx->track_count; t++) {
        struct ds_track *trk = &ctx->tracks[t];

        if (trk->parked > 0U && trk->verified) {
            trk->verified = false;
            track_new_gen(trk);
        }
        (void)track_publish(ctx, trk);
    }
    epoch_bump(ctx);    /* no ring has synced yet (workers not started) */
}

/*
 * Check @rows against the inode table, delete the consumed ones and park
 * the others.  Returns false, changing nothing, when the inode check is
 * not possible.
 */
static bool recover_rows(struct ds_prealloc_ctx *ctx,
                         const struct mds_prealloc_pool_row *rows,
                         uint32_t count, struct recover_stats *stats)
{
    uint8_t *exists = malloc(count);

    if (!recover_check_inodes(ctx, rows, count, exists)) {
        free(exists);
        return false;
    }
    recover_drop_consumed(ctx, rows, count, exists, stats);
    pthread_mutex_lock(&ctx->ds_lock);
    recover_park_locked(ctx, rows, count, exists, stats);
    pthread_mutex_unlock(&ctx->ds_lock);
    free(exists);
    return true;
}

/*
 * Take back the slots a previous run of this MDS left in the pool table.
 *
 * Catalogue reads only, no DS I/O.  Rows whose fileid is already an
 * inode were consumed by a CREATE whose row delete did not land; only
 * the row is deleted.  The other rows are parked until their DS is
 * verified by a worker (ds_service_one()).  When the inode check is not
 * possible every row is left untouched for the next start: reusing or
 * reclaiming a row that may have been consumed is never safe.
 */
static void recover_pool(struct ds_prealloc_ctx *ctx)
{
    struct mds_prealloc_pool_row *rows = NULL;
    struct recover_stats stats;
    uint32_t count = 0;
    uint32_t valid;
    enum mds_status st;

    memset(&stats, 0, sizeof(stats));
    st = mds_cat_prealloc_pool_scan((struct mds_catalogue *)ctx->cat,
                                    ctx->self_mds_id, &rows, &count);
    if (st != MDS_OK || rows == NULL || count == 0U) {
        if (st != MDS_OK && st != MDS_ERR_NOSUPPORT) {
            MDS_LOG_WARN(LOG_COMP_MDS,
                "ds_prealloc: pool scan failed (status %d); persisted slots "
                "are kept for the next start", (int)st);
        }
        free(rows);
        return;
    }
    stats.scanned = count;
    valid = recover_filter_rows(ctx, rows, count, &stats);
    if (valid > 0U && !recover_rows(ctx, rows, valid, &stats)) {
        free(rows);
        return;
    }
    free(rows);

    mfetch_add(&g_branch_metrics.prealloc_recovered_entries, stats.parked);
    mfetch_add(&g_branch_metrics.prealloc_stale_rows,
               stats.consumed - stats.consumed_kept);
    MDS_LOG_INFO(LOG_COMP_MDS,
        "ds_prealloc: recovery: %u pool rows: %u restored (held until their "
        "DS is verified), %u already consumed (row deleted, file kept; %u "
        "deletes failed), %u invalid, %u duplicate, %u queued for reclaim, "
        "%u not kept in memory",
        (unsigned)stats.scanned, (unsigned)stats.parked,
        (unsigned)stats.consumed, (unsigned)stats.consumed_kept,
        (unsigned)stats.invalid, (unsigned)stats.duplicate,
        (unsigned)stats.to_reclaim, (unsigned)stats.dropped);
}

/* -----------------------------------------------------------------------
 * Lifecycle
 * ----------------------------------------------------------------------- */

static void ctx_free(struct ds_prealloc_ctx *ctx)
{
    uint64_t occupied = 0;

    if (ctx == NULL) {
        return;
    }
    if (ctx->rings != NULL) {
        for (uint32_t i = 0; i < ctx->ring_count; i++) {
            struct prealloc_ring *r = &ctx->rings[i];

            occupied += r->count;
            free(r->slots);
            free(r->ds_buf);
            if (r->lock_ready) {
                pthread_mutex_destroy(&r->lock);
                pthread_cond_destroy(&r->not_full);
            }
        }
        free(ctx->rings);
    }
    /* Withdraw this pool from the gauges; its slots stay persisted. */
    mfetch_sub(&g_branch_metrics.prealloc_pool_occupancy, occupied);
    mfetch_sub(&g_branch_metrics.prealloc_parked_entries, ctx->parked.count);
    mfetch_sub(&g_branch_metrics.prealloc_pool_capacity, ctx->capacity);
    slot_vec_free(&ctx->parked);
    slot_vec_free(&ctx->reclaim);
    free(ctx->snap);
    free(ctx->tracks);
    free((void *)ctx->usable);
    if (ctx->monitor_ready) {
        pthread_mutex_destroy(&ctx->monitor_lock);
        pthread_cond_destroy(&ctx->monitor_cond);
    }
    if (ctx->locks_ready) {
        pthread_mutex_destroy(&ctx->ds_lock);
        pthread_mutex_destroy(&ctx->refresh_lock);
    }
    free(ctx);
}

/* Initialise a lock and a condition variable on the monotonic clock. */
static int lock_cond_init(pthread_mutex_t *lock, pthread_cond_t *cond)
{
    pthread_condattr_t attr;
    int rc;

    if (pthread_condattr_init(&attr) != 0) {
        return -1;
    }
    rc = pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    if (rc == 0) {
        rc = pthread_cond_init(cond, &attr);
    }
    (void)pthread_condattr_destroy(&attr);
    if (rc != 0) {
        return -1;
    }
    if (pthread_mutex_init(lock, NULL) != 0) {
        (void)pthread_cond_destroy(cond);
        return -1;
    }
    return 0;
}

/* Wake and join the refill workers of the first @count rings; the stop
 * flag must already be set. */
static void workers_join(struct ds_prealloc_ctx *ctx, uint32_t count)
{
    for (uint32_t i = 0; i < count; i++) {
        struct prealloc_ring *r = &ctx->rings[i];

        pthread_mutex_lock(&r->lock);
        pthread_cond_broadcast(&r->not_full);
        pthread_mutex_unlock(&r->lock);
        if (r->refill_started) {
            pthread_join(r->refill, NULL);
            r->refill_started = false;
        }
    }
}

int ds_prealloc_init(const struct mds_catalogue *cat,
                     struct mds_proxy_ctx *proxy,
                     uint32_t pool_size,
                     struct ds_prealloc_ctx **out)
{
    return ds_prealloc_init_ex(cat, proxy, PLACEMENT_RR, pool_size, out);
}

int ds_prealloc_init_ex(const struct mds_catalogue *cat,
                        struct mds_proxy_ctx *proxy,
                        enum mds_placement_policy policy,
                        uint32_t pool_size,
                        struct ds_prealloc_ctx **out)
{
    /* Single-MDS defaults (self=0, cluster=1, ring_count=auto).  The
     * multi-MDS daemon path uses ds_prealloc_init_ex2 with real
     * topology so each MDS pre-creates on a disjoint DS group. */
    return ds_prealloc_init_ex2(cat, proxy, policy, pool_size,
                                0U, 1U, 0U, out);
}

int ds_prealloc_init_ex2(const struct mds_catalogue *cat,
                         struct mds_proxy_ctx *proxy,
                         enum mds_placement_policy policy,
                         uint32_t pool_size,
                         uint32_t self_mds_id,
                         uint32_t cluster_size,
                         uint32_t ring_count,
                         struct ds_prealloc_ctx **out)
{
    struct ds_prealloc_ctx *ctx;
    uint32_t per_ring;

    if (out == NULL || cat == NULL) {
        if (out != NULL) {
            *out = NULL;
        }
        return -1;
    }
    *out = NULL;

    ctx = calloc(1, sizeof(*ctx));
    if (ctx == NULL) {
        return -1;
    }
    ctx->cat = cat;
    ctx->proxy = proxy;
    ctx->policy = policy;
    ctx->cache = NULL;
    ctx->stripe_unit = DS_PREALLOC_DEFAULT_STRIPE_UNIT;
    ctx->self_mds_id = self_mds_id;
    ctx->cluster_size = (cluster_size >= 1U) ? cluster_size : 1U;
    atomic_store_explicit(&ctx->stop, false, memory_order_relaxed);
    atomic_store_explicit(&ctx->epoch, 0, memory_order_relaxed);
    atomic_store_explicit(&ctx->kick, 0, memory_order_relaxed);
    if (pthread_mutex_init(&ctx->refresh_lock, NULL) != 0) {
        free(ctx);
        return -1;
    }
    if (pthread_mutex_init(&ctx->ds_lock, NULL) != 0) {
        pthread_mutex_destroy(&ctx->refresh_lock);
        free(ctx);
        return -1;
    }
    ctx->locks_ready = true;
    if (lock_cond_init(&ctx->monitor_lock, &ctx->monitor_cond) != 0) {
        ctx_free(ctx);
        return -1;
    }
    ctx->monitor_ready = true;
    ctx->usable = calloc(DS_PREALLOC_DS_ID_LIMIT, sizeof(*ctx->usable));
    if (ctx->usable == NULL) {
        ctx_free(ctx);
        return -1;
    }

    if (pool_size == 0U) {
        pool_size = 128U;
    }
    if (ring_count == 0U) {
        ring_count = DS_PREALLOC_DEFAULT_RING_COUNT;
    }
    if (ring_count > DS_PREALLOC_MAX_RING_COUNT) {
        ring_count = DS_PREALLOC_MAX_RING_COUNT;
    }
    per_ring = pool_size / ring_count;
    if (per_ring < DS_PREALLOC_MIN_RING_DEPTH) {
        per_ring = DS_PREALLOC_MIN_RING_DEPTH;
    }

    ctx->ring_count = ring_count;
    ctx->rings = calloc(ring_count, sizeof(*ctx->rings));
    if (ctx->rings == NULL) {
        ctx_free(ctx);
        return -1;
    }
    for (uint32_t i = 0; i < ring_count; i++) {
        struct prealloc_ring *r = &ctx->rings[i];
        r->ctx = ctx;
        r->index = i;
        r->cap = per_ring;
        /* Never synced: the first round always syncs. */
        atomic_store_explicit(&r->seen_epoch, UINT64_MAX,
                              memory_order_relaxed);
        r->slots = calloc(per_ring, sizeof(*r->slots));
        if (r->slots == NULL || lock_cond_init(&r->lock, &r->not_full) != 0) {
            ctx_free(ctx);
            return -1;
        }
        r->lock_ready = true;
    }
    ctx->capacity = (uint64_t)per_ring * ring_count;
    mfetch_add(&g_branch_metrics.prealloc_pool_capacity, ctx->capacity);

    /* Read the DS registry, then take back persisted slots, before the
     * workers start producing. */
    (void)ds_state_refresh(ctx, true);
    recover_pool(ctx);

    /* Start one refill worker per ring (begins filling immediately). */
    for (uint32_t i = 0; i < ring_count; i++) {
        if (pthread_create(&ctx->rings[i].refill, NULL, refill_main,
                           &ctx->rings[i]) != 0) {
            atomic_store_explicit(&ctx->stop, true, memory_order_release);
            workers_join(ctx, i);
            ctx_free(ctx);
            return -1;
        }
        ctx->rings[i].refill_started = true;
    }
    /* And the DS state monitor. */
    if (pthread_create(&ctx->monitor, NULL, monitor_main, ctx) != 0) {
        atomic_store_explicit(&ctx->stop, true, memory_order_release);
        workers_join(ctx, ring_count);
        ctx_free(ctx);
        return -1;
    }
    ctx->monitor_started = true;

    *out = ctx;
    return 0;
}

/*
 * Hand out one ready slot.
 *
 * Only slots whose DS is usable are handed out: ring_pop() parks the
 * others.  Every slot the refill workers produce has a matching row in
 * the persisted mds_prealloc_pool table, keyed by that slot's fileid.
 * The row must be deleted once the slot is handed out; otherwise a
 * restart would let recover_pool() restore the slot and hand the same
 * fileid out a second time.
 *
 * Who deletes the row depends on how the caller asked:
 *
 *   has_pool_row_out == NULL
 *       Delete it here, in its own catalogue transaction.  This is what
 *       ds_prealloc_pop() does.  If the delete fails the slot is not
 *       handed out -- its row could survive -- but queued for reclaim,
 *       and the next ring is tried.
 *
 *   has_pool_row_out != NULL
 *       Leave the row alone and report whether it exists, so the caller
 *       can delete it as part of a transaction it is already running for
 *       this fileid.
 *
 * The ring-empty fallback (sync_pop) allocates a fileid on the spot and
 * never writes a pool row, so there is nothing to delete either way.
 */
int ds_prealloc_pop_ex(struct ds_prealloc_ctx *ctx,
                       struct mds_ds_map_entry *entry,
                       uint32_t *stripe_unit,
                       uint64_t *fileid_out,
                       bool *has_pool_row_out)
{
    uint32_t delete_failures = 0;

    if (has_pool_row_out != NULL) { *has_pool_row_out = false; }
    if (entry == NULL) {
        return -1;
    }
    memset(entry, 0, sizeof(*entry));
    if (stripe_unit != NULL) { *stripe_unit = 0; }
    if (fileid_out != NULL) { *fileid_out = 0; }
    if (ctx == NULL) {
        return -1;
    }

    uint32_t start = atomic_fetch_add_explicit(&ctx->pop_rr, 1,
                                               memory_order_relaxed);
    for (uint32_t k = 0; k < ctx->ring_count; k++) {
        struct prealloc_ring *r =
            &ctx->rings[(start + k) % ctx->ring_count];
        struct prealloc_slot slot;

        if (!ring_pop(r, &slot)) {
            continue;
        }
        if (has_pool_row_out == NULL && slot.has_row &&
            mds_cat_prealloc_pool_delete((struct mds_catalogue *)ctx->cat,
                                         slot.fileid) != MDS_OK) {
            reclaim_queue(ctx, &slot);
            if (++delete_failures >= DS_PREALLOC_POP_DELETE_TRIES) {
                break;
            }
            continue;
        }
        *entry = slot.entry;
        if (stripe_unit != NULL) { *stripe_unit = slot.stripe_unit; }
        if (fileid_out != NULL) { *fileid_out = slot.fileid; }
        /* Tell the caller whether the pool row is theirs to delete (see
         * the two cases above the function).  The row's key is the
         * fileid just returned, so the caller needs nothing else. */
        if (has_pool_row_out != NULL) {
            *has_pool_row_out = slot.has_row;
        }
        mfetch_add(&g_branch_metrics.prealloc_pops_ok, 1);
        if (slot.entry.nfs_fh_len == 0) {
            mfetch_add(&g_branch_metrics.prealloc_pops_fh_missing, 1);
        }
        return 0;
    }

    /* All rings empty -- synchronous fallback.  No pool row is written
     * for this fileid, so has_pool_row_out stays false. */
    mfetch_add(&g_branch_metrics.prealloc_pops_empty, 1);
    return sync_pop(ctx, entry, stripe_unit, fileid_out);
}

int ds_prealloc_pop(struct ds_prealloc_ctx *ctx,
                    struct mds_ds_map_entry *entry,
                    uint32_t *stripe_unit,
                    uint64_t *fileid_out)
{
    return ds_prealloc_pop_ex(ctx, entry, stripe_unit, fileid_out, NULL);
}

int ds_prealloc_peek(const struct ds_prealloc_ctx *ctx,
                     struct mds_ds_map_entry *entry,
                     uint32_t *stripe_unit)
{
    if (ctx == NULL || entry == NULL) {
        return -1;
    }
    struct ds_prealloc_ctx *c = (struct ds_prealloc_ctx *)ctx;
    uint32_t start = atomic_load_explicit(&c->pop_rr, memory_order_relaxed);
    for (uint32_t k = 0; k < c->ring_count; k++) {
        struct prealloc_ring *r = &c->rings[(start + k) % c->ring_count];
        int rc = -1;
        pthread_mutex_lock(&r->lock);
        if (r->count > 0 && slot_ds_usable(c, &r->slots[r->head])) {
            *entry = r->slots[r->head].entry;
            if (stripe_unit != NULL) {
                *stripe_unit = r->slots[r->head].stripe_unit;
            }
            rc = 0;
        }
        pthread_mutex_unlock(&r->lock);
        if (rc == 0) {
            return 0;
        }
    }
    /* Nothing ready -- report the policy's choice without side effects. */
    return (ds_prealloc_select_any_online(ctx, entry, stripe_unit) == MDS_OK)
               ? 0 : -1;
}

enum mds_status ds_prealloc_select_any_online(
    const struct ds_prealloc_ctx *ctx,
    struct mds_ds_map_entry *entry,
    uint32_t *stripe_unit)
{
    const struct ds_cache *cache;
    struct mds_ds_info *ds_list = NULL;
    uint32_t ds_count = 0;
    enum mds_status st;

    if (ctx == NULL || entry == NULL) {
        return MDS_ERR_INVAL;
    }
    if (stripe_unit != NULL) { *stripe_unit = ctx->stripe_unit; }
    st = ds_list_snapshot((struct ds_prealloc_ctx *)ctx, &ds_list,
                          &ds_count);
    if (st != MDS_OK) {
        return st;
    }
    if (ds_list == NULL || ds_count == 0) {
        free(ds_list);
        return MDS_ERR_NOSPC;
    }
    cache = ctx->cache;
    if (cache != NULL) {
        ds_cache_overlay_weights(cache, ds_list, ds_count);
    }
    st = placement_select_ex(ctx->policy, ds_list, ds_count, 1, 1,
                             ctx->stripe_unit, entry);
    free(ds_list);
    return st;
}

int ds_prealloc_ensure(const struct ds_prealloc_ctx *ctx,
                       uint32_t ds_id, uint64_t fileid)
{
    enum mds_status st;

    if (ctx == NULL || ctx->proxy == NULL) {
        return 0;
    }
    st = mds_proxy_ensure_ds_file(ctx->proxy, ds_id, fileid, 0, 0);
    return (st == MDS_OK) ? 0 : -1;
}

void ds_prealloc_set_ds_cache(struct ds_prealloc_ctx *ctx,
                              const struct ds_cache *cache)
{
    if (ctx == NULL) {
        return;
    }
    ctx->cache = cache;
}

int ds_prealloc_refresh_ds_state(struct ds_prealloc_ctx *ctx)
{
    enum mds_status st;

    if (ctx == NULL) {
        return -1;
    }
    st = ds_state_refresh(ctx, true);
    kick_workers(ctx);
    return (st == MDS_OK) ? 0 : -1;
}

void ds_prealloc_destroy(struct ds_prealloc_ctx *ctx)
{
    if (ctx == NULL) {
        return;
    }
    atomic_store_explicit(&ctx->stop, true, memory_order_release);
    monitor_stop(ctx);
    workers_join(ctx, ctx->ring_count);
    ctx_free(ctx);
}

/* -----------------------------------------------------------------------
 * Wide pre-warm batch (HPC-Shared) -- synchronous all-or-nothing.
 * ----------------------------------------------------------------------- */

/*
 * Snapshot the ONLINE DS pool for a wide batch and overlay live
 * weights when a DS cache is attached.  On MDS_OK the caller owns
 * *ds_list; on MDS_ERR_NOSPC nothing is left allocated.
 */
static enum mds_status batch_list_ds(
    const struct ds_prealloc_ctx *ctx,
    const struct ds_prealloc_batch_request *req,
    struct mds_ds_info **ds_list,
    uint32_t *ds_count)
{
    enum mds_status st;

    *ds_list = NULL;
    *ds_count = 0;
    st = mds_cat_ds_list((struct mds_catalogue *)ctx->cat, ds_list,
                         ds_count);
    if (st != MDS_OK || *ds_list == NULL || *ds_count == 0) {
        free(*ds_list);
        *ds_list = NULL;
        return MDS_ERR_NOSPC;
    }
    /* strict_unique_ds: every stripe must land on a distinct DS, so the
     * online pool must be at least stripe_count wide. */
    if (req->strict_unique_ds && *ds_count < req->stripe_count) {
        free(*ds_list);
        *ds_list = NULL;
        return MDS_ERR_NOSPC;
    }
    if (ctx->cache != NULL) {
        ds_cache_overlay_weights(ctx->cache, *ds_list, *ds_count);
    }
    return MDS_OK;
}

/*
 * Place the batch.  Fileid-rotated RR spreads wide layouts across the
 * pool; capacity/WRR would re-collapse onto the same hot N DSes.
 * Any placement failure is reported as MDS_ERR_NOSPC.
 */
static enum mds_status batch_place(
    const struct ds_prealloc_batch_request *req,
    const struct mds_ds_info *ds_list,
    uint32_t ds_count,
    uint32_t stripe_unit,
    uint64_t fileid,
    struct mds_ds_map_entry *entries)
{
    uint32_t mc = (req->mirror_count == 0U) ? 1U : req->mirror_count;
    uint32_t sc = req->stripe_count;
    enum mds_status st;

    st = placement_select_rr_at2(ds_list, ds_count, &sc, mc,
                                 stripe_unit, fileid, entries);
    if (st != MDS_OK) {
        return MDS_ERR_NOSPC;
    }
    /* strict_unique_ds: refuse graceful degrade -- caller asked
     * for a full-width unique spread and must see NOSPC rather
     * than a silently narrower layout. */
    if (req->strict_unique_ds && sc != req->stripe_count) {
        return MDS_ERR_NOSPC;
    }
    return MDS_OK;
}

/*
 * Parallel per-slot DS file create + FH capture (bounded
 * fork-join; see mds_proxy_ensure_ds_file_fh_batch).  Sequential
 * capture put stripe_count NFS round-trips on the OPEN(CREATE)
 * critical path.  Slots the batch could not capture keep
 * nfs_fh_len == 0; the per-slot synthetic fallback of the old
 * sequential loop is preserved by fabricating FHs for exactly
 * those slots afterwards.
 *
 * Returns MDS_OK when every slot ends up with a usable FH.  Otherwise
 * the DS files that WERE created are rolled back (best-effort GC;
 * failed slots left no durable state worth queueing) and
 * MDS_ERR_NOSPC is returned so the caller never publishes a
 * half-built layout.
 */
static enum mds_status batch_capture_fh(
    const struct ds_prealloc_ctx *ctx,
    const struct ds_prealloc_batch_request *req,
    uint64_t fileid,
    struct mds_ds_map_entry *entries,
    uint32_t n)
{
    uint32_t failed;
    uint32_t rb_mc;

    if (ctx->proxy != NULL) {
        failed = mds_proxy_ensure_ds_file_fh_batch(
            ctx->proxy, fileid, req->stripe_count, entries, n);
    } else {
        failed = n;  /* No proxy: nothing was captured. */
    }
    if (failed > 0 && ctx->synthetic_fh) {
        for (uint32_t i = 0; i < n; i++) {
            if (entries[i].nfs_fh_len == 0) {
                synth_fh(&entries[i], fileid + i + 1U);
            }
        }
        failed = 0;
    }
    if (failed == 0) {
        return MDS_OK;
    }

    /* No usable FH for at least one stripe -- roll back.  Each row
     * carries the requested geometry so the sweep probes every slot
     * (wide layouts are not stripe-dense per DS). */
    rb_mc = (req->mirror_count == 0U) ? 1U : req->mirror_count;
    for (uint32_t j = 0; j < n; j++) {
        if (entries[j].nfs_fh_len == 0) {
            continue;
        }
        (void)mds_cat_gc_enqueue_hint(
            (struct mds_catalogue *)ctx->cat, NULL, fileid,
            entries[j].ds_id, entries[j].nfs_fh,
            entries[j].nfs_fh_len,
            MDS_GC_SWEEP_GEOM(req->stripe_count, rb_mc));
    }
    return MDS_ERR_NOSPC;
}

enum mds_status ds_prealloc_batch(
    struct ds_prealloc_ctx *ctx,
    const struct ds_prealloc_batch_request *req,
    struct ds_prealloc_batch_result *out)
{
    struct mds_ds_info *ds_list = NULL;
    struct mds_ds_map_entry *entries = NULL;
    uint32_t ds_count = 0, n;
    uint32_t stripe_unit;
    uint64_t fileid = 0;
    enum mds_status st;

    if (out != NULL) {
        memset(out, 0, sizeof(*out));
    }
    if (ctx == NULL || req == NULL || out == NULL ||
        req->stripe_count == 0U || req->stripe_count > MDS_MAX_STRIPES) {
        return MDS_ERR_INVAL;
    }
    {
        uint32_t mc = (req->mirror_count == 0U) ? 1U : req->mirror_count;
        if (mc > MDS_MAX_MIRRORS) {
            return MDS_ERR_INVAL;
        }
        n = req->stripe_count * mc;
    }
    stripe_unit = (req->stripe_unit != 0U) ? req->stripe_unit
                                           : ctx->stripe_unit;

    st = batch_list_ds(ctx, req, &ds_list, &ds_count);
    if (st != MDS_OK) {
        return st;
    }
    entries = calloc(n, sizeof(*entries));
    if (entries == NULL) {
        free(ds_list);
        return MDS_ERR_NOMEM;
    }

    /*
     * Resolve fileid before placement so the RR window can rotate
     * per file (start = fileid % online_count).  The old plan cache
     * reused one absolute DS set for every CREATE with the same
     * profile, which pinned all wide HPC files onto the same "hot
     * N" DSes whenever capacity/WRR preferred them.
     */
    fileid = req->fileid_hint;
    if (fileid == 0U) {
        st = mds_cat_alloc_fileid((struct mds_catalogue *)ctx->cat, NULL,
                                  &fileid);
        if (st != MDS_OK || fileid == 0U) {
            free(ds_list);
            free(entries);
            return MDS_ERR_NOSPC;
        }
    }

    st = batch_place(req, ds_list, ds_count, stripe_unit, fileid, entries);
    free(ds_list);
    if (st != MDS_OK) {
        free(entries);
        return st;
    }

    st = batch_capture_fh(ctx, req, fileid, entries, n);
    if (st != MDS_OK) {
        free(entries);
        return st;
    }

    out->fileid = fileid;
    out->stripe_count = req->stripe_count;
    out->mirror_count = (req->mirror_count == 0U) ? 1U : req->mirror_count;
    out->stripe_unit = stripe_unit;
    out->entries = entries;
    return MDS_OK;
}

void ds_prealloc_batch_result_destroy(
    struct ds_prealloc_batch_result *res)
{
    if (res == NULL) {
        return;
    }
    free(res->entries);
    memset(res, 0, sizeof(*res));
}

void ds_prealloc_test_enable_synthetic_fh(struct ds_prealloc_ctx *ctx,
                                          bool enabled)
{
    if (ctx == NULL) {
        return;
    }
    ctx->synthetic_fh = enabled;
}

/* v8: enable RFC 8435 S2.2 stored synthetic DS owner.  Called at daemon
 * init from cfg->ds_synth_owner.  When on, prestage generates + chowns a
 * random synth (suid, sgid) per file and carries it to the inode. */
void ds_prealloc_set_synth_owner(struct ds_prealloc_ctx *ctx, bool enabled)
{
    if (ctx == NULL) {
        return;
    }
    ctx->synth_owner = enabled;
}
