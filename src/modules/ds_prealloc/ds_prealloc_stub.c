/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * ds_prealloc_stub.c -- synchronous-on-demand DS placement for the
 * community build.
 *
 * Linked into pnfs_mds_core when ENABLE_DS_PREALLOC=OFF.  The
 * enterprise implementation in ds_prealloc.c pre-fetches placements
 * into per-DS rings to keep the OPEN(CREATE) hot path off the
 * placement / fileid-alloc / DS-FH-capture round trips.  The
 * community build does not need that throughput optimisation but
 * still has to honour the same contract: every successful pop()
 * MUST return a (ds_id, fileid, nfs_fh) triple that the catalogue
 * can persist as a stripe-map row, otherwise the file is created
 * without a stripe map and the first WRITE returns NFS4ERR_NOENT.
 *
 * This file therefore implements pop() / peek() / select_any_online()
 * directly as a synchronous select-and-capture sequence:
 *
 *   1.  mds_cat_ds_list(cat) -- snapshot the DS registry.
 *   2.  ds_cache_overlay_weights() -- fold runtime weight + capacity.
 *   3.  placement_select_ex(policy, ds_list, 1, 1) -- pick one DS.
 *   4.  mds_cat_alloc_fileid() -- reserve a fresh fileid (pop only).
 *   5.  mds_proxy_ensure_ds_file_fh() -- create the DS-side data
 *       file and capture its NFS3 file handle (pop only).
 *
 * Synchronous placement is measurably slower than the enterprise
 * pre-fetch ring on fan-in workloads but is correct for every
 * CREATE shape pynfs exercises and keeps the code path free of
 * per-DS rings, refill workers, and fileid pools.
 *
 * Wide pre-warm (ds_prealloc_batch) follows the same synchronous
 * philosophy: the HPC-Shared trigger (the user.pnfs.hpc_shared
 * xattr, hpc_shared_xattr_apply) is fully reachable in the
 * community build, so the OPEN(CREATE) wide branch must work here
 * too.  Each wide CREATE runs placement plus per-stripe DS file
 * creation + FH capture inline -- all-or-nothing, mirroring the
 * enterprise contract, minus the ring amortisation.
 */
#include "ds_prealloc.h"

#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "mds_catalogue.h"
#include "ds_cache.h"
#include "placement.h"
#include "proxy_io.h"
#include "pnfs_mds.h"

/*
 * Default stripe unit advertised on every CE pop.  Matches the
 * compile-time default in src/common/config.c so that operators
 * who leave stripe_unit_bytes at the default see the same value
 * coming out of the placement pool as out of the LAYOUTGET fallback
 * path.
 */
#define DS_PREALLOC_STUB_DEFAULT_STRIPE_UNIT  ((uint32_t)(64U * 1024U))

/*
 * Lifetime: every pointer below is borrowed from the daemon's
 * top-level objects (main.c).  This module never frees them; it
 * only retains the addresses for the duration of the daemon
 * process.  Caller (main.c) destroys this context via
 * ds_prealloc_destroy() during shutdown; that frees only the
 * struct itself.
 */
struct ds_prealloc_ctx {
    const struct mds_catalogue *cat;
    struct mds_proxy_ctx       *proxy;
    enum mds_placement_policy   policy;
    const struct ds_cache      *cache;
    uint32_t                    stripe_unit;
};

/*
 * Snapshot the DS registry, overlay live cache state, and run the
 * configured placement policy with stripe_count=1, mirror_count=1.
 *
 * Out-args:
 *   *entry          DS map entry populated with ds_id (FH zeroed).
 *   *stripe_unit    Stripe unit applied (always ctx->stripe_unit).
 *
 * Returns 0 on success, -1 on any failure (no online DS, OOM,
 * catalogue read failure).  On failure both out-args are zeroed
 * so the caller can distinguish "never written" from "partial".
 */
static int select_one_online(const struct ds_prealloc_ctx *ctx,
                             struct mds_ds_map_entry *entry,
                             uint32_t *stripe_unit)
{
    struct mds_ds_info *ds_list = NULL;
    uint32_t ds_count = 0;
    enum mds_status st;

    if (ctx == NULL || ctx->cat == NULL || entry == NULL) {
        return -1;
    }
    memset(entry, 0, sizeof(*entry));
    if (stripe_unit != NULL) {
        *stripe_unit = ctx->stripe_unit;
    }

    /* The catalogue API takes a non-const handle even though the
     * read does not mutate state; cast through a local to keep the
     * const promise on the prealloc context itself. */
    st = mds_cat_ds_list((struct mds_catalogue *)ctx->cat,
                         &ds_list, &ds_count);
    if (st != MDS_OK) {
        return -1;
    }
    if (ds_list == NULL || ds_count == 0) {
        free(ds_list);
        return -1;
    }

    /* Overlay runtime weights / live capacity so WEIGHTED_RR and
     * CAPACITY policies see the same numbers as the rest of the
     * daemon.  Safe under NULL cache (no-op). */
    if (ctx->cache != NULL) {
        ds_cache_overlay_weights(ctx->cache, ds_list, ds_count);
    }

    st = placement_select_ex(ctx->policy, ds_list, ds_count,
                             1, 1, ctx->stripe_unit, entry);
    free(ds_list);
    if (st != MDS_OK) {
        memset(entry, 0, sizeof(*entry));
        return -1;
    }
    return 0;
}

int ds_prealloc_init(const struct mds_catalogue *cat,
                     struct mds_proxy_ctx *proxy,
                     uint32_t pool_size,
                     struct ds_prealloc_ctx **out)
{
    return ds_prealloc_init_ex(cat, proxy, PLACEMENT_RR,
                               pool_size, out);
}

int ds_prealloc_init_ex(const struct mds_catalogue *cat,
                        struct mds_proxy_ctx *proxy,
                        enum mds_placement_policy policy,
                        uint32_t pool_size,
                        struct ds_prealloc_ctx **out)
{
    struct ds_prealloc_ctx *ctx;

    /* pool_size is the enterprise pre-fetch ring depth; CE has no
     * ring so the value is informational only. */
    (void)pool_size;

    if (out == NULL) {
        return -1;
    }
    *out = NULL;
    if (cat == NULL) {
        /* Tests sometimes call init with cat==NULL; preserve that
         * old contract by returning success-with-NULL-handle so
         * existing callers' null-checks short-circuit. */
        return 0;
    }

    ctx = calloc(1, sizeof(*ctx));
    if (ctx == NULL) {
        return -1;
    }
    ctx->cat = cat;
    ctx->proxy = proxy;
    ctx->policy = policy;
    ctx->cache = NULL;
    ctx->stripe_unit = DS_PREALLOC_STUB_DEFAULT_STRIPE_UNIT;
    *out = ctx;
    return 0;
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
    /* CE has no refill rings, so the multi-MDS topology hints
     * (self_mds_id / cluster_size / ring_count) are informational
     * only; delegate to the policy-aware single-MDS stub path. */
    (void)self_mds_id;
    (void)cluster_size;
    (void)ring_count;
    return ds_prealloc_init_ex(cat, proxy, policy, pool_size, out);
}

int ds_prealloc_pop(struct ds_prealloc_ctx *ctx,
                    struct mds_ds_map_entry *entry,
                    uint32_t *stripe_unit,
                    uint64_t *fileid_out)
{
    uint64_t fileid = 0;
    enum mds_status st;
    int rc;

    if (entry == NULL) {
        return -1;
    }
    /* Defensive default-out values so a caller that ignores the
     * return code does not see uninitialised memory. */
    memset(entry, 0, sizeof(*entry));
    if (stripe_unit != NULL) {
        *stripe_unit = 0;
    }
    if (fileid_out != NULL) {
        *fileid_out = 0;
    }

    if (ctx == NULL) {
        /* init_ex returned NULL handle (cat==NULL test path). */
        return -1;
    }

    rc = select_one_online(ctx, entry, stripe_unit);
    if (rc != 0) {
        return -1;
    }

    /* Reserve a fresh fileid so the catalogue's ns_create can
     * persist the inode + stripe-map row in the same transaction
     * with this exact id.  The fileid is consumed unconditionally:
     * if the caller's create fails downstream the id is simply
     * never used (no stripe-map row, no inode row).  That is the
     * same lifecycle the enterprise pool documents. */
    st = mds_cat_alloc_fileid((struct mds_catalogue *)ctx->cat,
                              NULL, &fileid);
    if (st != MDS_OK || fileid == 0) {
        memset(entry, 0, sizeof(*entry));
        if (stripe_unit != NULL) {
            *stripe_unit = 0;
        }
        return -1;
    }

    /* Capture the DS-side NFS3 file handle now so the stripe-map
     * row written by ns_create is immediately I/O-ready -- the
     * very next WRITE in the same compound MUST not see an empty
     * FH (NFS4ERR_NOENT in proxy_write).  When proxy is absent
     * (test fixtures) leave fh_len=0 and let DS_PENDING /
     * ds_prepare drive the eventual capture; the WRITE will then
     * stall on stripe_map_get's empty FH branch but the file row
     * itself is well-formed. */
    if (ctx->proxy != NULL) {
        uint32_t fh_len = (uint32_t)sizeof(entry->nfs_fh);
        st = mds_proxy_ensure_ds_file_fh(ctx->proxy, entry->ds_id,
                                         fileid, 0, 0,
                                         entry->nfs_fh, &fh_len);
        if (st == MDS_OK && fh_len > 0 &&
            fh_len <= sizeof(entry->nfs_fh)) {
            entry->nfs_fh_len = fh_len;
        } else {
            entry->nfs_fh_len = 0;
        }
    }

    if (fileid_out != NULL) {
        *fileid_out = fileid;
    }
    return 0;
}

int ds_prealloc_pop_ex(struct ds_prealloc_ctx *ctx,
                       struct mds_ds_map_entry *entry,
                       uint32_t *stripe_unit,
                       uint64_t *fileid_out,
                       bool *has_pool_row_out)
{
    /* CE has no persisted pre-alloc pool, so there is never a row for
     * the caller to delete; report false and defer to the plain pop. */
    if (has_pool_row_out != NULL) {
        *has_pool_row_out = false;
    }
    return ds_prealloc_pop(ctx, entry, stripe_unit, fileid_out);
}

int ds_prealloc_peek(const struct ds_prealloc_ctx *ctx,
                     struct mds_ds_map_entry *entry,
                     uint32_t *stripe_unit)
{
    /*
     * Peek runs the same selection as pop but skips the
     * fileid-alloc and DS-FH-capture side effects.  Callers use
     * the returned ds_id only to pre-grant a layout state row in
     * the CQ-fused path; the community build does not exercise
     * that path (cd->cq is always NULL), so a thread-safety drift
     * between peek and the subsequent pop has no observable
     * effect.  Returning the policy's actual choice keeps the
     * contract honest for any future caller that does need
     * coherence.
     */
    return select_one_online(ctx, entry, stripe_unit);
}

enum mds_status ds_prealloc_select_any_online(
    const struct ds_prealloc_ctx *ctx,
    struct mds_ds_map_entry *entry,
    uint32_t *stripe_unit)
{
    if (entry == NULL) {
        return MDS_ERR_INVAL;
    }
    if (select_one_online(ctx, entry, stripe_unit) != 0) {
        return MDS_ERR_NOSPC;
    }
    return MDS_OK;
}

int ds_prealloc_ensure(const struct ds_prealloc_ctx *ctx,
                       uint32_t ds_id, uint64_t fileid)
{
    enum mds_status st;

    if (ctx == NULL || ctx->proxy == NULL) {
        /* Without a proxy there is no DS-side file to ensure;
         * report success so callers' DS_PENDING flag drives the
         * eventual capture. */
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
    /* Pointer-only borrow; main.c owns the cache lifetime. */
    ctx->cache = cache;
}

int ds_prealloc_refresh_ds_state(struct ds_prealloc_ctx *ctx)
{
    /* CE reads the DS registry on every pop, so there is no cached DS
     * state to refresh and no refill worker to wake. */
    return (ctx != NULL) ? 0 : -1;
}

void ds_prealloc_destroy(struct ds_prealloc_ctx *ctx)
{
    free(ctx);
}

/* GC-enqueue the DS files a failed batch managed to create (slots
 * with a captured FH; failed slots left nfs_fh_len == 0 and created
 * no durable state worth queueing).  Best-effort: the GC drainer
 * owns the actual unlinks, and a failed enqueue only delays
 * reclamation (never corrupts state).  sweep_hint carries the
 * requested geometry so the drainer probes every slot (wide layouts
 * are not stripe-dense per DS). */
static void batch_rollback_enqueue(const struct ds_prealloc_ctx *ctx,
                                   uint64_t fileid,
                                   const struct mds_ds_map_entry *entries,
                                   uint32_t n,
                                   uint32_t sweep_hint)
{
    for (uint32_t j = 0; j < n; j++) {
        if (entries[j].nfs_fh_len == 0) {
            continue;
        }
        (void)mds_cat_gc_enqueue_hint((struct mds_catalogue *)ctx->cat,
                                      NULL, fileid, entries[j].ds_id,
                                      entries[j].nfs_fh,
                                      entries[j].nfs_fh_len,
                                      sweep_hint);
    }
}

enum mds_status ds_prealloc_batch(
    struct ds_prealloc_ctx *ctx,
    const struct ds_prealloc_batch_request *req,
    struct ds_prealloc_batch_result *out)
{
    /*
     * Community-build wide pre-warm: the synchronous batch analogue
     * of ds_prealloc_pop() above.  The enterprise implementation in
     * ds_prealloc.c amortises the DS round-trips through pre-fill
     * rings; here each HPC-Shared CREATE pays its stripe_count FH
     * captures inline.  Same all-or-nothing contract: on any
     * placement or capture failure every DS file created so far is
     * GC-enqueued and the caller sees an error, never a half-built
     * layout.
     *
     * This used to be a permanent MDS_ERR_INVAL on the assumption
     * that the community build could never mark an inode HPC-Shared.
     * That assumption was wrong: the user.pnfs.hpc_shared control
     * xattr (hpc_shared_xattr_apply) has no build gate, so flagging
     * a directory made every OPEN(CREATE) inside it fail with
     * NFS4ERR_INVAL.
     */
    struct mds_ds_info *ds_list = NULL;
    struct mds_ds_map_entry *entries = NULL;
    uint32_t ds_count = 0, n;
    uint64_t stripe_unit;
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

    st = mds_cat_ds_list((struct mds_catalogue *)ctx->cat, &ds_list,
                         &ds_count);
    if (st != MDS_OK || ds_list == NULL || ds_count == 0) {
        free(ds_list);
        return MDS_ERR_NOSPC;
    }
    /* strict_unique_ds: every stripe must land on a distinct DS, so
     * the pool must be at least stripe_count wide. */
    if (req->strict_unique_ds && ds_count < req->stripe_count) {
        free(ds_list);
        return MDS_ERR_NOSPC;
    }
    if (ctx->cache != NULL) {
        ds_cache_overlay_weights(ctx->cache, ds_list, ds_count);
    }
    entries = calloc(n, sizeof(*entries));
    if (entries == NULL) {
        free(ds_list);
        return MDS_ERR_NOMEM;
    }

    /* Resolve the fileid before placement so the RR window rotates
     * per file (start = fileid % online_count), matching the
     * enterprise batch: successive wide files walk across the whole
     * ONLINE pool instead of pinning one hot set. */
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

    {
        uint32_t mc = (req->mirror_count == 0U) ? 1U : req->mirror_count;
        uint32_t sc = req->stripe_count;

        st = placement_select_rr_at2(ds_list, ds_count, &sc, mc,
                                     stripe_unit, fileid, entries);
        if (st != MDS_OK) {
            free(ds_list);
            free(entries);
            return MDS_ERR_NOSPC;
        }
        /* strict_unique_ds: refuse graceful degrade -- the caller
         * asked for a full-width unique spread and must see NOSPC
         * rather than a silently narrower layout. */
        if (req->strict_unique_ds && sc != req->stripe_count) {
            free(ds_list);
            free(entries);
            return MDS_ERR_NOSPC;
        }
    }
    free(ds_list);

    /* Parallel per-slot DS file create + FH capture (bounded
     * fork-join; see mds_proxy_ensure_ds_file_fh_batch).  Sequential
     * capture put stripe_count NFS round-trips on the OPEN(CREATE)
     * critical path and capped mdtest-style create rates in HPC dirs
     * at ~28% of the non-HPC rate.  A slot without a captured FH
     * still fails the whole batch: the wide fused CREATE persists
     * the map exactly as captured, and a stripe with an empty FH
     * would strand every I/O that lands on it.  Without a proxy
     * there is no way to capture handles at all (test fixtures) --
     * report NOSPC so the OPEN falls back to a client-visible error
     * rather than committing a broken map. */
    if (ctx->proxy == NULL) {
        free(entries);
        return MDS_ERR_NOSPC;
    }
    if (mds_proxy_ensure_ds_file_fh_batch(ctx->proxy, fileid,
                                          req->stripe_count,
                                          entries, n) != 0U) {
        /* Roll back every slot that DID capture (nfs_fh_len > 0);
         * failed slots created no durable state worth queueing. */
        batch_rollback_enqueue(ctx, fileid, entries, n,
                               MDS_GC_SWEEP_GEOM(req->stripe_count,
                                                 n / req->stripe_count));
        free(entries);
        return MDS_ERR_NOSPC;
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
    /* Synthetic FH generation is a benchmark hook in enterprise.
     * The community pop already captures real FHs synchronously
     * via the proxy, so this entry point is a no-op. */
    (void)ctx;
    (void)enabled;
}

/* v8: no-op in the stub build (no prestage ring here).  Real prestage +
 * synth generation lives in ds_prealloc.c (ENABLE_DS_PREALLOC=ON). */
void ds_prealloc_set_synth_owner(struct ds_prealloc_ctx *ctx, bool enabled)
{
    (void)ctx;
    (void)enabled;
}
