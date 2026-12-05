/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * catalogue_dispatch.c -- Vtable dispatch for mds_cat_* / mds_coord_*.
 *
 * Each public catalogue operation dispatches through the authority
 * or coordination vtable populated at catalogue open time.  This
 * file contains no backend-specific logic.
 */

#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <time.h>

#include "mds_catalogue.h"
#include "mds_coordination.h"
#include "mds_cluster.h"
#include "catalogue_internal.h"
#include "commit_queue.h"
#include "migration.h"
#include "mds_op_metrics.h"

/* -----------------------------------------------------------------------
 * Catalogue-op latency instrumentation
 *
 * CAT_TIMED wraps every vtable invocation: when observability is
 * enabled, it stamps the monotonic clock, enters the CATALOGUE
 * phase for the duration of the call, then records both the per-
 * cat-op histogram and pops the phase.  When disabled (build-time
 * or runtime), the macro falls through to a bare call to `expr`
 * with no clock reads, no phase tracker work, and no atomic adds.
 *
 * Reading the clock costs ~25 ns on modern x86 (vDSO TSC); the two
 * relaxed atomic adds for the histogram + sum/count are ~10 ns.
 * Negligible against a typical RonDB round-trip of 100-300 us, but
 * the kill-switch lets operators verify "no observability" cost
 * profiles without recompiling.
 *
 * The enabled variant is a GNU statement expression so `expr` is
 * evaluated exactly once and its status returned as the macro's
 * value.  `__extension__` declares that intent to the compiler and
 * keeps the build clean under -Wpedantic (gcc) and
 * -Wgnu-statement-expression-from-macro-expansion (clang).
 * ----------------------------------------------------------------------- */
#if MDS_OP_METRICS_BUILD_ENABLED

static inline uint64_t cat_now_ns(void)
{
    struct timespec ts;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

#define CAT_TIMED(catop, expr) __extension__ ({                    \
    enum mds_status _cat_st;                                       \
    if (__builtin_expect(mds_op_metrics_enabled(), 1)) {           \
        uint64_t _cat_a = cat_now_ns();                            \
        mds_phase_enter(MDS_PHASE_CATALOGUE);                      \
        _cat_st = (expr);                                          \
        mds_phase_leave();                                         \
        mds_cat_op_observe((catop), cat_now_ns() - _cat_a);        \
    } else {                                                       \
        _cat_st = (expr);                                          \
    }                                                              \
    _cat_st;                                                       \
})

#else  /* !MDS_OP_METRICS_BUILD_ENABLED */

#define CAT_TIMED(catop, expr) ((void)(catop), (expr))

#endif

/* -----------------------------------------------------------------------
 * Lifecycle
 * ----------------------------------------------------------------------- */

/* mds_catalogue_open lives in catalogue_factory.c. */

void mds_catalogue_close(struct mds_catalogue *cat)
{
    if (cat == NULL) {
        return;
    }
    if (cat->ops != NULL && cat->ops->close != NULL) {
        cat->ops->close(cat);
    }
    free(cat);
}

/* -----------------------------------------------------------------------
 * Process-wide shutdown hooks
 *
 * A bounded table of backend hooks, filled by backend constructors
 * (mds_catalogue_register_process_shutdown) and drained once by
 * mds_catalogue_process_shutdown.  The table is copied and emptied
 * under the lock and the hooks run outside it, so a hook may take its
 * own locks or block (joining a thread) without holding this one.
 * ----------------------------------------------------------------------- */

#define CAT_SHUTDOWN_HOOKS_MAX 8U

static pthread_mutex_t g_shutdown_lock = PTHREAD_MUTEX_INITIALIZER;
static void (*g_shutdown_hooks[CAT_SHUTDOWN_HOOKS_MAX])(void);
static unsigned g_shutdown_hook_count;

enum mds_status mds_catalogue_register_process_shutdown(void (*hook)(void))
{
    enum mds_status st = MDS_OK;
    unsigned i;

    if (hook == NULL) {
        return MDS_ERR_INVAL;
    }
    (void)pthread_mutex_lock(&g_shutdown_lock);
    for (i = 0; i < g_shutdown_hook_count; i++) {
        if (g_shutdown_hooks[i] == hook) {
            (void)pthread_mutex_unlock(&g_shutdown_lock);
            return MDS_OK;
        }
    }
    if (g_shutdown_hook_count >= CAT_SHUTDOWN_HOOKS_MAX) {
        st = MDS_ERR_NOSPC;
    } else {
        g_shutdown_hooks[g_shutdown_hook_count++] = hook;
    }
    (void)pthread_mutex_unlock(&g_shutdown_lock);
    return st;
}

void mds_catalogue_process_shutdown(void)
{
    void (*hooks[CAT_SHUTDOWN_HOOKS_MAX])(void);
    unsigned n;
    unsigned i;

    (void)pthread_mutex_lock(&g_shutdown_lock);
    n = g_shutdown_hook_count;
    for (i = 0; i < n; i++) {
        hooks[i] = g_shutdown_hooks[i];
    }
    g_shutdown_hook_count = 0;
    (void)pthread_mutex_unlock(&g_shutdown_lock);

    /* Reverse registration order, outside the lock. */
    while (n > 0) {
        n--;
        hooks[n]();
    }
}

void *mds_catalogue_backend_handle(const struct mds_catalogue *cat)
{
    if (cat == NULL || cat->ops == NULL ||
        cat->ops->backend_handle == NULL) {
        return NULL;
    }
    return cat->ops->backend_handle(cat);
}

enum mds_status mds_catalogue_bootstrap(struct mds_catalogue *cat)
{
    if (cat == NULL || cat->ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->ops->bootstrap == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->ops->bootstrap(cat);
}

bool mds_catalogue_bootstrap_supported(const struct mds_catalogue *cat)
{
    return cat != NULL && cat->ops != NULL &&
           cat->ops->bootstrap != NULL;
}

/* Changefeed / catalog-image feed lifecycle: argument validation
 * (INVAL), then slot presence (NOSUPPORT), then the slot's own status
 * untouched (C4). */
enum mds_status mds_catalogue_image_feed_start(struct mds_catalogue *cat,
                                               struct catalog_image *image,
                                               uint32_t self_mds_id,
                                               uint32_t poll_interval_ms)
{
    if (cat == NULL || image == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->ops == NULL || cat->ops->image_feed_start == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->ops->image_feed_start(cat, image, self_mds_id,
                                      poll_interval_ms);
}

enum mds_status mds_catalogue_image_feed_stop(struct mds_catalogue *cat)
{
    if (cat == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->ops == NULL || cat->ops->image_feed_stop == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    cat->ops->image_feed_stop(cat);
    return MDS_OK;
}

bool mds_catalogue_image_feed_supported(const struct mds_catalogue *cat)
{
    return cat != NULL && cat->ops != NULL &&
           cat->ops->image_feed_start != NULL &&
           cat->ops->image_feed_stop != NULL;
}

bool mds_catalogue_shared_authority(const struct mds_catalogue *cat)
{
    return cat != NULL &&
           (cat->caps & MDS_CAT_CAP_SHARED_AUTHORITY) != 0;
}

struct catalog_stats *mds_catalogue_stats(struct mds_catalogue *cat)
{
    if (cat == NULL) {
        return NULL;
    }
    return &cat->stats;
}

enum mds_catalogue_backend mds_catalogue_backend_type(
    const struct mds_catalogue *cat)
{
    /* A NULL handle is "no catalogue", never a guess at one backend:
     * every in-tree caller passes a handle that mds_catalogue_open()
     * already returned, so nothing relies on the old RONDB default. */
    if (cat == NULL) {
        return MDS_BACKEND_NONE;
    }
    return cat->backend;
}

enum mds_status mds_catalogue_probe(struct mds_catalogue *cat)
{
    if (cat == NULL || cat->ops == NULL || cat->ops->probe == NULL) {
        return MDS_ERR_INVAL;
    }
    return cat->ops->probe(cat);
}

void mds_catalogue_set_cq(struct mds_catalogue *cat,
                          struct commit_queue *cq)
{
    if (cat != NULL) {
        cat->cq = cq;
    }
}

struct commit_queue *mds_catalogue_get_cq(const struct mds_catalogue *cat)
{
    if (cat == NULL) {
        return NULL;
    }
    return cat->cq;
}

/* -----------------------------------------------------------------------
 * Transaction control (contract C6, catalogue_internal.h)
 *
 * struct mds_cat_txn is a grouping context and nothing more: begin
 * allocates it, commit and abort free it, and no backend ever joins
 * operations to it (txn_private stays NULL on every backend).  Each
 * write a caller issues with the token has already been committed by
 * the backend individually; multi-record atomicity exists only inside
 * the fused slots.  A backend must not implement anything stronger for
 * the token -- mds_catalogue.h documents this to callers.
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_txn_begin(struct mds_catalogue *cat,
                                  enum mds_cat_txn_flags flags,
                                  struct mds_cat_txn **out)
{
    struct mds_cat_txn *ct;

    if (cat == NULL || out == NULL) {
        return MDS_ERR_INVAL;
    }

    ct = calloc(1, sizeof(*ct));
    if (ct == NULL) {
        return MDS_ERR_NOMEM;
    }

    ct->cat = cat;
    ct->txn_backend = cat->backend;
    ct->flags = flags;
    ct->txn_private = NULL; /* C6: never a raw backend transaction */
    *out = ct;
    return MDS_OK;
}

enum mds_status mds_cat_txn_commit(struct mds_cat_txn *txn)
{
    if (txn == NULL) {
        return MDS_ERR_INVAL;
    }
    free(txn);
    return MDS_OK;
}

void mds_cat_txn_abort(struct mds_cat_txn *txn)
{
    free(txn);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- Namespace
 * ----------------------------------------------------------------------- */

/* Extra create-time inode flags: only the dynamic striping geometry
 * word, and only on a regular file. */
static bool create_flags_admissible(uint32_t inode_flags,
                                    enum mds_file_type type)
{
    if (inode_flags == 0U) {
        return true;
    }
    return (inode_flags & ~MDS_IFLAG_DYN_WORD_MASK) == 0U &&
           (inode_flags & MDS_IFLAG_DYN_STRIPE) != 0U &&
           type == MDS_FTYPE_REG;
}

enum mds_status mds_cat_ns_create(struct mds_catalogue *cat,
                                  struct mds_cat_txn *txn,
                                  uint64_t parent_fileid,
                                  const char *name,
                                  enum mds_file_type type,
                                  uint32_t mode,
                                  uint64_t uid, uint64_t gid,
                                  struct ds_prealloc_ctx *prealloc,
                                  struct mds_inode *out)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_NS_CREATE,
        cat->auth_ops->ns_create(cat, txn, parent_fileid, name,
                                 type, mode, uid, gid, 0U, prealloc, out));
}

enum mds_status mds_cat_ns_create_flags(struct mds_catalogue *cat,
                                        struct mds_cat_txn *txn,
                                        uint64_t parent_fileid,
                                        const char *name,
                                        enum mds_file_type type,
                                        uint32_t mode,
                                        uint64_t uid, uint64_t gid,
                                        uint32_t inode_flags,
                                        struct ds_prealloc_ctx *prealloc,
                                        struct mds_inode *out)
{
    if (cat == NULL || cat->auth_ops == NULL ||
        !create_flags_admissible(inode_flags, type)) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_NS_CREATE,
        cat->auth_ops->ns_create(cat, txn, parent_fileid, name,
                                 type, mode, uid, gid, inode_flags,
                                 prealloc, out));
}
enum mds_status mds_cat_ns_create_wide(
    struct mds_catalogue *cat,
    uint64_t parent_fileid,
    const char *name,
    const struct mds_inode *child,
    uint32_t stripe_count,
    uint64_t stripe_unit,
    uint32_t mirror_count,
    const struct mds_ds_map_entry *entries,
    bool *safe_to_discard)
{
    if (safe_to_discard != NULL) {
        *safe_to_discard = false;
    }
    if (cat == NULL || cat->auth_ops == NULL ||
        cat->auth_ops->ns_create_wide == NULL || name == NULL ||
        child == NULL || entries == NULL || safe_to_discard == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_NS_CREATE,
        cat->auth_ops->ns_create_wide(cat, parent_fileid, name, child,
                                      stripe_count, stripe_unit, mirror_count,
                                      entries, safe_to_discard));
}

enum mds_status mds_cat_ns_create_with_layout(
    struct mds_catalogue *cat,
    uint64_t parent_fileid, const char *name,
    enum mds_file_type type,
    uint32_t mode, uint64_t uid, uint64_t gid,
    uint32_t inode_flags,
    struct ds_prealloc_ctx *prealloc,
    struct mds_inode *out,
    uint64_t layout_clientid, uint32_t layout_iomode,
    uint64_t layout_offset, uint64_t layout_length,
    const struct nfs4_stateid *layout_stateid,
    uint32_t layout_mds_id,
    bool *layout_ok,
    struct mds_ds_map_entry *layout_entry_out,
    uint64_t *layout_pop_stripe_unit_out)
{
    /* Every out-param is in its documented "nothing happened" state
     * before any early return, so callers never read stale data. */
    if (layout_ok != NULL) {
        *layout_ok = false;
    }
    if (layout_entry_out != NULL) {
        memset(layout_entry_out, 0, sizeof(*layout_entry_out));
    }
    if (layout_pop_stripe_unit_out != NULL) {
        *layout_pop_stripe_unit_out = 0;
    }
    if (cat == NULL || cat->auth_ops == NULL || name == NULL ||
        out == NULL || !create_flags_admissible(inode_flags, type)) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ns_create_with_layout == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_NS_CREATE,
        cat->auth_ops->ns_create_with_layout(
            cat, parent_fileid, name, type, mode, uid, gid, inode_flags,
            prealloc, out,
            layout_clientid, layout_iomode,
            layout_offset, layout_length,
            layout_stateid, layout_mds_id,
            layout_ok, layout_entry_out,
            layout_pop_stripe_unit_out));
}

bool mds_cat_ns_create_with_layout_supported(
    const struct mds_catalogue *cat)
{
    return cat != NULL && cat->auth_ops != NULL &&
           cat->auth_ops->ns_create_with_layout != NULL;
}

enum mds_status mds_cat_ns_remove(struct mds_catalogue *cat,
                                  struct mds_cat_txn *txn,
                                  uint64_t parent_fileid,
                                  const char *name)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_NS_REMOVE,
        cat->auth_ops->ns_remove(cat, txn, parent_fileid, name));
}

enum mds_status mds_cat_ns_remove_known(struct mds_catalogue *cat,
                                        struct mds_cat_txn *txn,
                                        uint64_t parent_fileid,
                                        const char *name,
                                        const struct mds_inode *child,
                                        uint32_t stripe_count)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ns_remove_known != NULL && child != NULL) {
        return CAT_TIMED(MDS_CATOP_NS_REMOVE,
            cat->auth_ops->ns_remove_known(cat, txn, parent_fileid,
                                           name, child, stripe_count));
    }
    return CAT_TIMED(MDS_CATOP_NS_REMOVE,
        cat->auth_ops->ns_remove(cat, txn, parent_fileid, name));
}

enum mds_status mds_cat_ns_remove_known_gc(struct mds_catalogue *cat,
                                           struct mds_cat_txn *txn,
                                           uint64_t parent_fileid,
                                           const char *name,
                                           const struct mds_inode *child,
                                           uint32_t stripe_count,
                                           const struct mds_ds_map_entry *gc_entries,
                                           uint32_t gc_entry_count,
                                           uint32_t gc_sweep_hint,
                                           bool *gc_folded)
{
    if (gc_folded != NULL) {
        *gc_folded = false;
    }
    if (cat == NULL || cat->auth_ops == NULL || child == NULL ||
        gc_folded == NULL ||
        (gc_entry_count > 0 && gc_entries == NULL)) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ns_remove_known_gc == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_NS_REMOVE,
        cat->auth_ops->ns_remove_known_gc(cat, txn, parent_fileid,
                                          name, child, stripe_count,
                                          gc_entries, gc_entry_count,
                                          gc_sweep_hint,
                                          gc_folded));
}

enum mds_status mds_cat_ns_parent_touch(struct mds_catalogue *cat,
                                        uint64_t fileid,
                                        uint64_t change_delta,
                                        struct timespec stamp)
{
    if (cat == NULL || cat->auth_ops == NULL || change_delta == 0) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ns_parent_touch == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ns_parent_touch(cat, NULL, fileid,
                                          change_delta, stamp);
}

bool mds_cat_ns_parent_touch_supported(const struct mds_catalogue *cat)
{
    return cat != NULL && cat->auth_ops != NULL &&
           cat->auth_ops->ns_parent_touch != NULL;
}

enum mds_status mds_cat_ns_rename(struct mds_catalogue *cat,
                                  struct mds_cat_txn *txn,
                                  uint64_t src_parent,
                                  const char *src_name,
                                  uint64_t dst_parent,
                                  const char *dst_name)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_NS_RENAME,
        cat->auth_ops->ns_rename(cat, txn, src_parent, src_name,
                                 dst_parent, dst_name));
}

enum mds_status mds_cat_ns_rename_flags(struct mds_catalogue *cat,
                                        struct mds_cat_txn *txn,
                                        uint64_t src_parent,
                                        const char *src_name,
                                        uint64_t dst_parent,
                                        const char *dst_name,
                                        uint32_t ns_flags)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ns_rename_flags != NULL) {
        return CAT_TIMED(MDS_CATOP_NS_RENAME,
            cat->auth_ops->ns_rename_flags(cat, txn, src_parent, src_name,
                                           dst_parent, dst_name,
                                           ns_flags));
    }
    if (ns_flags == 0U) {
        return CAT_TIMED(MDS_CATOP_NS_RENAME,
            cat->auth_ops->ns_rename(cat, txn, src_parent, src_name,
                                     dst_parent, dst_name));
    }
    return MDS_ERR_NOSUPPORT;
}

enum mds_status mds_cat_ns_link(struct mds_catalogue *cat,
                                struct mds_cat_txn *txn,
                                uint64_t parent_fileid,
                                const char *name,
                                uint64_t target_fileid)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_NS_LINK,
        cat->auth_ops->ns_link(cat, txn, parent_fileid, name,
                               target_fileid));
}

enum mds_status mds_cat_ns_lookup(struct mds_catalogue *cat,
                                  uint64_t parent_fileid,
                                  const char *name,
                                  struct mds_inode *child)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_NS_LOOKUP,
        cat->auth_ops->ns_lookup(cat, parent_fileid, name, child));
}

enum mds_status mds_cat_ns_getattr(struct mds_catalogue *cat,
                                   uint64_t fileid,
                                   struct mds_inode *inode)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_NS_GETATTR,
        cat->auth_ops->ns_getattr(cat, fileid, inode));
}

enum mds_status mds_cat_ns_setattr(struct mds_catalogue *cat,
                                   struct mds_cat_txn *txn,
                                   uint64_t fileid,
                                   const struct mds_inode *attrs,
                                   uint32_t mask)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_NS_SETATTR,
        cat->auth_ops->ns_setattr(cat, txn, fileid, attrs, mask));
}

/* -----------------------------------------------------------------------
 * READDIR cookie contract guard
 *
 * struct mds_cat_dirent.cookie must never be 0, 1 or 2 (mds_catalogue.h):
 * a producer that delivered one would put a reserved cookie on the wire.
 * Wherever assert() is live (every build unless ENABLE_RELEASE_ASSERTS is
 * OFF) the dispatcher interposes on the readdir callbacks and, on the
 * first offending entry, stops the scan without delivering it and
 * returns MDS_ERR_INVAL.  MDS_ERR_INVAL was chosen over assert(): a
 * producer bug in one directory must not take the daemon down, and the
 * outcome is unit-testable.  With NDEBUG defined the guard compiles
 * away and the caller's callback is handed to the backend directly.
 * ----------------------------------------------------------------------- */

#ifndef NDEBUG
#define CAT_COOKIE_GUARD 1
#else
#define CAT_COOKIE_GUARD 0
#endif

/** Smallest cookie a producer may assign (0, 1, 2 are reserved). */
#define MDS_READDIR_COOKIE_MIN 3U

#if CAT_COOKIE_GUARD
struct readdir_cookie_guard {
    mds_readdir_cb       cb;       /**< Caller's callback (plain form). */
    mds_readdir_plus_cb  plus_cb;  /**< Caller's callback (plus form). */
    void                *ctx;
    enum mds_status      status;   /**< MDS_OK or MDS_ERR_INVAL. */
};

static int readdir_cookie_guard_cb(const struct mds_cat_dirent *entry,
                                   void *arg)
{
    struct readdir_cookie_guard *g = arg;

    if (entry != NULL && entry->cookie < MDS_READDIR_COOKIE_MIN) {
        g->status = MDS_ERR_INVAL;
        return 1; /* stop: never deliver a reserved cookie */
    }
    return g->cb(entry, g->ctx);
}

static int readdir_plus_cookie_guard_cb(const struct mds_cat_dirent *entry,
                                        const struct mds_inode *inode,
                                        bool inode_valid, void *arg)
{
    struct readdir_cookie_guard *g = arg;

    if (entry != NULL && entry->cookie < MDS_READDIR_COOKIE_MIN) {
        g->status = MDS_ERR_INVAL;
        return 1; /* stop: never deliver a reserved cookie */
    }
    return g->plus_cb(entry, inode, inode_valid, g->ctx);
}
#endif /* CAT_COOKIE_GUARD */

enum mds_status mds_cat_ns_readdir(struct mds_catalogue *cat,
                                   uint64_t parent_fileid,
                                   const char *start_after,
                                   uint32_t max_entries,
                                   struct mds_cat_txn *txn,
                                   mds_readdir_cb cb, void *ctx)
{
    if (cat == NULL || cat->auth_ops == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }
#if CAT_COOKIE_GUARD
    {
        struct readdir_cookie_guard g = {
            .cb = cb, .plus_cb = NULL, .ctx = ctx, .status = MDS_OK,
        };
        enum mds_status st = CAT_TIMED(MDS_CATOP_NS_READDIR,
            cat->auth_ops->ns_readdir(cat, parent_fileid, start_after,
                                      max_entries, txn,
                                      readdir_cookie_guard_cb, &g));
        return (st != MDS_OK) ? st : g.status;
    }
#else
    return CAT_TIMED(MDS_CATOP_NS_READDIR,
        cat->auth_ops->ns_readdir(cat, parent_fileid, start_after,
                                  max_entries, txn, cb, ctx));
#endif
}

enum mds_status mds_cat_ns_dirent_name_for_child(
    struct mds_catalogue *cat,
    uint64_t parent_fileid,
    uint64_t child_fileid,
    char *name_out,
    size_t name_out_len)
{
    if (cat == NULL || cat->auth_ops == NULL ||
        name_out == NULL || name_out_len == 0) {
        return MDS_ERR_INVAL;
    }
    /* Absent slot is NOSUPPORT (C4/C5), not NOTFOUND: NOTFOUND is the
     * slot's own answer for a child that is not in the directory, and
     * the cookie-resume fallback below treats it as a stale cookie. */
    if (cat->auth_ops->dirent_name_for_child == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->dirent_name_for_child(
        cat, parent_fileid, child_fileid, name_out, name_out_len);
}

/* -----------------------------------------------------------------------
 * Readdir_plus dispatch with null-safe fallback.
 *
 * Backends that do not implement ns_readdir_plus natively still get a
 * working fused-signature entry point: the fallback drives ns_readdir
 * and issues one ns_getattr per dirent, delivering both through the
 * caller's mds_readdir_plus_cb.  The caller therefore never has to
 * branch on backend capability.
 *
 * The fallback reports each entry's inode availability via the
 * `inode_valid` flag: MDS_OK => true; MDS_ERR_NOTFOUND => false
 * (dangling dirent, matching the native-path race semantics); any
 * other catalogue error propagates out via cb_status and stops the
 * scan early with that status.
 * ----------------------------------------------------------------------- */

struct ns_readdir_plus_fallback_ctx {
    struct mds_catalogue *cat;
    mds_readdir_plus_cb   caller_cb;
    void                 *caller_ctx;
    enum mds_status       last_status;
};

static int ns_readdir_plus_fallback_cb(const struct mds_cat_dirent *entry,
                                       void *arg)
{
    struct ns_readdir_plus_fallback_ctx *fctx = arg;
    struct mds_inode inode;
    enum mds_status gst;
    bool valid;
    int cb_rc;

    if (entry == NULL) { return 0; }

#if CAT_COOKIE_GUARD
    /* The entry (and its cookie) is passed through from the backend's
     * ns_readdir unchanged; guard it here exactly like the fast paths. */
    if (entry->cookie < MDS_READDIR_COOKIE_MIN) {
        fctx->last_status = MDS_ERR_INVAL;
        return 1; /* stop scan */
    }
#endif

    gst = fctx->cat->auth_ops->ns_getattr(fctx->cat, entry->fileid,
                                          &inode);
    if (gst == MDS_OK) {
        valid = true;
    } else if (gst == MDS_ERR_NOTFOUND) {
        memset(&inode, 0, sizeof(inode));
        valid = false;
    } else {
        fctx->last_status = gst;
        return 1; /* stop scan */
    }

    cb_rc = fctx->caller_cb(entry, valid ? &inode : NULL,
                            valid, fctx->caller_ctx);
    return cb_rc;
}

enum mds_status mds_cat_ns_readdir_plus(struct mds_catalogue *cat,
                                        uint64_t parent_fileid,
                                        const char *start_after,
                                        uint32_t max_entries,
                                        struct mds_cat_txn *txn,
                                        mds_readdir_plus_cb cb,
                                        void *ctx)
{
    struct ns_readdir_plus_fallback_ctx fctx;
    enum mds_status st;

    if (cat == NULL || cat->auth_ops == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }

    /* Fast path: backend implements the fused op. */
    if (cat->auth_ops->ns_readdir_plus != NULL) {
#if CAT_COOKIE_GUARD
        struct readdir_cookie_guard g = {
            .cb = NULL, .plus_cb = cb, .ctx = ctx, .status = MDS_OK,
        };
        st = CAT_TIMED(MDS_CATOP_NS_READDIR_PLUS,
            cat->auth_ops->ns_readdir_plus(cat, parent_fileid,
                                           start_after, max_entries,
                                           txn,
                                           readdir_plus_cookie_guard_cb,
                                           &g));
        return (st != MDS_OK) ? st : g.status;
#else
        return CAT_TIMED(MDS_CATOP_NS_READDIR_PLUS,
            cat->auth_ops->ns_readdir_plus(cat, parent_fileid,
                                           start_after, max_entries,
                                           txn, cb, ctx));
#endif
    }

    /* Fallback: ns_readdir + ns_getattr per entry.  The fallback
     * callback applies the cookie guard itself. */
    fctx.cat         = cat;
    fctx.caller_cb   = cb;
    fctx.caller_ctx  = ctx;
    fctx.last_status = MDS_OK;

    st = cat->auth_ops->ns_readdir(cat, parent_fileid, start_after,
                                   max_entries, txn,
                                   ns_readdir_plus_fallback_cb,
                                   &fctx);
    if (st != MDS_OK) {
        return st;
    }
    return fctx.last_status;
}

enum mds_status mds_cat_ns_readdir_plus_from_cookie(
    struct mds_catalogue *cat,
    uint64_t parent_fileid,
    uint64_t cookie,
    uint32_t max_entries,
    struct mds_cat_txn *txn,
    mds_readdir_plus_cb cb,
    void *ctx)
{
    char start_name[MDS_MAX_NAME + 1];
    const char *start_after = NULL;
    enum mds_status st;

    if (cat == NULL || cat->auth_ops == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }

    /* Fast path: indexed range scan resumed by cookie.  O(log N +
     * page) per page and inherently safe across a deleted cookie (the
     * resume is a strict cookie > @cookie range). */
    if (cat->auth_ops->ns_readdir_plus_from != NULL) {
#if CAT_COOKIE_GUARD
        struct readdir_cookie_guard g = {
            .cb = NULL, .plus_cb = cb, .ctx = ctx, .status = MDS_OK,
        };
        st = CAT_TIMED(MDS_CATOP_NS_READDIR_PLUS,
            cat->auth_ops->ns_readdir_plus_from(
                cat, parent_fileid, cookie, max_entries, txn,
                readdir_plus_cookie_guard_cb, &g));
        return (st != MDS_OK) ? st : g.status;
#else
        return CAT_TIMED(MDS_CATOP_NS_READDIR_PLUS,
            cat->auth_ops->ns_readdir_plus_from(cat, parent_fileid,
                                                cookie, max_entries,
                                                txn, cb, ctx));
#endif
    }

    /* Fallback: translate the cookie back to a name and resume in name
     * order via the existing readdir_plus path (which carries its own
     * cookie guard).  Valid only while the backend assigns cookie =
     * child fileid, i.e. for every in-tree backend without the cursor
     * slot today.  A backend with neither slot cannot resume at all:
     * that is MDS_ERR_NOSUPPORT from the name lookup and propagates
     * unchanged -- converting it to MDS_OK would silently end every
     * directory listing at its second page. */
    if (cookie != 0) {
        st = mds_cat_ns_dirent_name_for_child(cat, parent_fileid, cookie,
                                              start_name,
                                              sizeof(start_name));
        if (st == MDS_ERR_NOTFOUND) {
            /* Stale cookie: the entry was removed between pages.  The
             * name-order resume cannot recover a start point, so report
             * a drained page (matches the pre-cursor behaviour). */
            return MDS_OK;
        }
        if (st != MDS_OK) {
            return st;
        }
        start_after = start_name;
    }

    return mds_cat_ns_readdir_plus(cat, parent_fileid, start_after,
                                   max_entries, txn, cb, ctx);
}

enum mds_status mds_cat_resolve_path(struct mds_catalogue *cat,
                                     const char *path,
                                     uint64_t *out_fileid)
{
    char buf[MDS_MAX_PATH];
    uint64_t cur_fileid = MDS_FILEID_ROOT;
    char *saveptr = NULL;
    /* cppcheck-suppress constVariablePointer ; strtok_r yields non-const */
    char *tok;
    size_t plen;

    if (cat == NULL || path == NULL || out_fileid == NULL) {
        return MDS_ERR_INVAL;
    }
    if (path[0] != '/') {
        return MDS_ERR_INVAL;
    }
    if (path[1] == '\0') {
        *out_fileid = MDS_FILEID_ROOT;
        return MDS_OK;
    }

    plen = strlen(path);
    if (plen >= sizeof(buf)) {
        return MDS_ERR_INVAL;
    }
    memcpy(buf, path, plen + 1);

    /* cppcheck-suppress constVariablePointer */
    tok = strtok_r(buf + 1, "/", &saveptr);
    while (tok != NULL) {
        struct mds_inode child;
        enum mds_status st;

        st = mds_cat_ns_lookup(cat, cur_fileid, tok, &child);
        if (st != MDS_OK) {
            return st;
        }
        cur_fileid = child.fileid;
        tok = strtok_r(NULL, "/", &saveptr);
    }

    *out_fileid = cur_fileid;
    return MDS_OK;
}

enum mds_status mds_cat_ns_nlink_adjust(struct mds_catalogue *cat,
                                        uint64_t fileid, int32_t delta)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_NS_NLINK_ADJUST,
        cat->auth_ops->ns_nlink_adjust(cat, fileid, delta));
}

enum mds_status mds_cat_alloc_fileid(struct mds_catalogue *cat,
                                     struct mds_cat_txn *txn,
                                     uint64_t *fileid)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_ALLOC_FILEID,
        cat->auth_ops->alloc_fileid(cat, txn, fileid));
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- Low-level inode/dirent ops
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_dirent_get(struct mds_catalogue *cat,
                                   uint64_t parent_fileid,
                                   const char *name,
                                   uint64_t *child_fileid,
                                   uint8_t *child_type)
{
    /* Implemented via ns_lookup + discard inode, or direct shim.
     * For RonDB: call rondb_shim_dirent_get directly. */
    struct mds_inode child;
    enum mds_status st;

    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    st = cat->auth_ops->ns_lookup(cat, parent_fileid, name, &child);
    if (st != MDS_OK) { return st; }
    if (child_fileid != NULL) { *child_fileid = child.fileid; }
    if (child_type != NULL) { *child_type = (uint8_t)child.type; }
    return MDS_OK;
}

enum mds_status mds_cat_dirent_put(struct mds_catalogue *cat,
                                   struct mds_cat_txn *txn,
                                   uint64_t parent_fileid,
                                   const char *name,
                                   uint64_t child_fileid,
                                   uint8_t child_type)
{
    if (cat == NULL || cat->auth_ops == NULL ||
        cat->auth_ops->dirent_put == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_DIRENT_PUT,
        cat->auth_ops->dirent_put(cat, txn, parent_fileid, name,
                                  child_fileid, child_type));
}

enum mds_status mds_cat_dirent_insert(struct mds_catalogue *cat,
                                      struct mds_cat_txn *txn,
                                      uint64_t parent_fileid,
                                      const char *name,
                                      uint64_t child_fileid,
                                      uint8_t child_type)
{
    if (cat == NULL || cat->auth_ops == NULL ||
        cat->auth_ops->dirent_insert == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_DIRENT_PUT,
        cat->auth_ops->dirent_insert(cat, txn, parent_fileid, name,
                                     child_fileid, child_type));
}

enum mds_status mds_cat_dirent_del(struct mds_catalogue *cat,
                                   struct mds_cat_txn *txn,
                                   uint64_t parent_fileid,
                                   const char *name)
{
    if (cat == NULL || cat->auth_ops == NULL ||
        cat->auth_ops->dirent_del == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_DIRENT_DEL,
        cat->auth_ops->dirent_del(cat, txn, parent_fileid, name));
}

/** Readdir callback for mds_cat_dir_is_empty: stop on first entry. */
struct dir_empty_ctx {
    bool found;
};

static int dir_empty_cb(const struct mds_cat_dirent *entry, void *arg)
{
    struct dir_empty_ctx *ctx = arg;

    (void)entry;
    ctx->found = true;
    return 1; /* Stop iteration -- at least one entry exists. */
}

enum mds_status mds_cat_dir_is_empty(struct mds_catalogue *cat,
                                     uint64_t parent_fileid,
                                     bool *empty)
{
    struct dir_empty_ctx ctx = { false };
    enum mds_status st;

    if (cat == NULL || cat->auth_ops == NULL || empty == NULL) {
        return MDS_ERR_INVAL;
    }

    st = cat->auth_ops->ns_readdir(cat, parent_fileid, NULL, 1, NULL,
                                   dir_empty_cb, &ctx);
    /* readdir returns MDS_OK even if the dir is empty (0 entries),
     * and the RonDB backend also returns MDS_OK when the callback
     * stops iteration early, so st != MDS_OK is a genuine backend
     * failure.  Propagate it: treating e.g. an NDB timeout as "empty"
     * would let RENAME overwrite a non-empty directory. */
    if (st != MDS_OK) {
        return st;
    }
    *empty = !ctx.found;
    return MDS_OK;
}

/* cppcheck-suppress constParameterPointer */
enum mds_status mds_cat_inode_del(struct mds_catalogue *cat,
                                  struct mds_cat_txn *txn,
                                  uint64_t fileid)
{
    if (cat == NULL || cat->auth_ops == NULL ||
        cat->auth_ops->inode_del == NULL) {
        return MDS_ERR_INVAL;
    }
    return CAT_TIMED(MDS_CATOP_INODE_DEL,
        cat->auth_ops->inode_del(cat, txn, fileid));
}

enum mds_status mds_cat_inode_put(struct mds_catalogue *cat,
                                  struct mds_cat_txn *txn,
                                  const struct mds_inode *inode)
{
    if (cat == NULL || cat->auth_ops == NULL || inode == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->inode_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_INODE_PUT,
        cat->auth_ops->inode_put(cat, txn, inode));
}

enum mds_status mds_cat_sync(struct mds_catalogue *cat)
{
    (void)cat;
    return MDS_OK; /* RonDB: all writes are immediately durable. */
}

/* -----------------------------------------------------------------------
 * Catalogue-native subtree DFS iterator
 *
 * Catalogue-native DFS subtree iterator.  Builds a
 * mig_inode_chunk for each inode via catalogue ops.
 * ----------------------------------------------------------------------- */

/** Readdir collector: accumulates dirents into a dynamic array. */
struct cat_iter_dirent_ctx {
    struct mig_dirent *entries;
    uint32_t count;
    uint32_t capacity;
};

static int cat_iter_collect_dirent(const struct mds_cat_dirent *entry,
                                   void *arg)
{
    struct cat_iter_dirent_ctx *ctx = arg;

    if (ctx->count >= ctx->capacity) {
        uint32_t new_cap = ctx->capacity == 0 ? 16 : ctx->capacity * 2;
        struct mig_dirent *tmp = realloc(ctx->entries,
                                         (size_t)new_cap * sizeof(*tmp));
        if (tmp == NULL) {
            return -1;
        }
        ctx->entries = tmp;
        ctx->capacity = new_cap;
    }

    struct mig_dirent *d = &ctx->entries[ctx->count];
    d->child_fileid = entry->fileid;
    d->type = entry->type;
    d->name_len = (uint16_t)strlen(entry->name);
    memcpy(d->name, entry->name, d->name_len + 1);
    ctx->count++;
    return 0;
}

/** Xattr name collector for subtree iteration. */
struct cat_iter_xattr_ctx {
    char   (*names)[256];
    uint32_t count;
    uint32_t capacity;
};

static int cat_iter_collect_xattr_name(const char *name, size_t name_len,
                                       void *arg)
{
    struct cat_iter_xattr_ctx *ctx = arg;

    if (ctx->count >= ctx->capacity) {
        uint32_t new_cap = ctx->capacity == 0 ? 8 : ctx->capacity * 2;
        void *tmp = realloc(ctx->names, (size_t)new_cap * 256);
        if (tmp == NULL) {
            return -1;
        }
        ctx->names = tmp;
        ctx->capacity = new_cap;
    }
    size_t clen = name_len < 255 ? name_len : 255;
    memcpy(ctx->names[ctx->count], name, clen);
    ctx->names[ctx->count][clen] = '\0';
    ctx->count++;
    return 0;
}

/**
 * Maximum DFS recursion depth.  Each frame carries large per-frame
 * allocations (dirent + xattr collections), so unbounded recursion on
 * a pathologically deep directory tree would exhaust the stack.
 */
#define CAT_SUBTREE_MAX_DEPTH 256

/**
 * Recursive DFS helper -- catalogue-native.
 */
/* NOLINTNEXTLINE(readability-function-cognitive-complexity) */
static enum mds_status cat_subtree_dfs(struct mds_catalogue *cat,
                                       uint64_t fileid,
                                       uint32_t depth,
                                       mds_cat_subtree_iter_cb cb,
                                       void *arg)
{
    struct mig_inode_chunk chunk;
    struct cat_iter_dirent_ctx dc;
    struct cat_iter_xattr_ctx xc;
    enum mds_status st;

    if (depth > CAT_SUBTREE_MAX_DEPTH) {
        return MDS_ERR_INVAL;
    }

    memset(&chunk, 0, sizeof(chunk));
    memset(&dc, 0, sizeof(dc));
    memset(&xc, 0, sizeof(xc));

    /* 1. Read inode. */
    chunk.fileid = fileid;
    st = mds_cat_ns_getattr(cat, fileid, &chunk.inode);
    if (st != MDS_OK) {
        return st;
    }
    chunk.inode.fileid = fileid;

    /* 2. Collect dirents (directories only). */
    if (chunk.inode.type == MDS_FTYPE_DIR) {
        st = mds_cat_ns_readdir(cat, fileid, NULL, 0, NULL,
                                cat_iter_collect_dirent, &dc);
        if (st != MDS_OK) {
            goto out_free;
        }
    }
    chunk.dirent_count = dc.count;
    chunk.dirents = dc.entries;

    /* 3. Read stripe map (regular files only). */
    chunk.has_stripe_map = 0;
    if (chunk.inode.type == MDS_FTYPE_REG) {
        uint32_t sc = 0, mc = 0;
        uint64_t su = 0;
        struct mds_ds_map_entry *sm_entries = NULL;

        st = mds_cat_stripe_map_get(cat, fileid,
                                    &sc, &su, &mc, &sm_entries);
        if (st == MDS_OK && sc > 0) {
            chunk.has_stripe_map = 1;
            chunk.stripe_map.stripe_count = sc;
            chunk.stripe_map.stripe_unit = su;
            chunk.stripe_map.mirror_count = mc;
            chunk.stripe_map.entries = sm_entries;
        } else if (st != MDS_OK && st != MDS_ERR_NOTFOUND) {
            goto out_free;
        }
    }

    /* 3.5. Read inline data (inline regular files only). */
    chunk.has_inline_data = 0;
    if (chunk.inode.type == MDS_FTYPE_REG &&
        (chunk.inode.flags & MDS_IFLAG_INLINE)) {
        uint8_t inline_tmp[MDS_INLINE_DATA_MAX];
        uint32_t inline_len = 0;

        st = mds_cat_inline_get(cat, fileid,
                                inline_tmp, sizeof(inline_tmp),
                                &inline_len);
        if (st == MDS_OK) {
            chunk.inline_data = malloc(inline_len);
            if (chunk.inline_data == NULL) {
                st = MDS_ERR_NOMEM;
                goto out_free;
            }
            memcpy(chunk.inline_data, inline_tmp, inline_len);
            chunk.inline_data_len = inline_len;
            chunk.has_inline_data = 1;
        } else if (st != MDS_ERR_NOTFOUND) {
            goto out_free;
        }
    }

    /* 4. Collect xattr names, then read each value. */
    st = mds_cat_xattr_list(cat, fileid,
                            cat_iter_collect_xattr_name, &xc);
    if (st != MDS_OK) {
        goto out_free;
    }

    if (xc.count > 0) {
        chunk.xattrs = calloc(xc.count, sizeof(*chunk.xattrs));
        if (chunk.xattrs == NULL) {
            st = MDS_ERR_NOMEM;
            goto out_free;
        }
        chunk.xattr_count = xc.count;

        for (uint32_t i = 0; i < xc.count; i++) {
            size_t nlen = strlen(xc.names[i]);
            chunk.xattrs[i].name_len = (uint16_t)nlen;
            memcpy(chunk.xattrs[i].name, xc.names[i], nlen + 1);

            st = mds_cat_xattr_get(cat, fileid, xc.names[i],
                                   &chunk.xattrs[i].value,
                                   &chunk.xattrs[i].val_len);
            if (st != MDS_OK) {
                goto out_free;
            }
        }
    }

    /* 5. Invoke callback. */
    if (cb(&chunk, arg) != 0) {
        st = MDS_OK; /* Early stop is not an error. */
        goto out_free;
    }

    /* 6. Recurse into all children. */
    for (uint32_t i = 0; i < dc.count; i++) {
        st = cat_subtree_dfs(cat, dc.entries[i].child_fileid,
                             depth + 1, cb, arg);
        if (st != MDS_OK) {
            goto out_free;
        }
    }

    st = MDS_OK;

out_free:
    for (uint32_t i = 0; i < chunk.xattr_count; i++) {
        /* NOLINTNEXTLINE(clang-analyzer-core.NullDereference) */
        free(chunk.xattrs[i].value);
    }
    free(chunk.xattrs);
    free(chunk.inline_data);
    free(chunk.stripe_map.entries);
    free(dc.entries);
    free(xc.names);
    return st;
}

enum mds_status mds_cat_subtree_iter(struct mds_catalogue *cat,
                                     uint64_t root_fileid,
                                     mds_cat_subtree_iter_cb cb,
                                     void *arg)
{
    if (cat == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }
    return cat_subtree_dfs(cat, root_fileid, 0, cb, arg);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- Inline data
 *
 * From here to the GC queue every slot is one a backend under
 * construction may leave NULL (C4/C5: an absent slot is
 * MDS_ERR_NOSUPPORT, never a NULL function-pointer call).  Populated
 * slots see no change.
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_inline_get(struct mds_catalogue *cat,
                                   uint64_t fileid,
                                   void *buf, uint32_t buflen,
                                   uint32_t *outlen)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->inline_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_INLINE_GET,
        cat->auth_ops->inline_get(cat, fileid, buf, buflen, outlen));
}

enum mds_status mds_cat_inline_put(struct mds_catalogue *cat,
                                   struct mds_cat_txn *txn,
                                   uint64_t fileid,
                                   const void *buf, uint32_t len)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->inline_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_INLINE_PUT,
        cat->auth_ops->inline_put(cat, txn, fileid, buf, len));
}

enum mds_status mds_cat_inline_del(struct mds_catalogue *cat,
                                   struct mds_cat_txn *txn,
                                   uint64_t fileid)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->inline_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->inline_del(cat, txn, fileid);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- Extended attributes
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_xattr_get(struct mds_catalogue *cat,
                                  uint64_t fileid, const char *name,
                                  void **val, uint32_t *vallen)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->xattr_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->xattr_get(cat, fileid, name, val, vallen);
}

enum mds_status mds_cat_xattr_put(struct mds_catalogue *cat,
                                  struct mds_cat_txn *txn,
                                  uint64_t fileid, const char *name,
                                  const void *val, uint32_t vallen)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->xattr_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->xattr_put(cat, txn, fileid, name,
                                    val, vallen);
}

enum mds_status mds_cat_xattr_del(struct mds_catalogue *cat,
                                  struct mds_cat_txn *txn,
                                  uint64_t fileid, const char *name)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->xattr_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->xattr_del(cat, txn, fileid, name);
}

enum mds_status mds_cat_xattr_list(struct mds_catalogue *cat,
                                   uint64_t fileid,
                                   mds_xattr_list_cb cb, void *ctx)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->xattr_list == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->xattr_list(cat, fileid, cb, ctx);
}

enum mds_status mds_cat_xattr_exists(struct mds_catalogue *cat,
                                     uint64_t fileid,
                                     const char *name)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->xattr_exists == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->xattr_exists(cat, fileid, name);
}

enum mds_status mds_cat_xattr_insert_if_absent(struct mds_catalogue *cat,
                                               struct mds_cat_txn *txn,
                                               uint64_t fileid,
                                               const char *name,
                                               const void *val, uint32_t vallen,
                                               const struct mds_xattr_guard *guard)
{
    if (cat == NULL || cat->auth_ops == NULL || name == NULL ||
        guard == NULL || (vallen > 0 && val == NULL)) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->xattr_insert_if_absent == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->xattr_insert_if_absent(cat, txn, fileid, name,
                                                 val, vallen, guard);
}

bool mds_cat_xattr_insert_if_absent_supported(const struct mds_catalogue *cat)
{
    return cat != NULL && cat->auth_ops != NULL &&
           cat->auth_ops->xattr_insert_if_absent != NULL;
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- Stripe maps
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_stripe_map_get(struct mds_catalogue *cat,
                                       uint64_t fileid,
                                       uint32_t *stripe_count,
                                       uint64_t *stripe_unit,
                                       uint32_t *mirror_count,
                                       struct mds_ds_map_entry **entries)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->stripe_map_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_STRIPE_MAP_GET,
        cat->auth_ops->stripe_map_get(cat, fileid, stripe_count,
                                      stripe_unit, mirror_count,
                                      entries));
}

enum mds_status mds_cat_stripe_map_put(struct mds_catalogue *cat,
                                       struct mds_cat_txn *txn,
                                       uint64_t fileid,
                                       uint32_t stripe_count,
                                       uint64_t stripe_unit,
                                       uint32_t mirror_count,
                                       const struct mds_ds_map_entry *entries)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->stripe_map_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_STRIPE_MAP_PUT,
        cat->auth_ops->stripe_map_put(cat, txn, fileid,
                                      stripe_count, stripe_unit,
                                      mirror_count, entries));
}

enum mds_status mds_cat_stripe_map_del(struct mds_catalogue *cat,
                                       struct mds_cat_txn *txn,
                                       uint64_t fileid)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->stripe_map_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_STRIPE_MAP_DEL,
        cat->auth_ops->stripe_map_del(cat, txn, fileid));
}

enum mds_status mds_cat_stripe_map_scan(struct mds_catalogue *cat,
                                        mds_cat_stripe_map_scan_cb cb,
                                        void *ctx)
{
    if (cat == NULL || cat->auth_ops == NULL ||
        cat->auth_ops->stripe_map_scan == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->stripe_map_scan(cat, cb, ctx);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- DS registry
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_ds_get(struct mds_catalogue *cat,
                               uint32_t ds_id,
                               struct mds_ds_info *info)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ds_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ds_get(cat, ds_id, info);
}

enum mds_status mds_cat_ds_put(struct mds_catalogue *cat,
                               struct mds_cat_txn *txn,
                               const struct mds_ds_info *info)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ds_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ds_put(cat, txn, info);
}

enum mds_status mds_cat_ds_del(struct mds_catalogue *cat,
                               struct mds_cat_txn *txn,
                               uint32_t ds_id)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ds_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ds_del(cat, txn, ds_id);
}

enum mds_status mds_cat_ds_list(struct mds_catalogue *cat,
                                struct mds_ds_info **list,
                                uint32_t *count)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ds_list == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ds_list(cat, list, count);
}

enum mds_status mds_cat_ds_provision_get(struct mds_catalogue *cat,
                                         uint32_t ds_id,
                                         uint8_t *secret,
                                         uint32_t secret_len,
                                         uint64_t *epoch)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ds_provision_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ds_provision_get(cat, ds_id, secret,
                                           secret_len, epoch);
}

enum mds_status mds_cat_ds_provision_put(struct mds_catalogue *cat,
                                         struct mds_cat_txn *txn,
                                         uint32_t ds_id,
                                         const uint8_t *secret,
                                         uint32_t secret_len,
                                         uint64_t epoch)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ds_provision_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ds_provision_put(cat, txn, ds_id, secret,
                                           secret_len, epoch);
}

enum mds_status mds_cat_ds_provision_del(struct mds_catalogue *cat,
                                         struct mds_cat_txn *txn,
                                         uint32_t ds_id)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ds_provision_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ds_provision_del(cat, txn, ds_id);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- Quota
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_quota_rule_get(struct mds_catalogue *cat,
                                       uint8_t scope_type,
                                       uint64_t scope_id,
                                       struct mds_quota_rule *rule)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->quota_rule_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->quota_rule_get(cat, scope_type, scope_id,
                                         rule);
}

enum mds_status mds_cat_quota_rule_put(struct mds_catalogue *cat,
                                       struct mds_cat_txn *txn,
                                       uint8_t scope_type,
                                       uint64_t scope_id,
                                       const struct mds_quota_rule *rule)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->quota_rule_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->quota_rule_put(cat, txn, scope_type,
                                         scope_id, rule);
}

enum mds_status mds_cat_quota_usage_get(struct mds_catalogue *cat,
                                        uint8_t usage_type,
                                        uint64_t scope_id,
                                        struct mds_quota_usage *usage)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->quota_usage_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->quota_usage_get(cat, usage_type, scope_id,
                                          usage);
}

enum mds_status mds_cat_quota_usage_put(struct mds_catalogue *cat,
                                        struct mds_cat_txn *txn,
                                        uint8_t usage_type,
                                        uint64_t scope_id,
                                        const struct mds_quota_usage *usage)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->quota_usage_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->quota_usage_put(cat, txn, usage_type,
                                          scope_id, usage);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- GC queue
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_gc_enqueue(struct mds_catalogue *cat,
                                   struct mds_cat_txn *txn,
                                   uint64_t fileid,
                                   uint32_t ds_id,
                                   const uint8_t *nfs_fh,
                                   uint32_t fh_len)
{
    /* No geometry in scope at the call site: legacy dense sweep. */
    return mds_cat_gc_enqueue_hint(cat, txn, fileid, ds_id,
                                   nfs_fh, fh_len, 0U);
}

enum mds_status mds_cat_gc_enqueue_hint(struct mds_catalogue *cat,
                                        struct mds_cat_txn *txn,
                                        uint64_t fileid,
                                        uint32_t ds_id,
                                        const uint8_t *nfs_fh,
                                        uint32_t fh_len,
                                        uint32_t sweep_hint)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->gc_enqueue == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->gc_enqueue(cat, txn, fileid, ds_id,
                                     nfs_fh, fh_len, sweep_hint);
}

enum mds_status mds_cat_gc_peek(struct mds_catalogue *cat,
                                struct mds_gc_entry *entry)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->gc_peek == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->gc_peek(cat, entry);
}

enum mds_status mds_cat_gc_peek_batch(struct mds_catalogue *cat,
                                      struct mds_gc_entry *entries,
                                      uint32_t cap,
                                      uint32_t *n_out)
{
    enum mds_status st;

    if (n_out == NULL) {
        return MDS_ERR_INVAL;
    }
    *n_out = 0;
    if (cat == NULL || cat->auth_ops == NULL ||
        entries == NULL || cap == 0) {
        return MDS_ERR_INVAL;
    }

    /* Native batch path. */
    if (cat->auth_ops->gc_peek_batch != NULL) {
        return cat->auth_ops->gc_peek_batch(cat, entries, cap, n_out);
    }

    /* Portable fallback: single-row peek.  Preserves correctness on
     * backends that have not implemented the batch slot (e.g. the
     * memdb test fixture) at the cost of degraded scan amortisation.
     * NOTFOUND on an empty queue is mapped to MDS_OK + *n_out=0 so
     * callers can use a uniform contract regardless of backend. */
    if (cat->auth_ops->gc_peek == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    st = cat->auth_ops->gc_peek(cat, &entries[0]);
    if (st == MDS_OK) {
        *n_out = 1;
        return MDS_OK;
    }
    if (st == MDS_ERR_NOTFOUND) {
        return MDS_OK;
    }
    return st;
}

enum mds_status mds_cat_gc_dequeue(struct mds_catalogue *cat,
                                   struct mds_cat_txn *txn,
                                   uint64_t gc_seq)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->gc_dequeue == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->gc_dequeue(cat, txn, gc_seq);
}

enum mds_status mds_cat_gc_count(struct mds_catalogue *cat,
                                 uint32_t *count)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->gc_count == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->gc_count(cat, count);
}

enum mds_status mds_cat_backend_client_stats(
    struct mds_catalogue *cat,
    struct mds_cat_backend_client_stats *out)
{
    if (out != NULL) {
        memset(out, 0, sizeof(*out));
    }
    if (cat == NULL || cat->auth_ops == NULL || out == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->backend_client_stats == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->backend_client_stats(cat, out);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- DS prealloc pool (optional)
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_prealloc_pool_insert(struct mds_catalogue *cat,
        uint64_t fileid, uint32_t ds_id, const uint8_t *nfs_fh,
        uint32_t fh_len, uint32_t owner_mds_id, uint32_t stripe_unit)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->prealloc_pool_insert == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->prealloc_pool_insert(cat, fileid, ds_id, nfs_fh,
                                               fh_len, owner_mds_id,
                                               stripe_unit);
}

enum mds_status mds_cat_prealloc_pool_delete(struct mds_catalogue *cat,
        uint64_t fileid)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->prealloc_pool_delete == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->prealloc_pool_delete(cat, fileid);
}

enum mds_status mds_cat_prealloc_pool_scan(struct mds_catalogue *cat,
        uint32_t owner_mds_id, struct mds_prealloc_pool_row **rows_out,
        uint32_t *n_out)
{
    if (n_out != NULL) {
        *n_out = 0;
    }
    if (rows_out != NULL) {
        *rows_out = NULL;
    }
    if (cat == NULL || cat->auth_ops == NULL ||
        rows_out == NULL || n_out == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->prealloc_pool_scan == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->prealloc_pool_scan(cat, owner_mds_id, rows_out,
                                             n_out);
}

enum mds_status mds_cat_prealloc_pool_reclaim(struct mds_catalogue *cat,
        uint64_t fileid, uint32_t ds_id, const uint8_t *nfs_fh,
        uint32_t fh_len, uint32_t sweep_hint)
{
    if (cat == NULL || cat->auth_ops == NULL || fh_len > MDS_NFS_FH_MAX ||
        (fh_len > 0 && nfs_fh == NULL)) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->prealloc_pool_reclaim == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->prealloc_pool_reclaim(cat, fileid, ds_id, nfs_fh,
                                                fh_len, sweep_hint);
}

enum mds_status mds_cat_ns_fileids_exist(struct mds_catalogue *cat,
        const uint64_t *fileids, uint32_t count, uint8_t *exists_out)
{
    if (cat == NULL || cat->auth_ops == NULL ||
        (count > 0 && (fileids == NULL || exists_out == NULL))) {
        return MDS_ERR_INVAL;
    }
    if (count == 0) {
        return MDS_OK;
    }
    if (cat->auth_ops->ns_fileids_exist == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ns_fileids_exist(cat, fileids, count, exists_out);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- Shard routing
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_shard_fileid_get(struct mds_catalogue *cat,
                                         uint64_t fileid,
                                         uint32_t *shard_id)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    /* Optional slot: no current backend vtable populates it, so a
     * NULL check is mandatory to avoid a NULL function-pointer call. */
    if (cat->auth_ops->shard_fileid_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->shard_fileid_get(cat, fileid, shard_id);
}

enum mds_status mds_cat_shard_fileid_put(struct mds_catalogue *cat,
                                         struct mds_cat_txn *txn,
                                         uint64_t fileid,
                                         uint32_t shard_id)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->shard_fileid_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->shard_fileid_put(cat, txn, fileid, shard_id);
}

enum mds_status mds_cat_shard_fileid_del(struct mds_catalogue *cat,
                                         struct mds_cat_txn *txn,
                                         uint64_t fileid)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->shard_fileid_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->shard_fileid_del(cat, txn, fileid);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- Cross-shard ext_dirents
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_ext_dirent_get(struct mds_catalogue *cat,
                                       uint64_t parent,
                                       const char *name,
                                       uint32_t *owner_mds_id,
                                       uint64_t *target_fileid,
                                       uint8_t *target_type,
                                       uint64_t *anchor_id)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    /* Optional slot: see shard_fileid_get above. */
    if (cat->auth_ops->ext_dirent_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ext_dirent_get(cat, parent, name,
                                         owner_mds_id, target_fileid,
                                         target_type, anchor_id);
}

enum mds_status mds_cat_ext_dirent_put(struct mds_catalogue *cat,
                                       struct mds_cat_txn *txn,
                                       uint64_t parent,
                                       const char *name,
                                       uint32_t owner_mds_id,
                                       uint64_t target_fileid,
                                       uint8_t target_type,
                                       uint64_t anchor_id)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ext_dirent_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ext_dirent_put(cat, txn, parent, name,
                                         owner_mds_id, target_fileid,
                                         target_type, anchor_id);
}

enum mds_status mds_cat_ext_dirent_del(struct mds_catalogue *cat,
                                       struct mds_cat_txn *txn,
                                       uint64_t parent,
                                       const char *name)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->ext_dirent_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->ext_dirent_del(cat, txn, parent, name);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch -- Cross-shard link anchors
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_link_anchor_put(struct mds_catalogue *cat,
                                        struct mds_cat_txn *txn,
                                        uint64_t anchor_id,
                                        uint32_t remote_mds_id,
                                        uint64_t parent_fileid,
                                        const char *name)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    /* Optional slot: see shard_fileid_get above. */
    if (cat->auth_ops->link_anchor_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->link_anchor_put(cat, txn, anchor_id,
                                          remote_mds_id,
                                          parent_fileid, name);
}

enum mds_status mds_cat_link_anchor_del(struct mds_catalogue *cat,
                                        struct mds_cat_txn *txn,
                                        uint64_t anchor_id)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->link_anchor_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->link_anchor_del(cat, txn, anchor_id);
}

/* -----------------------------------------------------------------------
 * Coordination ops dispatch -- Shared 2PC journal
 * ----------------------------------------------------------------------- */

enum mds_status mds_coord_journal_put(
    struct mds_catalogue *cat,
    struct mds_cat_txn *txn,
    const struct mds_coord_journal_record *record)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->journal_put == NULL || record == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->journal_put(cat, txn, record);
}

enum mds_status mds_coord_journal_get(
    struct mds_catalogue *cat,
    struct mds_cat_txn *txn,
    uint64_t txn_id,
    uint8_t role,
    struct mds_coord_journal_record *record)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->journal_get == NULL || record == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->journal_get(cat, txn, txn_id, role, record);
}

enum mds_status mds_coord_journal_del(
    struct mds_catalogue *cat,
    struct mds_cat_txn *txn,
    uint64_t txn_id,
    uint8_t role)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->journal_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->journal_del(cat, txn, txn_id, role);
}

enum mds_status mds_coord_journal_scan(
    struct mds_catalogue *cat,
    mds_coord_journal_scan_cb cb,
    void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->journal_scan == NULL || cb == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->journal_scan(cat, cb, ctx);
}

/* -----------------------------------------------------------------------
 * Coordination ops dispatch -- Layout state
 * ----------------------------------------------------------------------- */

enum mds_status mds_coord_layout_grant(struct mds_catalogue *cat,
                                       struct mds_cat_txn *txn,
                                       uint64_t clientid,
                                       uint64_t fileid,
                                       uint32_t iomode,
                                       uint64_t offset,
                                       uint64_t length,
                                       const struct nfs4_stateid *stateid,
                                       const uint32_t *ds_ids,
                                       uint32_t ds_count)
{
    if (cat == NULL || cat->coord_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (ds_count > COMMIT_OP_LAYOUT_MAX_DS ||
        (ds_count > 0 && ds_ids == NULL)) {
        return MDS_ERR_INVAL;
    }
    if (cat->coord_ops->layout_grant == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_LAYOUT_GRANT,
        cat->coord_ops->layout_grant(cat, txn, clientid, fileid,
                                     iomode, offset, length,
                                     stateid, ds_ids, ds_count));
}

enum mds_status mds_coord_layout_grant_union(struct mds_catalogue *cat,
                                             struct mds_cat_txn *txn,
                                             uint64_t clientid,
                                             uint64_t fileid,
                                             uint32_t iomode,
                                             uint64_t offset,
                                             uint64_t length,
                                             const struct nfs4_stateid *stateid,
                                             const uint32_t *ds_ids,
                                             uint32_t ds_count)
{
    if (cat == NULL || cat->coord_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (ds_count > COMMIT_OP_LAYOUT_MAX_DS ||
        (ds_count > 0 && ds_ids == NULL)) {
        return MDS_ERR_INVAL;
    }
    /* C5: no overwrite fallback.  A plain grant on renewal would narrow
     * the persisted range to the newest window and the byte-range recall
     * scanner would silently lose coverage of earlier windows; a backend
     * that cannot union must say so.  Every in-tree backend populates the
     * slot, so NULL here is a missing implementation, not a degraded
     * mode. */
    if (cat->coord_ops->layout_grant_union == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_LAYOUT_GRANT,
        cat->coord_ops->layout_grant_union(cat, txn, clientid, fileid,
                                           iomode, offset, length,
                                           stateid, ds_ids, ds_count));
}

enum mds_status mds_coord_layoutget_fused(
    struct mds_catalogue *cat, uint64_t fileid,
    uint32_t *stripe_count, uint64_t *stripe_unit,
    uint32_t *mirror_count, struct mds_ds_map_entry **entries,
    const struct nfs4_stateid *stateid,
    uint64_t clientid, uint32_t iomode, uint64_t offset,
    uint64_t length, uint32_t mds_id)
{
    if (entries != NULL) {
        *entries = NULL;
    }
    if (cat == NULL || cat->coord_ops == NULL || stateid == NULL ||
        stripe_count == NULL || stripe_unit == NULL ||
        mirror_count == NULL || entries == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->coord_ops->layoutget_fused == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_LAYOUTGET_FUSED,
        cat->coord_ops->layoutget_fused(cat, fileid,
                                        stripe_count, stripe_unit,
                                        mirror_count, entries,
                                        stateid, clientid, iomode,
                                        offset, length, mds_id));
}

bool mds_coord_layoutget_fused_supported(const struct mds_catalogue *cat)
{
    return cat != NULL && cat->coord_ops != NULL &&
           cat->coord_ops->layoutget_fused != NULL;
}

bool mds_coord_shared_state_supported(const struct mds_catalogue *cat)
{
    return cat != NULL && cat->coord_ops != NULL &&
           cat->coord_ops->open_put != NULL &&
           cat->coord_ops->lock_put != NULL &&
           cat->coord_ops->deleg_put != NULL;
}

enum mds_status mds_coord_layout_return(struct mds_catalogue *cat,
                                        struct mds_cat_txn *txn,
                                        const uint8_t stateid_other[12],
                                        uint64_t clientid,
                                        uint64_t fileid,
                                        const uint32_t *ds_ids,
                                        uint32_t ds_count)
{
    if (cat == NULL || cat->coord_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (ds_count > COMMIT_OP_LAYOUT_MAX_DS ||
        (ds_count > 0 && ds_ids == NULL)) {
        return MDS_ERR_INVAL;
    }
    if (cat->coord_ops->layout_return == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_LAYOUT_RETURN,
        cat->coord_ops->layout_return(cat, txn, stateid_other,
                                      clientid, fileid,
                                      ds_ids, ds_count));
}

enum mds_status mds_coord_layout_get_by_stateid(
    struct mds_catalogue *cat,
    const uint8_t stateid_other[12],
    uint64_t *clientid, uint64_t *fileid,
    uint32_t *iomode, uint64_t *offset,
    uint64_t *length, uint32_t *seqid)
{
    if (cat == NULL || cat->coord_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->coord_ops->layout_get_by_stateid == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return CAT_TIMED(MDS_CATOP_LAYOUT_LOOKUP,
        cat->coord_ops->layout_get_by_stateid(cat, stateid_other,
                                              clientid, fileid,
                                              iomode, offset,
                                              length, seqid));
}

enum mds_status mds_coord_layout_scan_for_file(
    struct mds_catalogue *cat,
    uint64_t fileid, bool *has_layout)
{
    if (cat == NULL || cat->coord_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->coord_ops->layout_scan_for_file == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->layout_scan_for_file(cat, fileid,
                                                 has_layout);
}

enum mds_status mds_coord_layout_del_all_for_client(
    struct mds_catalogue *cat,
    uint64_t clientid)
{
    if (cat == NULL || cat->coord_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->coord_ops->layout_del_all_for_client == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->layout_del_all_for_client(cat, clientid);
}

enum mds_status mds_coord_ds_layout_idx_scan(
    struct mds_catalogue *cat, uint32_t ds_id,
    mds_coord_ds_layout_cb cb, void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->ds_layout_idx_scan == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->ds_layout_idx_scan(cat, ds_id, cb, ctx);
}

enum mds_status mds_coord_layout_iter_file(
    struct mds_catalogue *cat, uint64_t fileid,
    mds_coord_layout_file_iter_cb cb, void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->layout_iter_file == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->layout_iter_file(cat, fileid, cb, ctx);
}

/* -----------------------------------------------------------------------
 * Coordination ops dispatch -- Client recovery
 * ----------------------------------------------------------------------- */

enum mds_status mds_coord_recovery_put(struct mds_catalogue *cat,
                                       struct mds_cat_txn *txn,
                                       uint64_t clientid,
                                       const uint8_t *co_ownerid,
                                       uint32_t co_ownerid_len,
                                       const uint8_t verifier[8])
{
    if (cat == NULL || cat->coord_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->coord_ops->recovery_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->recovery_put(cat, txn, clientid,
                                        co_ownerid, co_ownerid_len,
                                        verifier);
}

enum mds_status mds_coord_recovery_del(struct mds_catalogue *cat,
                                       struct mds_cat_txn *txn,
                                       uint64_t clientid)
{
    if (cat == NULL || cat->coord_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->coord_ops->recovery_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->recovery_del(cat, txn, clientid);
}

enum mds_status mds_coord_recovery_get(struct mds_catalogue *cat,
                                       uint64_t clientid,
                                       uint8_t *co_ownerid,
                                       uint32_t *co_ownerid_len,
                                       uint8_t verifier[8])
{
    if (cat == NULL || cat->coord_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->coord_ops->recovery_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->recovery_get(cat, clientid, co_ownerid,
                                        co_ownerid_len, verifier);
}

/* -----------------------------------------------------------------------
 * Coordination ops dispatch -- Phase 9D bulk operations
 *
 * These functions are not (yet) dispatched through the vtable;
 * the RonDB implementations are called directly from the cluster
 * layer.  The dispatch wrappers here are provided for subsystems
 * (e.g. session.c grace recovery) that use the public API.
 * ----------------------------------------------------------------------- */

enum mds_status mds_coord_recovery_list(
    struct mds_catalogue *cat, uint32_t owner_mds_id,
    mds_recovery_list_cb cb, void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->recovery_list == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->recovery_list(cat, owner_mds_id, cb, ctx);
}

enum mds_status mds_coord_recovery_transfer(
    struct mds_catalogue *cat,
    uint32_t old_mds_id, uint64_t old_boot_epoch,
    uint32_t new_mds_id, uint64_t new_boot_epoch)
{
    (void)cat; (void)old_mds_id; (void)old_boot_epoch;
    (void)new_mds_id; (void)new_boot_epoch;
    return MDS_ERR_NOSUPPORT;
}

enum mds_status mds_coord_layout_scan_by_grant_owner(
    struct mds_catalogue *cat, uint32_t grant_owner_mds_id,
    mds_layout_grant_owner_cb cb, void *ctx)
{
    (void)cat; (void)grant_owner_mds_id; (void)cb; (void)ctx;
    return MDS_ERR_NOSUPPORT;
}

enum mds_status mds_coord_layout_transfer_grant_owner(
    struct mds_catalogue *cat,
    uint32_t old_mds_id, uint32_t new_mds_id)
{
    (void)cat; (void)old_mds_id; (void)new_mds_id;
    return MDS_ERR_NOSUPPORT;
}

/* -----------------------------------------------------------------------
 * Coordination ops dispatch -- Shared protocol state (shared-attr)
 * ----------------------------------------------------------------------- */

/* --- Open/share state ------------------------------------------------- */

enum mds_status mds_coord_open_put(struct mds_catalogue *cat,
    const struct mds_coord_open_row *row)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->open_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->open_put(cat, row);
}

enum mds_status mds_coord_open_get(struct mds_catalogue *cat,
    const uint8_t stateid_other[12],
    struct mds_coord_open_row *row)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->open_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->open_get(cat, stateid_other, row);
}

enum mds_status mds_coord_open_del(struct mds_catalogue *cat,
    const uint8_t stateid_other[12])
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->open_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->open_del(cat, stateid_other);
}

enum mds_status mds_coord_open_scan_file(struct mds_catalogue *cat,
    uint64_t fileid, mds_coord_open_scan_cb cb, void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->open_scan_file == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->open_scan_file(cat, fileid, cb, ctx);
}

enum mds_status mds_coord_open_scan_client(struct mds_catalogue *cat,
    uint64_t clientid, mds_coord_open_scan_cb cb, void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->open_scan_client == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->open_scan_client(cat, clientid, cb, ctx);
}

/* --- Byte-range locks ------------------------------------------------- */

enum mds_status mds_coord_lock_put(struct mds_catalogue *cat,
    const struct mds_coord_lock_row *row)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->lock_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->lock_put(cat, row);
}

enum mds_status mds_coord_lock_del(struct mds_catalogue *cat,
    uint64_t fileid, uint64_t lock_id)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->lock_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->lock_del(cat, fileid, lock_id);
}

enum mds_status mds_coord_lock_test(struct mds_catalogue *cat,
    uint64_t fileid, uint32_t lock_type,
    uint64_t offset, uint64_t length,
    uint64_t clientid, const uint8_t *owner, uint32_t owner_len,
    struct mds_coord_lock_row *conflict)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->lock_test == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->lock_test(cat, fileid, lock_type,
        offset, length, clientid, owner, owner_len, conflict);
}

enum mds_status mds_coord_lock_scan_file(struct mds_catalogue *cat,
    uint64_t fileid, mds_coord_lock_scan_cb cb, void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->lock_scan_file == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->lock_scan_file(cat, fileid, cb, ctx);
}

enum mds_status mds_coord_lock_scan_owner(struct mds_catalogue *cat,
    uint64_t clientid, const uint8_t *owner, uint32_t owner_len,
    mds_coord_lock_scan_cb cb, void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->lock_scan_owner == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->lock_scan_owner(cat, clientid,
        owner, owner_len, cb, ctx);
}

enum mds_status mds_coord_lock_reap_client(struct mds_catalogue *cat,
    uint64_t clientid)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->lock_reap_client == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->lock_reap_client(cat, clientid);
}

/* --- Delegations ------------------------------------------------------ */

enum mds_status mds_coord_deleg_put(struct mds_catalogue *cat,
    const struct mds_coord_deleg_row *row)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->deleg_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->deleg_put(cat, row);
}

enum mds_status mds_coord_deleg_get(struct mds_catalogue *cat,
    const uint8_t stateid_other[12],
    struct mds_coord_deleg_row *row)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->deleg_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->deleg_get(cat, stateid_other, row);
}

enum mds_status mds_coord_deleg_del(struct mds_catalogue *cat,
    const uint8_t stateid_other[12])
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->deleg_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->deleg_del(cat, stateid_other);
}

enum mds_status mds_coord_deleg_scan_file(struct mds_catalogue *cat,
    uint64_t fileid, mds_coord_deleg_scan_cb cb, void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->deleg_scan_file == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->deleg_scan_file(cat, fileid, cb, ctx);
}

enum mds_status mds_coord_deleg_scan_client(struct mds_catalogue *cat,
    uint64_t clientid, mds_coord_deleg_scan_cb cb, void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->deleg_scan_client == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->deleg_scan_client(cat, clientid, cb, ctx);
}

/* --- Client identity -------------------------------------------------- */

enum mds_status mds_coord_client_put(struct mds_catalogue *cat,
    const struct mds_coord_client_row *row)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->client_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->client_put(cat, row);
}

enum mds_status mds_coord_client_get(struct mds_catalogue *cat,
    uint64_t clientid, struct mds_coord_client_row *row)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->client_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->client_get(cat, clientid, row);
}

enum mds_status mds_coord_client_del(struct mds_catalogue *cat,
    uint64_t clientid)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->client_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->client_del(cat, clientid);
}

/* --- Sessions --------------------------------------------------------- */

enum mds_status mds_coord_session_put(struct mds_catalogue *cat,
    const struct mds_coord_session_row *row)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->session_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->session_put(cat, row);
}

enum mds_status mds_coord_session_get(struct mds_catalogue *cat,
    const uint8_t session_id[16],
    struct mds_coord_session_row *row)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->session_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->session_get(cat, session_id, row);
}

enum mds_status mds_coord_session_del(struct mds_catalogue *cat,
    const uint8_t session_id[16])
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->session_del == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->session_del(cat, session_id);
}

enum mds_status mds_coord_session_scan_client(struct mds_catalogue *cat,
    uint64_t clientid, mds_coord_session_scan_cb cb, void *ctx)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->session_scan_client == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->session_scan_client(cat, clientid, cb, ctx);
}

/* --- DRC slots -------------------------------------------------------- */

enum mds_status mds_coord_slot_put(struct mds_catalogue *cat,
    const uint8_t session_id[16], uint32_t slot_id,
    uint32_t seq_id, const void *cached_reply, uint32_t reply_len)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->slot_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->slot_put(cat, session_id, slot_id,
        seq_id, cached_reply, reply_len);
}

enum mds_status mds_coord_slot_get(struct mds_catalogue *cat,
    const uint8_t session_id[16], uint32_t slot_id,
    struct mds_coord_drc_slot_row *row)
{
    if (cat == NULL || cat->coord_ops == NULL ||
        cat->coord_ops->slot_get == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->coord_ops->slot_get(cat, session_id, slot_id, row);
}

/* -----------------------------------------------------------------------
 * Authority ops dispatch — Async-REMOVE delete manifest (schema v18)
 *
 * All slots optional: NULL slots return MDS_ERR_NOSUPPORT so the
 * remove_manifest module refuses to arm and op_remove keeps its
 * legacy synchronous behaviour on backends without the table.
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_remove_pending_enqueue(struct mds_catalogue *cat,
                                               struct mds_cat_txn *txn,
                                               uint64_t dir_fileid,
                                               const char *name,
                                               uint64_t child_fileid,
                                               uint64_t child_generation,
                                               uint64_t *seq_out)
{
    if (name == NULL || name[0] == '\0' || seq_out == NULL) {
        return MDS_ERR_INVAL;
    }
    *seq_out = 0;
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->remove_pending_enqueue == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->remove_pending_enqueue(cat, txn, dir_fileid,
                                                 name, child_fileid,
                                                 child_generation,
                                                 seq_out);
}

enum mds_status mds_cat_remove_pending_enqueue_unlink(struct mds_catalogue *cat,
                                               struct mds_cat_txn *txn,
                                               uint64_t dir_fileid,
                                               const char *name,
                                               uint64_t child_fileid,
                                               uint64_t child_generation,
                                               uint64_t *seq_out)
{
    if (name == NULL || name[0] == '\0' || seq_out == NULL) {
        return MDS_ERR_INVAL;
    }
    *seq_out = 0;
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->remove_pending_enqueue_unlink == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->remove_pending_enqueue_unlink(cat, txn, dir_fileid,
                                                 name, child_fileid,
                                                 child_generation,
                                                 seq_out);
}

enum mds_status mds_cat_remove_pending_peek_batch(
    struct mds_catalogue *cat, uint64_t now_ns,
    struct mds_remove_pending_entry *entries,
    uint32_t cap, uint32_t *n_out)
{
    if (n_out == NULL) {
        return MDS_ERR_INVAL;
    }
    *n_out = 0;
    if (cat == NULL || cat->auth_ops == NULL ||
        entries == NULL || cap == 0) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->remove_pending_peek_batch == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->remove_pending_peek_batch(cat, now_ns,
                                                    entries, cap, n_out);
}

enum mds_status mds_cat_remove_pending_claim(
    struct mds_catalogue *cat, uint64_t remove_seq,
    uint32_t mds_id, uint64_t boot_epoch,
    uint64_t now_ns, uint64_t claim_ttl_ns)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->remove_pending_claim == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->remove_pending_claim(cat, remove_seq, mds_id,
                                               boot_epoch, now_ns,
                                               claim_ttl_ns);
}

enum mds_status mds_cat_remove_pending_complete(struct mds_catalogue *cat,
                                                uint64_t remove_seq)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->remove_pending_complete == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->remove_pending_complete(cat, remove_seq);
}

enum mds_status mds_cat_remove_pending_bump_retry(struct mds_catalogue *cat,
                                                  uint64_t remove_seq)
{
    if (cat == NULL || cat->auth_ops == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->remove_pending_bump_retry == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->remove_pending_bump_retry(cat, remove_seq);
}

enum mds_status mds_cat_remove_pending_count(struct mds_catalogue *cat,
                                             uint32_t *count)
{
    if (cat == NULL || cat->auth_ops == NULL || count == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->remove_pending_count == NULL) {
        *count = 0;
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->remove_pending_count(cat, count);
}

enum mds_status mds_cat_remove_pending_scan_all(
    struct mds_catalogue *cat,
    mds_cat_remove_pending_scan_cb cb, void *ctx)
{
    if (cat == NULL || cat->auth_ops == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->auth_ops->remove_pending_scan_all == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->auth_ops->remove_pending_scan_all(cat, cb, ctx);
}

/* ns_remove info variants: NOT ported (the delete-at-ack drain always
 * finalizes via the inode inference).  Kept as NOSUPPORT dispatchers so
 * the shared remove-manifest executor code compiles unchanged. */
enum mds_status mds_cat_ns_remove_info_flags(struct mds_catalogue *cat,
		struct mds_cat_txn *txn, uint64_t parent_fileid,
		const char *name, struct mds_ns_remove_info *out,
		uint32_t ns_flags)
{
	(void)cat; (void)txn; (void)parent_fileid; (void)name;
	(void)out; (void)ns_flags;
	return MDS_ERR_NOSUPPORT;
}

enum mds_status mds_cat_ns_remove_info_verified_flags(
		struct mds_catalogue *cat, struct mds_cat_txn *txn,
		uint64_t parent_fileid, const char *name,
		uint64_t expected_child_fid, uint64_t expected_generation,
		struct mds_ns_remove_info *out, uint32_t ns_flags)
{
	(void)cat; (void)txn; (void)parent_fileid; (void)name;
	(void)expected_child_fid; (void)expected_generation;
	(void)out; (void)ns_flags;
	return MDS_ERR_NOSUPPORT;
}

/* -----------------------------------------------------------------------
 * Cluster ops dispatch -- node registry / partition map (mds_cluster.h)
 *
 * Argument validation first (NULL handle, callback or string ->
 * MDS_ERR_INVAL), then slot presence (NULL table or NULL slot ->
 * MDS_ERR_NOSUPPORT), then the slot's own status untouched (C4).  These
 * are cold paths -- startup, one heartbeat per interval, watchdog
 * ticks -- so they carry no CAT_TIMED instrumentation: no catalogue-op
 * metric id exists for them and one would only dilute the hot-path
 * histograms.
 * ----------------------------------------------------------------------- */

enum mds_status mds_cluster_node_register(struct mds_catalogue *cat,
                                          uint32_t mds_id,
                                          uint64_t boot_epoch,
                                          const char *hostname,
                                          uint16_t nfs_port,
                                          uint16_t grpc_port)
{
    if (cat == NULL || hostname == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->cluster_ops == NULL || cat->cluster_ops->node_register == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->cluster_ops->node_register(cat, mds_id, boot_epoch,
                                           hostname, nfs_port, grpc_port);
}

enum mds_status mds_cluster_node_heartbeat(struct mds_catalogue *cat,
                                           uint32_t mds_id,
                                           uint64_t boot_epoch)
{
    if (cat == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->cluster_ops == NULL || cat->cluster_ops->node_heartbeat == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->cluster_ops->node_heartbeat(cat, mds_id, boot_epoch);
}

enum mds_status mds_cluster_node_deregister(struct mds_catalogue *cat,
                                            uint32_t mds_id,
                                            uint64_t boot_epoch)
{
    if (cat == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->cluster_ops == NULL ||
        cat->cluster_ops->node_deregister == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->cluster_ops->node_deregister(cat, mds_id, boot_epoch);
}

enum mds_status mds_cluster_node_list(struct mds_catalogue *cat,
                                      mds_cluster_node_cb cb, void *ctx)
{
    if (cat == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->cluster_ops == NULL || cat->cluster_ops->node_list == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->cluster_ops->node_list(cat, cb, ctx);
}

enum mds_status mds_cluster_node_scan_stale(struct mds_catalogue *cat,
                                            uint64_t threshold_ns,
                                            mds_cluster_stale_cb cb,
                                            void *ctx)
{
    if (cat == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->cluster_ops == NULL ||
        cat->cluster_ops->node_scan_stale == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->cluster_ops->node_scan_stale(cat, threshold_ns, cb, ctx);
}

enum mds_status mds_cluster_partition_list(struct mds_catalogue *cat,
                                           mds_cluster_partition_cb cb,
                                           void *ctx)
{
    if (cat == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->cluster_ops == NULL ||
        cat->cluster_ops->partition_list == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->cluster_ops->partition_list(cat, cb, ctx);
}

enum mds_status mds_cluster_partition_put(struct mds_catalogue *cat,
                                          uint32_t partition_id,
                                          uint32_t owner_mds_id,
                                          uint8_t state,
                                          const char *subtree_path,
                                          bool insert_only)
{
    if (cat == NULL || subtree_path == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->cluster_ops == NULL || cat->cluster_ops->partition_put == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->cluster_ops->partition_put(cat, partition_id, owner_mds_id,
                                           state, subtree_path, insert_only);
}

enum mds_status mds_cluster_partition_cas(struct mds_catalogue *cat,
                                          uint32_t partition_id,
                                          uint32_t expected_owner,
                                          uint32_t new_owner,
                                          uint8_t new_state)
{
    if (cat == NULL) {
        return MDS_ERR_INVAL;
    }
    if (cat->cluster_ops == NULL || cat->cluster_ops->partition_cas == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return cat->cluster_ops->partition_cas(cat, partition_id, expected_owner,
                                           new_owner, new_state);
}

bool mds_cluster_supported(const struct mds_catalogue *cat)
{
    const struct mds_cluster_ops *ops;

    if (cat == NULL || cat->cluster_ops == NULL) {
        return false;
    }
    ops = cat->cluster_ops;
    return ops->node_register != NULL &&
           ops->node_heartbeat != NULL &&
           ops->node_list != NULL &&
           ops->partition_list != NULL &&
           ops->partition_put != NULL &&
           (cat->caps & MDS_CAT_CAP_MULTI_PROCESS) != 0;
}

bool mds_cluster_stale_scan_supported(const struct mds_catalogue *cat)
{
    return cat != NULL && cat->cluster_ops != NULL &&
           cat->cluster_ops->node_scan_stale != NULL;
}
