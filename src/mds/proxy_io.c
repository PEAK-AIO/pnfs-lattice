/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * proxy_io.c -- Non-pNFS client proxy read/write.
 *
 * Clients that do not support pNFS (LAYOUTGET fails or is not attempted)
 * fall back to READ/WRITE through the MDS.  The MDS proxies I/O to the
 * DS via NFS over its private mounts.
 *
 * Data file naming convention (architecture.md S3.4):
 *   {mount_path}/data/{fileid}_{stripe}_{mirror}
 *
 * Stripe addressing for single-stripe-unit operations (sparse):
 *   stripe_idx  = (offset / stripe_unit) % stripe_count
 *   local_off   = offset
 *
 * Matches the Linux flex-files striped client, which writes each
 * chunk at its logical offset in the stripe's DS file.  Dense packing
 * (stripe_pos * stripe_unit + intra) would self-corrupt mixed
 * client-direct + MDS-proxy I/O on stripe_count > 1.
 *
 * Mirror writes: the same data is written to every mirror of the
 * target stripe.
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE  /* for SEEK_DATA, SEEK_HOLE, FALLOC_FL_PUNCH_HOLE */
#endif

#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdatomic.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/ioctl.h>
#include <linux/fs.h>    /* FICLONERANGE */
#include <inttypes.h>

#include <pthread.h>

#include "proxy_io.h"
#include "mds_catalogue.h"
#include "ds_nfs_rpc.h"
#include "mds_op_metrics.h"
#include "mds_log.h"
#include "mds_metrics.h"
#include "synth_uid.h"

/* -----------------------------------------------------------------------
 * Internal types
 * ----------------------------------------------------------------------- */

/** Per-DS mount registration. */
struct ds_mount {
    uint32_t ds_id;
    char     path[MDS_MAX_PATH];
    bool     registered;
    /* DS network info for NFS3 RPC FH capture. */
    char     host[MDS_DS_HOST_MAX];
    uint16_t nfs_port;
    char     export_path[MDS_DS_EXPORT_MAX];
};

/* -----------------------------------------------------------------------
 * FD cache -- avoids open()/close() per I/O chunk
 *
 * Hash table keyed by (fileid, ds_id, stripe, mirror, flags).
 * Doubly-linked LRU list for eviction.  Thread-safe via mutex.
 *
 * Lifetime model (pin/unpin, no extra syscalls on the hot path):
 *   - fd_cache_get()        -- returns fd, pins entry (refcount++).
 *   - fd_cache_put()        -- inserts new entry already pinned (refcount=1).
 *   - fd_cache_release()    -- unpins (refcount--).  Closes+frees if the
 *                             entry was marked dead and no pins remain.
 *   - fd_cache_invalidate_* -- marks entry dead and unlinks it from the
 *                             hash/LRU; actual close is deferred to the
 *                             final release so in-flight I/O never sees
 *                             the fd closed underneath it.
 *
 * Callers MUST pair each successful get/put with exactly one release.
 * ----------------------------------------------------------------------- */

#define FD_CACHE_MAX      256
#define FD_CACHE_HASH_SZ  512  /* power-of-2 for mask */

struct fd_entry {
    int      fd;           /**< Open file descriptor (-1 = empty). */
    uint64_t fileid;
    uint32_t ds_id;
    uint32_t stripe;
    uint32_t mirror;
    int      flags;        /**< O_RDONLY or O_WRONLY|O_CREAT. */
    uint32_t refcount;     /**< Pin count; protected by fd_cache::lock. */
    bool     dead;         /**< Retired; unlinked from LRU, stays in hash
                              *  until refcount hits 0 so release can
                              *  locate the entry by fd. */
    struct fd_entry *hash_next;
    struct fd_entry *lru_prev;
    struct fd_entry *lru_next;
};

struct fd_cache {
    struct fd_entry  *hash[FD_CACHE_HASH_SZ];
    struct fd_entry  *lru_head;  /**< MRU end.  Live entries only. */
    struct fd_entry  *lru_tail;  /**< LRU end (eviction victim). */
    uint32_t          count;     /**< Live entry count (excludes dead). */
    pthread_mutex_t   lock;
};

static uint32_t fd_hash(uint64_t fileid, uint32_t ds_id,
                        uint32_t stripe, uint32_t mirror, int flags)
{
    uint64_t h = fileid;
    h ^= (uint64_t)ds_id << 16;
    h ^= (uint64_t)stripe << 8;
    h ^= (uint64_t)mirror;
    h ^= (uint64_t)(unsigned)flags << 32;
    h ^= h >> 17;
    h *= 0xbf58476d1ce4e5b9ULL;
    h ^= h >> 31;
    return (uint32_t)(h & (FD_CACHE_HASH_SZ - 1));
}

static void fd_cache_init(struct fd_cache *c)
{
    memset(c, 0, sizeof(*c));
    pthread_mutex_init(&c->lock, NULL);
}

static void fd_cache_destroy(struct fd_cache *c)
{
    /* No callers should be active at destroy time (server shut down),
     * so refcounts are moot.  Walk the hash to catch both live entries
     * (also in LRU) and any dead-but-unreleased ones still lingering. */
    for (uint32_t b = 0; b < FD_CACHE_HASH_SZ; b++) {
        struct fd_entry *e = c->hash[b];
        while (e != NULL) {
            struct fd_entry *next = e->hash_next;
            if (e->fd >= 0) { close(e->fd); }
            free(e);
            e = next;
        }
        c->hash[b] = NULL;
    }
    c->lru_head = c->lru_tail = NULL;
    c->count = 0;
    pthread_mutex_destroy(&c->lock);
}

static void fdc_lru_unlink(struct fd_cache *c, struct fd_entry *e)
{
    if (e->lru_next) {
        e->lru_next->lru_prev = e->lru_prev;
    } else {
        c->lru_tail = e->lru_prev;
    }
    if (e->lru_prev) {
        e->lru_prev->lru_next = e->lru_next;
    } else {
        c->lru_head = e->lru_next;
    }
    e->lru_prev = e->lru_next = NULL;
}

static void fdc_lru_push_front(struct fd_cache *c, struct fd_entry *e)
{
    e->lru_prev = NULL;
    e->lru_next = c->lru_head;
    if (c->lru_head) {
        c->lru_head->lru_prev = e;
    }
    c->lru_head = e;
    if (c->lru_tail == NULL) {
        c->lru_tail = e;
    }
}

static void fdc_hash_insert(struct fd_cache *c, struct fd_entry *e)
{
    uint32_t b = fd_hash(e->fileid, e->ds_id, e->stripe, e->mirror, e->flags);
    e->hash_next = c->hash[b];
    c->hash[b] = e;
}

static void fdc_hash_remove(struct fd_cache *c, struct fd_entry *e)
{
    uint32_t b = fd_hash(e->fileid, e->ds_id, e->stripe, e->mirror, e->flags);
    struct fd_entry **pp;
    for (pp = &c->hash[b]; *pp; pp = &(*pp)->hash_next) {
        if (*pp == e) { *pp = e->hash_next; return; }
    }
}

/** Retire a live entry: unlink from LRU, mark dead.  Leaves it in the
 *  hash so an outstanding release can find it by fd.  If no pins remain,
 *  remove from hash, close, and free immediately. */
static void fdc_retire_locked(struct fd_cache *c, struct fd_entry *e)
{
    if (e->dead) { return; }
    fdc_lru_unlink(c, e);
    e->dead = true;
    c->count--;
    if (e->refcount == 0) {
        fdc_hash_remove(c, e);
        if (e->fd >= 0) { close(e->fd); }
        free(e);
    }
}

/** Look up a cached fd and pin it.  Returns fd >= 0 on hit (caller MUST
 *  call fd_cache_release) or -1 on miss.  Dead entries are skipped so
 *  lookups only return usable fds. */
static int fd_cache_get(struct fd_cache *c, uint64_t fileid,
                        uint32_t ds_id, uint32_t stripe, uint32_t mirror,
                        int flags)
{
    uint32_t b = fd_hash(fileid, ds_id, stripe, mirror, flags);
    int result = -1;

    pthread_mutex_lock(&c->lock);
    for (struct fd_entry *e = c->hash[b]; e; e = e->hash_next) {
        if (!e->dead &&
            e->fileid == fileid && e->ds_id == ds_id &&
            e->stripe == stripe && e->mirror == mirror &&
            e->flags == flags) {
            /* Promote to MRU. */
            if (c->lru_head != e) {
                fdc_lru_unlink(c, e);
                fdc_lru_push_front(c, e);
            }
            e->refcount++;
            result = e->fd;
            break;
        }
    }
    pthread_mutex_unlock(&c->lock);
    return result;
}

/** Insert an fd into the cache, pinning it for the caller.
 *  Evicts a non-pinned LRU victim if at capacity; if every entry is
 *  pinned, the cache is temporarily allowed to exceed FD_CACHE_MAX
 *  and will settle once pins drain.
 *
 *  @return 0 on success -- caller owns a pin and MUST call
 *          fd_cache_release() once I/O completes.
 *          -1 on failure -- @a fd has been closed, caller MUST NOT use it.
 */
static int fd_cache_put(struct fd_cache *c, uint64_t fileid,
                        uint32_t ds_id, uint32_t stripe, uint32_t mirror,
                        int flags, int fd)
{
    struct fd_entry *e = calloc(1, sizeof(*e));
    if (e == NULL) {
        close(fd);
        return -1;
    }
    e->fd = fd;
    e->fileid = fileid;
    e->ds_id = ds_id;
    e->stripe = stripe;
    e->mirror = mirror;
    e->flags = flags;
    e->refcount = 1;   /* Caller holds the initial pin. */
    e->dead = false;

    pthread_mutex_lock(&c->lock);

    /* Evict LRU tail if at capacity, walking back past pinned entries.
     * Pinned entries cannot be closed without risking UAF in another
     * thread that already has their fd. */
    if (c->count >= FD_CACHE_MAX) {
        struct fd_entry *victim = c->lru_tail;
        while (victim != NULL && victim->refcount > 0) {
            victim = victim->lru_prev;
        }
        if (victim != NULL) {
            fdc_retire_locked(c, victim);
        }
        /* If every live entry is pinned we over-commit briefly; the
         * excess drains via normal eviction once pins clear. */
    }

    fdc_hash_insert(c, e);
    fdc_lru_push_front(c, e);
    c->count++;

    pthread_mutex_unlock(&c->lock);
    return 0;
}

/** Release a pin taken by fd_cache_get() or fd_cache_put().
 *  If the entry was marked dead and this was the last pin, the fd is
 *  closed and the entry is freed here -- deferring the close until no
 *  thread is using the fd. */
static void fd_cache_release(struct fd_cache *c, uint64_t fileid,
                             uint32_t ds_id, uint32_t stripe,
                             uint32_t mirror, int flags, int fd)
{
    uint32_t b = fd_hash(fileid, ds_id, stripe, mirror, flags);
    struct fd_entry **pp;

    pthread_mutex_lock(&c->lock);
    /* Match on fd (unique while the entry exists) so we always touch the
     * exact entry the caller pinned, even when the key has since been
     * reinserted as a new live entry. */
    for (pp = &c->hash[b]; *pp != NULL; pp = &(*pp)->hash_next) {
        struct fd_entry *e = *pp;
        if (e->fd != fd) { continue; }
        if (e->refcount > 0) { e->refcount--; }
        if (e->dead && e->refcount == 0) {
            *pp = e->hash_next;
            if (e->fd >= 0) { close(e->fd); }
            free(e);
        }
        break;
    }
    pthread_mutex_unlock(&c->lock);
}

/** Invalidate every entry belonging to a given ds_id.
 *  Pinned entries are marked dead; their fds are closed when the last
 *  outstanding release lands. */
static void fd_cache_invalidate_ds(struct fd_cache *c, uint32_t ds_id)
{
    pthread_mutex_lock(&c->lock);
    struct fd_entry *e = c->lru_head;
    while (e != NULL) {
        struct fd_entry *next = e->lru_next;
        if (e->ds_id == ds_id) {
            fdc_retire_locked(c, e);
        }
        e = next;
    }
    pthread_mutex_unlock(&c->lock);
}

/** Invalidate a single entry after an I/O error.
 *  Takes the specific fd the caller is holding so a concurrently
 *  reinserted (live) entry with the same key is not disturbed. */
static void fd_cache_invalidate_one(struct fd_cache *c, uint64_t fileid,
                                    uint32_t ds_id, uint32_t stripe,
                                    uint32_t mirror, int flags, int fd)
{
    uint32_t b = fd_hash(fileid, ds_id, stripe, mirror, flags);

    pthread_mutex_lock(&c->lock);
    for (struct fd_entry *e = c->hash[b]; e; e = e->hash_next) {
        if (!e->dead && e->fd == fd &&
            e->fileid == fileid && e->ds_id == ds_id &&
            e->stripe == stripe && e->mirror == mirror &&
            e->flags == flags) {
            fdc_retire_locked(c, e);
            break;
        }
    }
    pthread_mutex_unlock(&c->lock);
}

/* One pinned write fd of a file, collected by fd_cache_pin_write_fds()
 * and returned through fd_cache_release(). */
struct fd_pin {
    uint32_t ds_id;
    uint32_t stripe;
    uint32_t mirror;
    int      fd;
};

/** Number of entries of @p fileid opened for writing, retired ones
 *  included: a retired entry's fd stays open while a pin remains, and
 *  a write acknowledged through it is unflushed until that close. */
static uint32_t fd_cache_count_write_fds_locked(const struct fd_cache *c,
                                                uint64_t fileid)
{
    uint32_t n = 0;

    for (uint32_t b = 0; b < FD_CACHE_HASH_SZ; b++) {
        for (const struct fd_entry *e = c->hash[b]; e != NULL;
             e = e->hash_next) {
            if (e->fileid == fileid && e->flags == (O_WRONLY | O_CREAT)) {
                n++;
            }
        }
    }
    return n;
}

/** Pin up to @p cap write fds of @p fileid (retired entries included).
 *  Every pin taken MUST be returned with fd_cache_release().
 *  @return the number of pins taken. */
static uint32_t fd_cache_pin_write_fds(struct fd_cache *c, uint64_t fileid,
                                       struct fd_pin *pins, uint32_t cap)
{
    uint32_t n = 0;

    pthread_mutex_lock(&c->lock);
    for (uint32_t b = 0; b < FD_CACHE_HASH_SZ && n < cap; b++) {
        for (struct fd_entry *e = c->hash[b]; e != NULL && n < cap;
             e = e->hash_next) {
            if (e->fileid != fileid || e->flags != (O_WRONLY | O_CREAT)) {
                continue;
            }
            e->refcount++;
            pins[n].ds_id = e->ds_id;
            pins[n].stripe = e->stripe;
            pins[n].mirror = e->mirror;
            pins[n].fd = e->fd;
            n++;
        }
    }
    pthread_mutex_unlock(&c->lock);
    return n;
}

/** fsync every cached write fd of @p fileid (see mds_proxy_flush_fileid
 *  for the semantics).  The fds are pinned across the fsync, which runs
 *  outside the cache lock; an fd whose fsync failed is retired so the
 *  next write reopens the file.  Every fd is tried; the first failure
 *  is returned. */
static enum mds_status fd_cache_fsync_file(struct fd_cache *c, uint64_t fileid)
{
    struct fd_pin *pins;
    uint32_t cap;
    uint32_t n;
    enum mds_status st = MDS_OK;

    pthread_mutex_lock(&c->lock);
    cap = fd_cache_count_write_fds_locked(c, fileid);
    pthread_mutex_unlock(&c->lock);
    if (cap == 0) {
        return MDS_OK;
    }
    pins = calloc(cap, sizeof(*pins));
    if (pins == NULL) {
        return MDS_ERR_NOMEM;
    }
    /* An entry inserted since the count belongs to a write that has
     * not been acknowledged yet; it is not this flush's business. */
    n = fd_cache_pin_write_fds(c, fileid, pins, cap);
    for (uint32_t i = 0; i < n; i++) {
        const struct fd_pin *p = &pins[i];

        if (fsync(p->fd) != 0) {
            char errbuf[128];
            /* GNU strerror_r may return a static string and leave
             * errbuf untouched: use its return value. */
            const char *msg = strerror_r(errno, errbuf, sizeof(errbuf));

            MDS_LOG_WARN(LOG_COMP_MDS,
                         "proxy flush: fsync of %llu_%u_%u on ds %u failed: %s",
                         (unsigned long long)fileid, (unsigned)p->stripe,
                         (unsigned)p->mirror, (unsigned)p->ds_id, msg);
            st = MDS_ERR_IO;
            fd_cache_invalidate_one(c, fileid, p->ds_id, p->stripe, p->mirror,
                                    O_WRONLY | O_CREAT, p->fd);
        }
        fd_cache_release(c, fileid, p->ds_id, p->stripe, p->mirror,
                         O_WRONLY | O_CREAT, p->fd);
    }
    free(pins);
    return st;
}

/* Entries fd_cache_drop_file() closes per pass; a longer list takes
 * another pass over what is left. */
#define FD_DROP_BATCH 64

/** One pass of fd_cache_drop_file() under the lock: retire the live
 *  entries of @p fileid whose open mode is in @p modes.  An unpinned
 *  entry is detached (hash and LRU) and its fd handed back in @p fds
 *  for the caller to close; a pinned one closes at its last release.
 *  Stops after @p cap fds.  @return the number of fds handed back. */
static uint32_t fd_cache_detach_pass(struct fd_cache *c, uint64_t fileid,
                                     enum mds_proxy_drop_mode modes,
                                     int *fds, uint32_t cap)
{
    struct fd_entry *e;
    uint32_t n = 0;

    pthread_mutex_lock(&c->lock);
    e = c->lru_head;
    while (e != NULL && n < cap) {
        struct fd_entry *next = e->lru_next;
        bool wanted = e->fileid == fileid &&
                      (modes == MDS_PROXY_DROP_ALL_FDS ||
                       e->flags == O_RDONLY);

        if (wanted && e->refcount == 0) {
            fdc_lru_unlink(c, e);
            fdc_hash_remove(c, e);
            c->count--;
            fds[n++] = e->fd;
            free(e);
        } else if (wanted) {
            fdc_retire_locked(c, e);
        }
        e = next;
    }
    pthread_mutex_unlock(&c->lock);
    return n;
}

/** Retire every live entry of @p fileid whose open mode is in
 *  @p modes.  Unpinned entries are detached and closed here, outside
 *  the lock, so a close that writes back NFS data does not stall the
 *  cache; pinned entries close at their last release. */
static void fd_cache_drop_file(struct fd_cache *c, uint64_t fileid,
                               enum mds_proxy_drop_mode modes)
{
    int fds[FD_DROP_BATCH];
    uint32_t n;

    do {
        n = fd_cache_detach_pass(c, fileid, modes, fds, FD_DROP_BATCH);
        for (uint32_t i = 0; i < n; i++) {
            if (fds[i] >= 0 && close(fds[i]) != 0) {
                char errbuf[128];
                const char *msg = strerror_r(errno, errbuf, sizeof(errbuf));

                /* On an NFS mount close() reports the writeback
                 * error of the data written through this fd. */
                MDS_LOG_WARN(LOG_COMP_MDS,
                             "proxy fd cache: close of a DS file of %llu "
                             "failed: %s",
                             (unsigned long long)fileid, msg);
            }
        }
    } while (n == FD_DROP_BATCH);
}

/* -----------------------------------------------------------------------
 * Proxy I/O context
 * ----------------------------------------------------------------------- */

/** Proxy I/O context.
 *  mounts[] is direct-indexed by ds_id for O(1) lookup. */
struct mds_proxy_ctx {
    struct ds_mount mounts[MDS_PROXY_MAX_DS];
    struct fd_cache fdc;
    /* FH-capture validation: false (default, from calloc) = opaque
     * server FHs per RFC 8435 §2.1; true = legacy knfsd-only
     * validation (require the 0x01 version byte). */
    bool fh_knfsd_strict;
};

/* -----------------------------------------------------------------------
 * Context lifecycle
 * ----------------------------------------------------------------------- */

enum mds_status mds_proxy_ctx_create(struct mds_proxy_ctx **out)
{
    struct mds_proxy_ctx *ctx = NULL;

    if (out == NULL) {
        return MDS_ERR_INVAL;
}

    ctx = calloc(1, sizeof(*ctx));
    if (ctx == NULL) {
        return MDS_ERR_NOMEM;
    }

    fd_cache_init(&ctx->fdc);
    *out = ctx;
    return MDS_OK;
}

void mds_proxy_ctx_destroy(struct mds_proxy_ctx *ctx)
{
    if (ctx == NULL) { return; }
    fd_cache_destroy(&ctx->fdc);
    free(ctx);
}

void mds_proxy_set_fh_knfsd_strict(struct mds_proxy_ctx *ctx,
                                   bool knfsd_strict)
{
    if (ctx == NULL) {
        return;
    }
    ctx->fh_knfsd_strict = knfsd_strict;
}

/* -----------------------------------------------------------------------
 * DS mount registration
 * ----------------------------------------------------------------------- */

/**
 * Create the {mount}/data subdirectory.
 *
 * Called once per DS at registration, and thereafter only as an ENOENT
 * recovery step in mds_proxy_ensure_ds_file{,_fh}().
 */
static void ds_data_dir_ensure(const char *mount_path)
{
    char dir_path[MDS_MAX_PATH];

    if (mount_path == NULL || mount_path[0] == '\0') {
        return;
    }
    (void)snprintf(dir_path, sizeof(dir_path), "%s/data", mount_path);
    (void)mkdir(dir_path, 0755);  /* Ignore EEXIST. */
}

enum mds_status mds_proxy_mount_set(struct mds_proxy_ctx *ctx,
                                    uint32_t ds_id,
                                    const char *mount_path)
{
    if (ctx == NULL || mount_path == NULL) {
        return MDS_ERR_INVAL;
    }
    if (ds_id >= MDS_PROXY_MAX_DS) {
        return MDS_ERR_NOSPC;
    }

    ctx->mounts[ds_id].ds_id = ds_id;
    (void)snprintf(ctx->mounts[ds_id].path,
             sizeof(ctx->mounts[ds_id].path),
             "%s", mount_path);
    ctx->mounts[ds_id].registered = true;

    /*
     * Best-effort: the NFS mount may not be up yet at registration,
     * in which case this lands on the underlying mountpoint and is
     * shadowed once the mount appears.  The ENOENT retry in both
     * ensure_ds_file*() paths is the backstop.
     */
    ds_data_dir_ensure(mount_path);
    return MDS_OK;
}

void mds_proxy_mount_set_ds_info(struct mds_proxy_ctx *ctx,
                                 uint32_t ds_id,
                                 const char *host,
                                 uint16_t nfs_port,
                                 const char *export_path)
{
    if (ctx == NULL || ds_id >= MDS_PROXY_MAX_DS) {
        return;
    }
    if (host != NULL) {
        (void)snprintf(ctx->mounts[ds_id].host,
                 sizeof(ctx->mounts[ds_id].host), "%s", host);
    }
    ctx->mounts[ds_id].nfs_port = nfs_port;
    if (export_path != NULL) {
        (void)snprintf(ctx->mounts[ds_id].export_path,
                 sizeof(ctx->mounts[ds_id].export_path),
                 "%s", export_path);
    }
}

void mds_proxy_mount_clear(struct mds_proxy_ctx *ctx, uint32_t ds_id)
{
    if (ctx == NULL || ds_id >= MDS_PROXY_MAX_DS) {
        return;
    }
    fd_cache_invalidate_ds(&ctx->fdc, ds_id);
    ctx->mounts[ds_id].registered = false;
    ctx->mounts[ds_id].path[0] = '\0';
}

/* -----------------------------------------------------------------------
 * Internal helpers
 * ----------------------------------------------------------------------- */

/**
 * Find mount path for a given ds_id.
 * Returns NULL if the DS is not registered.
 */
static const char *find_mount(const struct mds_proxy_ctx *ctx, uint32_t ds_id)
{
    if (ds_id >= MDS_PROXY_MAX_DS || !ctx->mounts[ds_id].registered) {
        return NULL;
    }
    return ctx->mounts[ds_id].path;
}

bool mds_proxy_is_mounted(const struct mds_proxy_ctx *ctx, uint32_t ds_id)
{
    if (ctx == NULL) {
        return false;
}
    return find_mount(ctx, ds_id) != NULL;
}


/**
 * Build the DS data file path into @buf.
 *
 * Format: {mount}/data/{fileid}_{stripe}_{mirror}
 *
 * @return 0 on success, -1 if the path would be truncated.
 */
static int build_ds_path(char *buf, size_t buf_len,
                         const char *mount_path,
                         uint64_t fileid,
                         uint32_t stripe,
                         uint32_t mirror)
{
    int n;

    n = snprintf(buf, buf_len,
                 "%s/data/%" PRIu64 "_%u_%u",
                 mount_path, fileid, stripe, mirror);
    if (n < 0 || (size_t)n >= buf_len) {
        return -1;
}
    return 0;
}

/**
 * Open a DS backing file for writing, creating it at mode 0666 if absent.
 *
 * Every DS backing file ends up at 0666. Used both by the normal
 * creation path, mds_proxy_ensure_ds_file{,_fh}() on the prealloc /
 * ds_prepare side, and by the paths that may find the backing file
 * unexpectedly absent and create it themselves -- mds_proxy_write(),
 * mds_proxy_allocate() and mds_proxy_copy_direct().
 *
 * @param path         Full DS file path from build_ds_path().
 * @param extra_flags  Extra open(2) flags OR-ed with O_WRONLY (e.g.
 *                     O_TRUNC).  Must not include O_CREAT or O_EXCL.
 * @return fd >= 0 on success, or -1 with errno set.
 */
static int ds_open_write(const char *path, int extra_flags)
{
    int fd;

    fd = open(path, O_WRONLY | extra_flags);
    if (fd >= 0 || errno != ENOENT) {
        return fd;
    }

    /* Note: open()'s mode argument is masked by the daemon umask. */
    fd = open(path, O_WRONLY | O_CREAT | extra_flags, 0666);
    if (fd >= 0) {
        (void)fchmod(fd, 0666);
    }
    return fd;
}

/**
 * Compute stripe addressing for a single I/O operation.
 *
 * @param offset        Logical file offset.
 * @param stripe_unit   Stripe unit in bytes.
 * @param stripe_count  Number of stripes.
 * @param stripe_idx    Receives which stripe index (0..stripe_count-1).
 * @param local_offset  Receives the DS-file-local byte offset.
 */
static void compute_stripe_addr(uint64_t offset,
                                uint64_t stripe_unit,
                                uint32_t stripe_count,
                                uint32_t *stripe_idx,
                                uint64_t *local_offset)
{
    uint64_t stripe_num;  /* Which logical stripe unit we're in. */

    if (stripe_unit == 0 || stripe_count == 0) {
        *stripe_idx = 0;
        *local_offset = offset;
        return;
    }

    stripe_num = offset / stripe_unit;
    *stripe_idx = (uint32_t)(stripe_num % stripe_count);
    /* Sparse: DS-file offset == logical file offset (see file header). */
    *local_offset = offset;
}

/* -----------------------------------------------------------------------
 * Proxy READ
 * ----------------------------------------------------------------------- */

/*
 * Stripe-map lookup with v9 inline single-stripe fallback.
 *
 * Files created through the inline fast path (MDS_IFLAG_INLINE_STRIPE)
 * store their one DS entry on the inode and have NO stripe-map row, so
 * a bare mds_cat_stripe_map_get returns NOTFOUND.  The proxy I/O paths
 * are the fallback data path when a client cannot (or may not) do
 * DS-direct I/O -- e.g. LAYOUTUNAVAILABLE after a DS health event --
 * and returning NOTFOUND there surfaced to applications as ENOENT on
 * write(2) against a perfectly healthy file.  Synthesize the
 * single-entry map from the inode instead, mirroring the inline fast
 * path in op_layoutget.
 *
 * Caller frees *entries with free() in all cases, same as the raw
 * catalogue call.  Exported for object_length.c, which sizes the one
 * object of such a file on SETATTR(size).
 */
enum mds_status mds_proxy_stripe_map_get(struct mds_catalogue *cat,
                                         uint64_t fileid,
                                         uint32_t *stripe_count,
                                         uint64_t *stripe_unit,
                                         uint32_t *mirror_count,
                                         struct mds_ds_map_entry **entries)
{
    enum mds_status st;
    struct mds_inode inode;
    struct mds_ds_map_entry *e;
    uint32_t fhl;

    st = mds_cat_stripe_map_get(cat, fileid, stripe_count,
                                stripe_unit, mirror_count, entries);
    if (st != MDS_ERR_NOTFOUND) {
        return st;
    }

    st = mds_cat_ns_getattr(cat, fileid, &inode);
    if (st != MDS_OK) {
        return MDS_ERR_NOTFOUND;
    }
    if ((inode.flags & MDS_IFLAG_INLINE_STRIPE) == 0 ||
        inode.inline_fh_len == 0) {
        return MDS_ERR_NOTFOUND;
    }

    e = calloc(1, sizeof(*e));
    if (e == NULL) {
        return MDS_ERR_NOMEM;
    }
    fhl = inode.inline_fh_len;
    if (fhl > MDS_NFS_FH_MAX) {
        fhl = MDS_NFS_FH_MAX;
    }
    e[0].ds_id = inode.inline_ds_id;
    e[0].nfs_fh_len = fhl;
    memcpy(e[0].nfs_fh, inode.inline_fh, fhl);
    *stripe_count = 1;
    *mirror_count = 1;
    *stripe_unit = (inode.stripe_unit > 0) ? inode.stripe_unit : 65536;
    *entries = e;
    return MDS_OK;
}

/* NOLINTNEXTLINE(readability-function-cognitive-complexity) */
enum mds_status mds_proxy_read(const struct mds_proxy_ctx *ctx,
                               struct mds_catalogue *cat,
                               uint64_t fileid,
                               uint64_t logical_size,
                               uint64_t offset,
                               uint32_t count,
                               void *buf,
                               uint32_t *bytes_read,
                               bool *eof)
{
    struct mds_ds_map_entry *entries = NULL;
    uint32_t stripe_count, mirror_count;
    uint64_t stripe_unit;
    enum mds_status st;
    uint32_t total_read = 0;
    uint32_t bounded_count;
    uint8_t *out = buf;

    if (ctx == NULL || cat == NULL || buf == NULL ||
        bytes_read == NULL || eof == NULL) {
        return MDS_ERR_INVAL;
    }

    *bytes_read = 0;
    *eof = false;
    if (offset >= logical_size) {
        *eof = true;
        return MDS_OK;
    }

    bounded_count = count;
    if ((uint64_t)bounded_count > logical_size - offset) {
        bounded_count = (uint32_t)(logical_size - offset);
    }
    if (bounded_count == 0) {
        return MDS_OK;
    }

    /* Look up stripe map via catalogue vtable. */
    st = mds_proxy_stripe_map_get(cat, fileid,
                                &stripe_count, &stripe_unit,
                                &mirror_count, &entries);
    if (st != MDS_OK) {
        return st;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    /*
     * Spanning loop: iterate across stripe boundaries, reading from
     * the correct DS for each stripe unit in sequence.  Each iteration
     * reads at most one stripe_unit's worth of data.
     */
    while (total_read < bounded_count) {
        uint32_t stripe_idx;
        uint64_t local_offset;
        uint32_t chunk;
        uint32_t entry_idx;
        uint32_t m;
        bool read_ok = false;

        compute_stripe_addr(offset + total_read, stripe_unit, stripe_count,
                            &stripe_idx, &local_offset);

        /* Clamp to stripe boundary. */
        chunk = bounded_count - total_read;
        if (stripe_unit > 0) {
            uint64_t remaining = stripe_unit -
                ((offset + total_read) % stripe_unit);
            if ((uint64_t)chunk > remaining) {
                chunk = (uint32_t)remaining;
            }
        }

        /* Mirror failover: try each mirror until one succeeds. */
        for (m = 0; m < mirror_count; m++) {
            const char *mount;
            char path[MDS_MAX_PATH];
            int fd;
            ssize_t nr;

            entry_idx = stripe_idx * mirror_count + m;
            if (entry_idx >= stripe_count * mirror_count) {
                continue;
            }

            mount = find_mount(ctx, entries[entry_idx].ds_id);
            if (mount == NULL) {
                continue;
            }

            if (build_ds_path(path, sizeof(path), mount,
                              fileid, stripe_idx, m) != 0) {
                continue;
            }

            /* Try FD cache first; fall back to open().  The fd returned
             * (cache hit OR cache miss insert) is pinned until we call
             * fd_cache_release() below -- no other thread can close it
             * underneath our pread(). */
            fd = fd_cache_get(&((struct mds_proxy_ctx *)ctx)->fdc,
                              fileid, entries[entry_idx].ds_id,
                              stripe_idx, m, O_RDONLY);
            if (fd < 0) {
                fd = open(path, O_RDONLY);
                if (fd < 0) { continue; }
                if (fd_cache_put(&((struct mds_proxy_ctx *)ctx)->fdc,
                                 fileid, entries[entry_idx].ds_id,
                                 stripe_idx, m, O_RDONLY, fd) != 0) {
                    /* Insert failed -- fd is already closed by put. */
                    continue;
                }
            }

            nr = pread(fd, out + total_read, chunk, (off_t)local_offset);

            if (nr < 0) {
                /* Stale fd -- mark dead (still pinned by us) and drop
                 * our pin.  The deferred close fires inside release
                 * because we were the last pin holder. */
                fd_cache_invalidate_one(
                    &((struct mds_proxy_ctx *)ctx)->fdc,
                    fileid, entries[entry_idx].ds_id,
                    stripe_idx, m, O_RDONLY, fd);
                fd_cache_release(&((struct mds_proxy_ctx *)ctx)->fdc,
                                 fileid, entries[entry_idx].ds_id,
                                 stripe_idx, m, O_RDONLY, fd);
                continue;
            }

            fd_cache_release(&((struct mds_proxy_ctx *)ctx)->fdc,
                             fileid, entries[entry_idx].ds_id,
                             stripe_idx, m, O_RDONLY, fd);

            /*
             * A short successful read is a sparse hole, not logical EOF:
             * DS files hold only their own stripe units, so a missing
             * extent must not conceal valid data in later stripes.
             */
            if ((uint32_t)nr < chunk) {
                memset(out + total_read + nr, 0, chunk - (uint32_t)nr);
            }
            total_read += chunk;
            read_ok = true;
            break;  /* Success -- move to next stripe. */
        }

        if (!read_ok) {
            /* All mirrors failed for this stripe. */
            if (total_read > 0) {
                goto done;  /* Return what we have so far. */
            }
            free(entries);
            return MDS_ERR_IO;
        }
    }

done:
    free(entries);
    *bytes_read = total_read;
    *eof = (offset + total_read >= logical_size);
    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Proxy WRITE
 * ----------------------------------------------------------------------- */

/* NOLINTNEXTLINE(readability-function-cognitive-complexity) */
enum mds_status mds_proxy_write(const struct mds_proxy_ctx *ctx,
                                struct mds_catalogue *cat,
                                uint64_t fileid,
                                uint64_t offset,
                                const void *data,
                                uint32_t data_len,
                                uint32_t *bytes_written)
{
    struct mds_ds_map_entry *entries = NULL;
    uint32_t stripe_count, mirror_count;
    uint64_t stripe_unit;
    enum mds_status st;
    uint32_t total_written = 0;

    if (ctx == NULL || cat == NULL || data == NULL || bytes_written == NULL) {
        return MDS_ERR_INVAL;
    }

    *bytes_written = 0;

    /* Look up stripe map via catalogue vtable. */
    st = mds_proxy_stripe_map_get(cat, fileid,
                                &stripe_count, &stripe_unit,
                                &mirror_count, &entries);
    if (st != MDS_OK) {
        return st;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    /*
     * Spanning loop: iterate across stripe boundaries, writing to
     * every mirror of each stripe unit in sequence.
     */
    while (total_written < data_len) {
        uint32_t stripe_idx;
        uint64_t local_offset;
        uint32_t chunk;
        uint32_t m;

        compute_stripe_addr(offset + total_written, stripe_unit,
                            stripe_count, &stripe_idx, &local_offset);

        /* Clamp to stripe boundary. */
        chunk = data_len - total_written;
        if (stripe_unit > 0) {
            uint64_t remaining = stripe_unit -
                ((offset + total_written) % stripe_unit);
            if ((uint64_t)chunk > remaining) {
                chunk = (uint32_t)remaining;
            }
        }

        /* Write to every mirror of this stripe. */
        for (m = 0; m < mirror_count; m++) {
            uint32_t entry_idx = stripe_idx * mirror_count + m;
            const char *mount;
            char path[MDS_MAX_PATH];
            int fd;
            ssize_t nw;

            if (entry_idx >= stripe_count * mirror_count) {
                free(entries);
                return MDS_ERR_IO;
            }

            mount = find_mount(ctx, entries[entry_idx].ds_id);
            if (mount == NULL) {
                free(entries);
                return MDS_ERR_NOTFOUND;
            }

            if (build_ds_path(path, sizeof(path), mount,
                              fileid, stripe_idx, m) != 0) {
                free(entries);
                return MDS_ERR_IO;
            }

            /* Try FD cache first; fall back to open().  Returned fd is
             * pinned until fd_cache_release() below. */
            fd = fd_cache_get(&((struct mds_proxy_ctx *)ctx)->fdc,
                              fileid, entries[entry_idx].ds_id,
                              stripe_idx, m, O_WRONLY | O_CREAT);
            if (fd < 0) {
                fd = ds_open_write(path, 0);
                if (fd < 0) {
                    free(entries);
                    return MDS_ERR_IO;
                }
                if (fd_cache_put(&((struct mds_proxy_ctx *)ctx)->fdc,
                                 fileid, entries[entry_idx].ds_id,
                                 stripe_idx, m, O_WRONLY | O_CREAT,
                                 fd) != 0) {
                    /* Insert failed -- fd already closed by put. */
                    free(entries);
                    return MDS_ERR_IO;
                }
            }

            nw = pwrite(fd, (const uint8_t *)data + total_written,
                        chunk, (off_t)local_offset);

            if (nw < 0 || (uint32_t)nw != chunk) {
                fd_cache_invalidate_one(
                    &((struct mds_proxy_ctx *)ctx)->fdc,
                    fileid, entries[entry_idx].ds_id,
                    stripe_idx, m, O_WRONLY | O_CREAT, fd);
                fd_cache_release(&((struct mds_proxy_ctx *)ctx)->fdc,
                                 fileid, entries[entry_idx].ds_id,
                                 stripe_idx, m, O_WRONLY | O_CREAT, fd);
                free(entries);
                return MDS_ERR_IO;
            }

            fd_cache_release(&((struct mds_proxy_ctx *)ctx)->fdc,
                             fileid, entries[entry_idx].ds_id,
                             stripe_idx, m, O_WRONLY | O_CREAT, fd);
        }

        total_written += chunk;
    }

    free(entries);
    *bytes_written = total_written;
    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * DS file creation helper
 * ----------------------------------------------------------------------- */

enum mds_status mds_proxy_ensure_ds_file(const struct mds_proxy_ctx *ctx,
                                         uint32_t ds_id,
                                         uint64_t fileid,
                                         uint32_t stripe,
                                         uint32_t mirror)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];
    int fd;

    if (ctx == NULL) {
        return MDS_ERR_INVAL;
}

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
}

    /* {mount}/data is created once per DS at registration
     * (mds_proxy_mount_set); the ENOENT retry below is the only
     * thing that recreates it. */
    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
}

    /*
     * Mode 0666: the DS backing file must be writable by whatever
     * AUTH_SYS uid the client presents, which for an ordinary
     * workload is not root.  ds_open_write() sets the mode when it
     * creates the file; an existing file already carries it.
     */
    fd = ds_open_write(file_path, 0);
    if (fd < 0 && errno == ENOENT) {
        /* {mount}/data should always exist -- DS provisioning creates
         * it and registration recreates it.  If ENOENT, then maybe
         * the DS is not mounted, and {mount} is an ordinary local
         * directory: the retry below then creates the backing file on
         * the MDS's own disk while the catalogue records it as living
         * on the DS.  Nothing here distinguishes that from a
         * genuinely missing subdirectory on a healthy mount. */
        ds_data_dir_ensure(mount);
        fd = ds_open_write(file_path, 0);
    }
    if (fd < 0) {
        return MDS_ERR_IO;
    }
    close(fd);
    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * name_to_handle_at() FH extraction (primary, ~0.01ms syscall)
 *
 * On an NFS mount, name_to_handle_at() returns the Linux NFS client's own
 * export handle (fs/nfs/export.c, nfs_encode_fh()), which embeds the DS
 * server's opaque FH.  This avoids an NFS3 RPC on a new TCP connection.
 *
 *   f_handle[0..7]   : u32 fileid high, u32 fileid low (client inode)
 *   f_handle[8..11]  : u32 i_mode & S_IFMT (inode type)
 *   f_handle[12..13] : u16 server FH size (struct nfs_fh.size)
 *   f_handle[14..]   : raw server FH bytes, zero-padded to 4 bytes
 *
 * All fields are in host byte order.  The handle type the client
 * reports is the handle length in 32-bit words, 3 + ceil((2 + size) / 4),
 * so it follows the DS server's FH size rather than the kernel release:
 * 11 for a 28-byte FH (ext4 or XFS export root), 12 for 32, 13 for 36,
 * 14 for 40 (a sub-directory export on XFS), 15 for NetApp's 44 bytes.
 * The kernel's own decoder (nfs_fh_to_dentry()) accepts a handle only when
 * its type equals that computed length; the extractor below applies the
 * same rule and also checks bounds, length and inode type, so a handle
 * produced by any other filesystem is rejected and the caller falls back
 * to the NFS3 RPC.
 * ----------------------------------------------------------------------- */

/** Words before the embedded struct nfs_fh (fileid hi, fileid lo, type). */
#define NFS_VFS_FH_WRAPPER_WORDS 3U

/** Byte offset of the inode-type word within f_handle. */
#define NFS_VFS_FH_TYPE_OFFSET 8U

/** Byte offset of the nfs_fh.size field within f_handle. */
#define NFS_VFS_FH_SIZE_OFFSET 12U

/** Byte offset of the server FH data within f_handle. */
#define NFS_VFS_FH_DATA_OFFSET 14U

/** Largest handle the kernel will encode or decode (MAX_HANDLE_SZ). */
#define NFS_VFS_FH_MAX_BYTES 128U

/** Smallest well-formed handle: the wrapper plus one word of nfs_fh. */
#define NFS_VFS_FH_MIN_BYTES ((NFS_VFS_FH_WRAPPER_WORDS + 1U) * 4U)

int mds_proxy_extract_server_fh(const uint8_t *f_handle,
                                uint32_t handle_bytes,
                                int handle_type,
                                bool knfsd_strict,
                                uint8_t *fh_out, uint32_t fh_cap,
                                uint32_t *fh_len)
{
    uint32_t inode_type;
    uint16_t server_fh_size;
    uint32_t expected_bytes;

    if (f_handle == NULL || fh_out == NULL || fh_len == NULL) {
        return -1;
    }

    /* Bounds: a whole number of 32-bit words, never above MAX_HANDLE_SZ. */
    if (handle_bytes < NFS_VFS_FH_MIN_BYTES ||
        handle_bytes > NFS_VFS_FH_MAX_BYTES ||
        (handle_bytes % 4U) != 0U) {
        return -1;
    }

    /* Type: the NFS client reports its handle length in words. */
    if (handle_type < 0 || (uint32_t)handle_type != handle_bytes / 4U) {
        return -1;
    }

    /* DS data files are regular files; anything else is not our layout. */
    memcpy(&inode_type, &f_handle[NFS_VFS_FH_TYPE_OFFSET], sizeof(inode_type));
    if (inode_type != (uint32_t)S_IFREG) {
        return -1;
    }

    memcpy(&server_fh_size, &f_handle[NFS_VFS_FH_SIZE_OFFSET],
           sizeof(server_fh_size));
    if (server_fh_size == 0U || server_fh_size > fh_cap) {
        return -1;
    }

    /* Length: exactly the wrapper plus the padded struct nfs_fh. */
    expected_bytes = 4U * (NFS_VFS_FH_WRAPPER_WORDS +
                           (2U + (uint32_t)server_fh_size + 3U) / 4U);
    if (expected_bytes != handle_bytes) {
        return -1;
    }

    /*
     * The server FH is OPAQUE (RFC 8435 §2.1): flex-files layouts
     * hand these bytes to the client verbatim, so the MDS must not
     * interpret them.  knfsd (0x01 version byte first), NetApp
     * ONTAP (44-byte v3 FHs leading with the n3_utility version/flags
     * byte), and any other server all pass the default path.  The
     * optional strict mode pins the legacy Linux-knfsd version byte
     * for all-knfsd deployments (ds_fh_format = knfsd).
     */
    if (knfsd_strict &&
        f_handle[NFS_VFS_FH_DATA_OFFSET] != 0x01) {
        return -1;
    }

    memcpy(fh_out, &f_handle[NFS_VFS_FH_DATA_OFFSET], server_fh_size);
    *fh_len = (uint32_t)server_fh_size;
    return 0;
}

/** Outcome of one name_to_handle_at() capture attempt. */
enum fh_capture_result {
    FH_CAPTURE_OK = 0,
    FH_CAPTURE_SYSCALL_FAILED,  /**< name_to_handle_at() failed; errno set. */
    FH_CAPTURE_UNSUPPORTED      /**< Handle is not the NFS client format. */
};

/**
 * Extract the DS server FH via name_to_handle_at().
 *
 * @param path          Local filesystem path to the DS data file.
 * @param knfsd_strict  Require the legacy knfsd 0x01 first FH byte.
 * @param fh_out        Receives raw server FH bytes.
 * @param fh_cap        Capacity of fh_out.
 * @param fh_len        Receives actual FH length.
 * @param handle_type   Receives the reported handle type (diagnostics).
 * @param handle_bytes  Receives the reported handle length (diagnostics).
 * @return FH_CAPTURE_OK, or why the caller must fall back to the RPC.
 */
static enum fh_capture_result proxy_name_to_handle(const char *path,
                                                   bool knfsd_strict,
                                                   uint8_t *fh_out,
                                                   uint32_t fh_cap,
                                                   uint32_t *fh_len,
                                                   int *handle_type,
                                                   uint32_t *handle_bytes)
{
    /* file_handle: handle_bytes(4) + handle_type(4) + f_handle[]; the
     * buffer is aligned for the struct it is accessed through. */
    _Alignas(struct file_handle) uint8_t buf[sizeof(struct file_handle) +
                                             NFS_VFS_FH_MAX_BYTES];
    struct file_handle *fh = (struct file_handle *)buf;
    int mount_id = 0;

    *handle_type = -1;
    *handle_bytes = 0;
    fh->handle_bytes = NFS_VFS_FH_MAX_BYTES;

    if (name_to_handle_at(AT_FDCWD, path, fh, &mount_id, 0) != 0) {
        return FH_CAPTURE_SYSCALL_FAILED;
    }
    *handle_type = fh->handle_type;
    *handle_bytes = (uint32_t)fh->handle_bytes;

    if (mds_proxy_extract_server_fh(fh->f_handle,
                                    (uint32_t)fh->handle_bytes,
                                    fh->handle_type, knfsd_strict,
                                    fh_out, fh_cap, fh_len) != 0) {
        return FH_CAPTURE_UNSUPPORTED;
    }
    return FH_CAPTURE_OK;
}

/*
 * Primary path of mds_proxy_ensure_ds_file_fh: create the file on the
 * local NFS mount and extract the server FH with name_to_handle_at().
 * Returns true on success; false when the caller must fall back to
 * the NFS3 RPC path (path/open failure silently, handle failure with
 * a warning).
 */
static bool ensure_ds_file_fh_syscall(const struct mds_proxy_ctx *ctx,
                                      const char *mount, uint64_t fileid,
                                      uint32_t stripe, uint32_t mirror,
                                      uint8_t *fh_out, uint32_t *fh_len)
{
    char file_path[MDS_MAX_PATH];
    int fd;
    struct timespec t0, t1, t2;
    enum fh_capture_result res;
    int handle_type;
    uint32_t handle_bytes;
    int saved_errno;

    clock_gettime(CLOCK_MONOTONIC, &t0);

    /* Create the file if absent, at mode 0666; see the mode
     * rationale in mds_proxy_ensure_ds_file above. */
    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return false;
    }
    fd = ds_open_write(file_path, 0);
    /* See the ENOENT note in mds_proxy_ensure_ds_file above: this
     * recovers a missing {mount}/data, but does not distinguish an
     * unmounted DS from a healthy mount whose subdirectory went
     * away. */
    if (fd < 0 && errno == ENOENT) {
        ds_data_dir_ensure(mount);
        fd = ds_open_write(file_path, 0);
    }
    if (fd < 0) {
        return false;
    }
    close(fd);

    clock_gettime(CLOCK_MONOTONIC, &t1);

    /* Extract server FH via syscall. */
    errno = 0;
    res = proxy_name_to_handle(file_path, ctx->fh_knfsd_strict,
                               fh_out, *fh_len, fh_len,
                               &handle_type, &handle_bytes);
    saved_errno = errno;
    if (res == FH_CAPTURE_OK) {
        clock_gettime(CLOCK_MONOTONIC, &t2);
        {
            int64_t open_us = (t1.tv_sec - t0.tv_sec) * 1000000LL
                + (t1.tv_nsec - t0.tv_nsec) / 1000LL;
            int64_t nth_us = (t2.tv_sec - t1.tv_sec) * 1000000LL
                + (t2.tv_nsec - t1.tv_nsec) / 1000LL;
            MDS_LOG_DEBUG(LOG_COMP_MDS,
                "FH_TIMING syscall: open=%" PRId64 "us nth=%" PRId64
                "us total=%" PRId64 "us",
                open_us, nth_us, open_us + nth_us);
        }
        return true;
    }
    /* No usable handle from the syscall -- fall through to RPC. */
    if (res == FH_CAPTURE_UNSUPPORTED) {
        MDS_LOG_WARN(LOG_COMP_MDS,
            "ensure_ds_file_fh: file handle not in the NFS client format "
            "(path=%s type=%d bytes=%u) -- falling back to NFS3 RPC",
            file_path, handle_type, (unsigned)handle_bytes);
    } else {
        MDS_LOG_WARN(LOG_COMP_MDS,
            "ensure_ds_file_fh: name_to_handle_at failed "
            "(path=%s errno=%d) -- falling back to NFS3 RPC",
            file_path, saved_errno);
    }
    return false;
}

/* Fallback path of mds_proxy_ensure_ds_file_fh: NFS3 MOUNT + LOOKUP
 * RPC to the DS. */
static enum mds_status ensure_ds_file_fh_rpc(const struct mds_proxy_ctx *ctx,
                                             uint32_t ds_id, uint64_t fileid,
                                             uint32_t stripe, uint32_t mirror,
                                             uint8_t *fh_out,
                                             uint32_t *fh_len)
{
    char rel_path[256];
    const char *host = ctx->mounts[ds_id].host;
    uint16_t nfs_port = ctx->mounts[ds_id].nfs_port;
    const char *export_path = ctx->mounts[ds_id].export_path;
    struct timespec tr0, tr1;

    if (host[0] == '\0' || export_path[0] == '\0' || nfs_port == 0) {
        MDS_LOG_WARN(LOG_COMP_MDS,
            "ensure_ds_file_fh: NFS3 RPC fallback unavailable "
            "(ds=%u host='%s' export='%s' port=%u)",
            (unsigned)ds_id, host, export_path,
            (unsigned)nfs_port);
        return MDS_ERR_INVAL;
    }

    (void)snprintf(rel_path, sizeof(rel_path),
                   "data/%" PRIu64 "_%u_%u", fileid, stripe, mirror);

    clock_gettime(CLOCK_MONOTONIC, &tr0);
    if (ds_nfs3_lookup_fh(host, nfs_port, export_path,
                          rel_path, 1, fh_out, fh_len, 3000) != 0) {
        MDS_LOG_WARN(LOG_COMP_MDS,
            "ensure_ds_file_fh: NFS3 RPC FH lookup failed "
            "(ds=%u host=%s export=%s rel=%s)",
            (unsigned)ds_id, host, export_path, rel_path);
        return MDS_ERR_IO;
    }
    clock_gettime(CLOCK_MONOTONIC, &tr1);
    {
        int64_t rpc_us = (tr1.tv_sec - tr0.tv_sec) * 1000000LL
            + (tr1.tv_nsec - tr0.tv_nsec) / 1000LL;
        MDS_LOG_DEBUG(LOG_COMP_MDS,
            "FH_TIMING rpc_fallback: %" PRId64 "us", rpc_us);
    }
    return MDS_OK;
}

/**
 * Ensure a DS data file exists and return its NFS file handle.
 *
 * Primary path: create the file via the local NFS mount, then
 * extract the server FH with name_to_handle_at() (~0.01ms).
 *
 * Fallback: if name_to_handle_at() fails, or the handle is not in the
 * NFS client's format (e.g. the DS is not mounted), fall back to NFS3
 * MOUNT + LOOKUP RPC on a new TCP connection.
 *
 * Every call is counted in g_branch_metrics.ds_fh_capture_{syscall,
 * rpc,failed}.
 *
 * @param ctx       Proxy context.
 * @param ds_id     Data server ID.
 * @param fileid    MDS file ID.
 * @param stripe    Stripe index.
 * @param mirror    Mirror index.
 * @param fh_out    Receives NFS file handle bytes.
 * @param fh_len    In: capacity of fh_out.  Out: actual handle length.
 * @return MDS_OK on success.
 */
enum mds_status mds_proxy_ensure_ds_file_fh(
    const struct mds_proxy_ctx *ctx,
    uint32_t ds_id, uint64_t fileid,
    uint32_t stripe, uint32_t mirror,
    uint8_t *fh_out, uint32_t *fh_len)
{
    const char *mount;
    enum mds_status st;

    if (ctx == NULL || fh_out == NULL || fh_len == NULL) {
        return MDS_ERR_INVAL;
    }
    if (ds_id >= MDS_PROXY_MAX_DS || !ctx->mounts[ds_id].registered) {
        return MDS_ERR_NOTFOUND;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);

    /*
     * Primary path: name_to_handle_at() on the local NFS mount.
     * Requires the DS to be NFS-mounted on the MDS.
     */
    if (mount != NULL &&
        ensure_ds_file_fh_syscall(ctx, mount, fileid, stripe, mirror,
                                  fh_out, fh_len)) {
        atomic_fetch_add_explicit(&g_branch_metrics.ds_fh_capture_syscall,
                                  1, memory_order_relaxed);
        return MDS_OK;
    }

    /* Fallback: NFS3 MOUNT + LOOKUP RPC to the DS. */
    st = ensure_ds_file_fh_rpc(ctx, ds_id, fileid, stripe, mirror,
                               fh_out, fh_len);
    atomic_fetch_add_explicit(st == MDS_OK
                                  ? &g_branch_metrics.ds_fh_capture_rpc
                                  : &g_branch_metrics.ds_fh_capture_failed,
                              1, memory_order_relaxed);
    return st;
}

enum mds_status mds_proxy_ds_file_fh_lookup(
    const struct mds_proxy_ctx *ctx,
    uint32_t ds_id, uint64_t fileid,
    uint32_t stripe, uint32_t mirror,
    uint8_t *fh_out, uint32_t *fh_len)
{
    char file_path[MDS_MAX_PATH];
    const char *mount;
    enum fh_capture_result res;
    int handle_type;
    uint32_t handle_bytes;
    int saved_errno;

    if (ctx == NULL || fh_out == NULL || fh_len == NULL || *fh_len == 0) {
        return MDS_ERR_INVAL;
    }
    if (ds_id >= MDS_PROXY_MAX_DS || !ctx->mounts[ds_id].registered) {
        return MDS_ERR_NOTFOUND;
    }
    mount = find_mount(ctx, ds_id);
    if (mount == NULL ||
        build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_NOTFOUND;
    }

    errno = 0;
    res = proxy_name_to_handle(file_path, ctx->fh_knfsd_strict,
                               fh_out, *fh_len, fh_len,
                               &handle_type, &handle_bytes);
    saved_errno = errno;
    if (res == FH_CAPTURE_OK) {
        return MDS_OK;
    }
    if (res == FH_CAPTURE_UNSUPPORTED) {
        return MDS_ERR_NOSUPPORT;
    }
    return (saved_errno == ENOENT || saved_errno == ESTALE)
               ? MDS_ERR_NOTFOUND : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Parallel batch FH capture (wide pre-warm).
 *
 * A wide HPC CREATE needs stripe_count * mirror_count DS files created
 * and FH-captured before the catalogue commit.  Sequential capture
 * costs one NFS round-trip per slot on the OPEN(CREATE) critical path
 * (measured: mdtest-easy on a 4-stripe HPC dir ran at ~28% of the
 * non-HPC create rate).  The slots are independent -- different DS
 * files, usually different DSes -- so capture them with a bounded
 * fork-join: worker threads pull slot indices from an atomic cursor,
 * each writes only its own entries[i], and everything is joined before
 * return.  See the header comment for the thread-safety argument.
 * ----------------------------------------------------------------------- */

/* Fan-out ceiling, including the calling thread.  4-stripe lab files
 * use one thread per slot; a 128-stripe file runs 16 slots per
 * thread.  Bounded so a create burst on a 16-worker daemon cannot
 * explode into thousands of transient threads. */
#define MDS_PROXY_FH_CAPTURE_THREADS 8U

struct fh_batch_ctx {
    const struct mds_proxy_ctx *proxy;
    struct mds_ds_map_entry    *entries;
    uint64_t                    fileid;
    uint32_t                    stripe_count;
    uint32_t                    n;
    _Atomic uint32_t            next;    /**< Slot dispenser. */
    _Atomic uint32_t            failed;  /**< Slots without an FH. */
};

static void *fh_batch_worker(void *arg)
{
    struct fh_batch_ctx *b = arg;

    for (;;) {
        uint32_t i = atomic_fetch_add_explicit(&b->next, 1U,
                                               memory_order_relaxed);
        if (i >= b->n) {
            break;
        }
        {
            uint32_t stripe = i % b->stripe_count;
            uint32_t mirror = i / b->stripe_count;
            uint32_t fh_len = (uint32_t)sizeof(b->entries[i].nfs_fh);
            enum mds_status st;

            st = mds_proxy_ensure_ds_file_fh(b->proxy,
                                             b->entries[i].ds_id,
                                             b->fileid, stripe, mirror,
                                             b->entries[i].nfs_fh,
                                             &fh_len);
            if (st == MDS_OK && fh_len > 0 &&
                fh_len <= sizeof(b->entries[i].nfs_fh)) {
                b->entries[i].nfs_fh_len = fh_len;
            } else {
                b->entries[i].nfs_fh_len = 0;
                atomic_fetch_add_explicit(&b->failed, 1U,
                                          memory_order_relaxed);
            }
        }
    }
    return NULL;
}

uint32_t mds_proxy_ensure_ds_file_fh_batch(
    const struct mds_proxy_ctx *ctx,
    uint64_t fileid,
    uint32_t stripe_count,
    struct mds_ds_map_entry *entries,
    uint32_t n)
{
    struct fh_batch_ctx b;
    pthread_t tids[MDS_PROXY_FH_CAPTURE_THREADS];
    uint32_t spawned = 0;
    uint32_t want;

    if (ctx == NULL || entries == NULL || n == 0 || stripe_count == 0) {
        return n;  /* Nothing capturable: every slot counts as failed. */
    }

    b.proxy = ctx;
    b.entries = entries;
    b.fileid = fileid;
    b.stripe_count = stripe_count;
    b.n = n;
    atomic_store_explicit(&b.next, 0U, memory_order_relaxed);
    atomic_store_explicit(&b.failed, 0U, memory_order_relaxed);

    /* The calling thread is worker 0; spawn up to cap-1 helpers, and
     * never more than n-1 (a helper with no slot would exit at once).
     * pthread_create failure is non-fatal: whatever spawned (possibly
     * nothing) plus the calling thread still drains every slot. */
    want = (n < MDS_PROXY_FH_CAPTURE_THREADS)
               ? n : MDS_PROXY_FH_CAPTURE_THREADS;
    for (spawned = 0; spawned + 1U < want; spawned++) {
        if (pthread_create(&tids[spawned], NULL,
                           fh_batch_worker, &b) != 0) {
            break;
        }
    }

    (void)fh_batch_worker(&b);

    for (uint32_t t = 0; t < spawned; t++) {
        (void)pthread_join(tids[t], NULL);
    }

    return atomic_load_explicit(&b.failed, memory_order_relaxed);
}

enum mds_status mds_proxy_write_direct(const struct mds_proxy_ctx *ctx,
                                        uint32_t ds_id,
                                        uint64_t fileid,
                                        uint32_t stripe,
                                        uint32_t mirror,
                                        uint64_t offset,
                                        const void *data,
                                        uint32_t data_len)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];
    int fd;
    ssize_t nw;

    if (ctx == NULL || (data == NULL && data_len > 0)) {
        return MDS_ERR_INVAL;
}

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
}

    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
}

    fd = open(file_path, O_WRONLY);
    if (fd < 0) {
        return MDS_ERR_IO;
}

    nw = pwrite(fd, data, data_len, (off_t)offset);
    if (close(fd) != 0) {
        /* On an NFS mount close() writes the data back and commits
         * it on the data server; its failure is the write's failure. */
        return MDS_ERR_IO;
    }

    return (nw == (ssize_t)data_len) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Per-file flush and fd drop (proxy WRITE stability, COMMIT, OPEN, CLOSE)
 * ----------------------------------------------------------------------- */

enum mds_status mds_proxy_flush_fileid(struct mds_proxy_ctx *ctx,
                                       uint64_t fileid)
{
    if (ctx == NULL) {
        return MDS_ERR_INVAL;
    }
    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);
    return fd_cache_fsync_file(&ctx->fdc, fileid);
}

void mds_proxy_fd_cache_drop_file(struct mds_proxy_ctx *ctx, uint64_t fileid,
                                  enum mds_proxy_drop_mode modes)
{
    if (ctx == NULL) {
        return;
    }
    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);
    fd_cache_drop_file(&ctx->fdc, fileid, modes);
}

/* -----------------------------------------------------------------------
 * NFSv4.2 proxy helpers -- shared stripe resolver
 *
 * Opens the DS data file for a given fileid at stripe 0, mirror 0
 * and returns the fd.  Caller must close() when done.
 * ----------------------------------------------------------------------- */

/**
 * Open the DS data file for a given fileid+offset.
 *
 * If @a pre_entries is non-NULL, uses those instead of fetching from
 * the catalogue (avoids redundant RonDB round-trip).
 */
static int open_ds_file_ex(const struct mds_proxy_ctx *ctx,
                           struct mds_catalogue *cat,
                           uint64_t fileid, uint64_t offset,
                           int open_flags,
                           const struct mds_ds_map_entry *pre_entries,
                           uint32_t pre_sc, uint64_t pre_su, uint32_t pre_mc,
                           uint32_t *out_stripe_idx,
                           uint64_t *out_local_offset)
{
    struct mds_ds_map_entry *fetched = NULL;
    const struct mds_ds_map_entry *entries;
    uint32_t stripe_count, mirror_count;
    uint64_t stripe_unit;
    uint32_t stripe_idx, entry_idx;
    uint64_t local_offset;
    const char *mount;
    char path[MDS_MAX_PATH];
    int fd;

    if (pre_entries != NULL) {
        entries = pre_entries;
        stripe_count = pre_sc;
        stripe_unit = pre_su;
        mirror_count = pre_mc;
    } else {
        enum mds_status st = mds_proxy_stripe_map_get(
            cat, fileid, &stripe_count, &stripe_unit,
            &mirror_count, &fetched);
        if (st != MDS_OK) { return -1; }
        entries = fetched;
    }

    compute_stripe_addr(offset, stripe_unit, stripe_count,
                        &stripe_idx, &local_offset);

    entry_idx = stripe_idx * mirror_count;
    if (entry_idx >= stripe_count * mirror_count) {
        free(fetched);
        return -1;
    }

    mount = find_mount(ctx, entries[entry_idx].ds_id);
    if (mount == NULL) {
        free(fetched);
        return -1;
    }

    if (build_ds_path(path, sizeof(path), mount,
                      fileid, stripe_idx, 0) != 0) {
        free(fetched);
        return -1;
    }

    free(fetched);

    fd = open(path, open_flags, 0666);
    if (fd < 0) { return -1; }

    if (out_stripe_idx != NULL) {
        *out_stripe_idx = stripe_idx;
    }
    if (out_local_offset != NULL) {
        *out_local_offset = local_offset;
    }
    return fd;
}

/** Legacy wrapper -- fetches stripe map from catalogue. */
static int open_ds_file(const struct mds_proxy_ctx *ctx,
                        struct mds_catalogue *cat,
                        uint64_t fileid, uint64_t offset,
                        int open_flags,
                        uint32_t *out_stripe_idx,
                        uint64_t *out_local_offset)
{
    return open_ds_file_ex(ctx, cat, fileid, offset, open_flags,
                           NULL, 0, 0, 0,
                           out_stripe_idx, out_local_offset);
}

/* -----------------------------------------------------------------------
 * Proxy ALLOCATE
 * ----------------------------------------------------------------------- */

enum mds_status mds_proxy_allocate(const struct mds_proxy_ctx *ctx,
                                   struct mds_catalogue *cat,
                                   uint64_t fileid,
                                   uint64_t offset,
                                   uint64_t length)
{
    struct mds_ds_map_entry *entries = NULL;
    uint32_t stripe_count, mirror_count;
    uint64_t stripe_unit;
    uint32_t stripe_idx, m;
    uint64_t local_offset;
    enum mds_status st;

    if (ctx == NULL || cat == NULL) {
        return MDS_ERR_INVAL;
}

    st = mds_proxy_stripe_map_get(cat, fileid,
                                 &stripe_count, &stripe_unit,
                                 &mirror_count, &entries);
    if (st != MDS_OK) {
        return st;
}

    compute_stripe_addr(offset, stripe_unit, stripe_count,
                        &stripe_idx, &local_offset);

    /* Apply fallocate to every mirror of the target stripe. */
    for (m = 0; m < mirror_count; m++) {
        uint32_t entry_idx = stripe_idx * mirror_count + m;
        const char *mount;
        char path[MDS_MAX_PATH];
        int fd, rc;

        if (entry_idx >= stripe_count * mirror_count) {
            free(entries);
            return MDS_ERR_IO;
        }

        mount = find_mount(ctx, entries[entry_idx].ds_id);
        if (mount == NULL) {
            free(entries);
            return MDS_ERR_NOTFOUND;
        }

        if (build_ds_path(path, sizeof(path), mount,
                          fileid, stripe_idx, m) != 0) {
            free(entries);
            return MDS_ERR_IO;
        }

        fd = ds_open_write(path, 0);
        if (fd < 0) {
            free(entries);
            return MDS_ERR_IO;
        }

        rc = posix_fallocate(fd, (off_t)local_offset, (off_t)length);
        close(fd);

        if (rc != 0) {
            free(entries);
            return (rc == ENOSPC) ? MDS_ERR_NOSPC : MDS_ERR_IO;
        }
    }

    free(entries);
    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Proxy DEALLOCATE
 * ----------------------------------------------------------------------- */

enum mds_status mds_proxy_deallocate(const struct mds_proxy_ctx *ctx,
                                     struct mds_catalogue *cat,
                                     uint64_t fileid,
                                     uint64_t offset,
                                     uint64_t length)
{
    struct mds_ds_map_entry *entries = NULL;
    uint32_t stripe_count, mirror_count;
    uint64_t stripe_unit;
    uint32_t stripe_idx, m;
    uint64_t local_offset;
    enum mds_status st;

    if (ctx == NULL || cat == NULL) {
        return MDS_ERR_INVAL;
}

    st = mds_proxy_stripe_map_get(cat, fileid,
                                 &stripe_count, &stripe_unit,
                                 &mirror_count, &entries);
    if (st != MDS_OK) {
        return st;
}

    compute_stripe_addr(offset, stripe_unit, stripe_count,
                        &stripe_idx, &local_offset);

    /* Punch hole on every mirror of the target stripe. */
    for (m = 0; m < mirror_count; m++) {
        uint32_t entry_idx = stripe_idx * mirror_count + m;
        const char *mount;
        char path[MDS_MAX_PATH];
        int fd, rc;

        if (entry_idx >= stripe_count * mirror_count) {
            free(entries);
            return MDS_ERR_IO;
        }

        mount = find_mount(ctx, entries[entry_idx].ds_id);
        if (mount == NULL) {
            free(entries);
            return MDS_ERR_NOTFOUND;
        }

        if (build_ds_path(path, sizeof(path), mount,
                          fileid, stripe_idx, m) != 0) {
            free(entries);
            return MDS_ERR_IO;
        }

        fd = open(path, O_WRONLY, 0666);
        if (fd < 0) {
            free(entries);
            return MDS_ERR_IO;
        }

        rc = fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
                       (off_t)local_offset, (off_t)length);
        close(fd);

        if (rc != 0) {
            free(entries);
            return MDS_ERR_IO;
        }
    }

    free(entries);
    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Proxy SEEK
 * ----------------------------------------------------------------------- */

/*
 * Find the next logical DATA or HOLE byte within one DS stripe unit.
 *
 * SEEK_DATA and SEEK_HOLE report filesystem allocation extents, which are
 * block-granular. A small write can therefore make SEEK_DATA report the
 * beginning of its allocation block rather than the logical write offset.
 * The proxy path derives its logical sparse view from DS content: nonzero
 * bytes are data and zero-filled bytes are holes. This matches
 * mds_proxy_read(), which zero-fills short DS reads.
 *
 * Returns 1 when a matching byte is found, 0 when this range has no match,
 * or -1 on I/O error.
 */
static int proxy_find_content_byte(int fd, uint64_t start, uint64_t end,
                                   uint32_t what, uint64_t *out_offset)
{
    uint8_t buf[4096];
    uint64_t current = start;
    bool want_data = (what == 0);

    while (current < end) {
        size_t count = sizeof(buf);
        ssize_t bytes_read;

        if (end - current < count) {
            count = (size_t)(end - current);
        }
        bytes_read = pread(fd, buf, count, (off_t)current);
        if (bytes_read < 0) {
            return -1;
        }
        for (size_t index = 0; index < (size_t)bytes_read; index++) {
            bool is_data = (buf[index] != 0);

            if (is_data == want_data) {
                *out_offset = current + index;
                return 1;
            }
        }
        if ((size_t)bytes_read < count) {
            if (!want_data) {
                *out_offset = current + (uint64_t)bytes_read;
                return 1;
            }
            return 0;
        }
        current += (uint64_t)bytes_read;
    }

    return 0;
}

/* Outcome of probing one mirror of the current stripe unit. */
enum seek_probe {
    SEEK_PROBE_SKIP,   /**< Mirror unusable (no mount / file / read). */
    SEEK_PROBE_ZEROS,  /**< Rest of the unit provably reads as zeros. */
    SEEK_PROBE_HOLE,   /**< SEEK_HOLE: leading unallocated bytes. */
    SEEK_PROBE_FOUND,  /**< *found holds the matching logical offset. */
    SEEK_PROBE_NONE,   /**< Unit scanned to its end without a match. */
};

/*
 * lseek(SEEK_DATA) accelerator.  Block-granular allocation can only
 * prove where zeros are (unallocated ranges), never where logical
 * data starts, so the byte scan stays authoritative for allocated
 * ranges.  ENXIO or a result at/beyond the unit end proves the rest
 * of the unit reads as zeros: skip the read entirely.  An in-unit
 * result lets the scan start at the first allocated byte.  Any other
 * error (e.g. EINVAL from a filesystem without SEEK_DATA) falls back
 * to scanning the whole unit.
 *
 * Returns SEEK_PROBE_ZEROS, SEEK_PROBE_HOLE (SEEK_HOLE can answer
 * "current" from leading unallocated bytes) or SEEK_PROBE_NONE (scan
 * from *scan_start).  *next_alloc_slot (optional) receives the first
 * allocated offset for the skip cache.
 */
static enum seek_probe proxy_seek_alloc_probe(int fd, uint64_t local_offset,
                                              uint64_t stripe_end,
                                              uint32_t what,
                                              uint64_t *next_alloc_slot,
                                              uint64_t *scan_start)
{
    off_t alloc_at = lseek(fd, (off_t)local_offset, SEEK_DATA);
    int seek_errno = errno;

    if (alloc_at < 0 && seek_errno == ENXIO) {
        if (next_alloc_slot != NULL) {
            *next_alloc_slot = UINT64_MAX;
        }
        return SEEK_PROBE_ZEROS;
    }
    if (alloc_at < 0) {
        return SEEK_PROBE_NONE;
    }
    if (next_alloc_slot != NULL) {
        *next_alloc_slot = (uint64_t)alloc_at;
    }
    if ((uint64_t)alloc_at >= stripe_end) {
        return SEEK_PROBE_ZEROS;
    }
    if ((uint64_t)alloc_at > local_offset) {
        if (what != 0) {
            /* Leading unallocated bytes read as zeros: logical hole
             * at current. */
            return SEEK_PROBE_HOLE;
        }
        *scan_start = (uint64_t)alloc_at;
    }
    return SEEK_PROBE_NONE;
}

/* Probe one mirror's backing file for the current stripe unit. */
static enum seek_probe proxy_seek_probe_mirror(
    const struct mds_proxy_ctx *ctx, uint64_t fileid,
    const struct mds_ds_map_entry *entry,
    uint32_t stripe_idx, uint32_t m,
    uint64_t local_offset, uint64_t stripe_end, uint32_t what,
    uint64_t *next_alloc_slot, uint64_t *found_offset)
{
    const char *mount;
    char path[MDS_MAX_PATH];
    int fd;
    uint64_t scan_start = local_offset;
    int find_result;
    enum seek_probe r;

    mount = find_mount(ctx, entry->ds_id);
    if (mount == NULL ||
        build_ds_path(path, sizeof(path), mount,
                      fileid, stripe_idx, m) != 0) {
        return SEEK_PROBE_SKIP;
    }
    fd = open(path, O_RDONLY);
    if (fd < 0) {
        return SEEK_PROBE_SKIP;
    }

    r = proxy_seek_alloc_probe(fd, local_offset, stripe_end, what,
                               next_alloc_slot, &scan_start);
    if (r != SEEK_PROBE_NONE) {
        close(fd);
        return r;
    }

    find_result = proxy_find_content_byte(fd, scan_start,
                                           stripe_end, what,
                                           found_offset);
    close(fd);
    if (find_result < 0) {
        return SEEK_PROBE_SKIP;
    }
    return (find_result > 0) ? SEEK_PROBE_FOUND : SEEK_PROBE_NONE;
}

/*
 * Resolve one stripe unit [current, stripe_end) across its mirrors.
 * Returns 1 with *out_offset set when the answer lies in this unit,
 * 0 to advance to the next unit, -1 when no mirror could be read.
 */
static int proxy_seek_unit(const struct mds_proxy_ctx *ctx,
                           uint64_t fileid,
                           const struct mds_ds_map_entry *entries,
                           uint32_t stripe_count, uint32_t mirror_count,
                           uint32_t stripe_idx, uint64_t local_offset,
                           uint64_t current, uint64_t stripe_end,
                           uint32_t what, uint64_t *next_alloc,
                           uint64_t *out_offset)
{
    bool seek_ok = false;
    uint32_t m;

    for (m = 0; m < mirror_count; m++) {
        uint32_t entry_idx = stripe_idx * mirror_count + m;
        uint64_t found_offset;
        enum seek_probe r;

        if (entry_idx >= stripe_count * mirror_count) {
            continue;
        }
        r = proxy_seek_probe_mirror(ctx, fileid, &entries[entry_idx],
                                    stripe_idx, m, local_offset,
                                    stripe_end, what,
                                    (next_alloc != NULL)
                                        ? &next_alloc[stripe_idx] : NULL,
                                    &found_offset);
        if (r == SEEK_PROBE_SKIP) {
            continue;
        }
        if (r == SEEK_PROBE_HOLE) {
            *out_offset = current;
            return 1;
        }
        if (r == SEEK_PROBE_ZEROS) {
            if (what != 0) {
                /* Whole unit reads as zeros: hole at current. */
                *out_offset = current;
                return 1;
            }
            seek_ok = true;
            continue; /* next mirror; the loop ends after the last */
        }

        seek_ok = true;
        if (r == SEEK_PROBE_FOUND) {
            *out_offset = found_offset;
            return 1;
        }
        /*
         * SEEK_PROBE_NONE: the unit was scanned to its end without a
         * match on this mirror.  For SEEK_DATA that means no data
         * here; for SEEK_HOLE it means the unit is fully written --
         * either way the answer lies in a later unit (a DS file that
         * ends inside the unit already reported the hole at its local
         * EOF via proxy_find_content_byte).  Keep probing the
         * remaining mirrors, then let the caller advance.
         */
    }

    return seek_ok ? 0 : -1;
}

/* Exclusive end of the stripe unit containing @current, clamped to
 * the logical file size. */
static uint64_t proxy_seek_unit_end(uint64_t current, uint64_t stripe_unit,
                                    uint64_t logical_size)
{
    uint64_t stripe_bytes = (stripe_unit == 0) ? logical_size - current :
        stripe_unit - (current % stripe_unit);

    if (stripe_bytes > logical_size - current) {
        stripe_bytes = logical_size - current;
    }
    return current + stripe_bytes;
}

enum mds_status mds_proxy_seek(const struct mds_proxy_ctx *ctx,
                               struct mds_catalogue *cat,
                               uint64_t fileid,
                               uint64_t logical_size,
                               uint64_t offset,
                               uint32_t what,
                               uint64_t *out_offset,
                               bool *eof)
{
    struct mds_ds_map_entry *entries = NULL;
    uint32_t stripe_count, mirror_count;
    uint64_t stripe_unit;
    enum mds_status st;
    uint64_t current;
    uint64_t *next_alloc = NULL;

    if (ctx == NULL || cat == NULL || out_offset == NULL || eof == NULL) {
        return MDS_ERR_INVAL;
    }

    *eof = false;
    *out_offset = 0;
    if (offset >= logical_size) {
        *eof = true;
        return MDS_OK;
    }

    st = mds_proxy_stripe_map_get(cat, fileid,
                              &stripe_count, &stripe_unit,
                              &mirror_count, &entries);
    if (st != MDS_OK) {
        return st;
    }
    if (stripe_count == 0 || mirror_count == 0) {
        free(entries);
        return MDS_ERR_IO;
    }

    /*
     * Allocation-aware skip cache (single-mirror layouts only): the
     * first allocated file offset at or beyond the last probe, per
     * stripe.  Unallocated ranges are guaranteed to read as zeros, so
     * SEEK_DATA can prove whole stripe units are holes without reading
     * them, while proxy_find_content_byte() remains authoritative for
     * allocated ranges (allocation is block-granular and says nothing
     * about logical content).  0 means "no information"; UINT64_MAX
     * means "no allocated data anywhere ahead in this file".  With
     * mirror_count > 1 content may diverge per mirror, so the per-unit
     * union scan below stays unconditional and no cache is kept.
     * Allocation failure only disables the accelerator.
     */
    if (what == 0 && mirror_count == 1) {
        next_alloc = calloc(stripe_count, sizeof(*next_alloc));
    }

    current = offset;
    while (current < logical_size) {
        uint32_t stripe_idx;
        uint64_t local_offset;
        uint64_t stripe_end;
        int r;

        compute_stripe_addr(current, stripe_unit, stripe_count,
                            &stripe_idx, &local_offset);
        stripe_end = proxy_seek_unit_end(current, stripe_unit,
                                         logical_size);

        /* Known-unallocated through this unit: provably all zeros, so
         * no SEEK_DATA match can exist here.  Skip without syscalls. */
        if (next_alloc != NULL && next_alloc[stripe_idx] != 0 &&
            next_alloc[stripe_idx] >= stripe_end) {
            current = stripe_end;
            continue;
        }

        r = proxy_seek_unit(ctx, fileid, entries, stripe_count,
                            mirror_count, stripe_idx, local_offset,
                            current, stripe_end, what, next_alloc,
                            out_offset);
        if (r != 0) {
            free(next_alloc);
            free(entries);
            return (r > 0) ? MDS_OK : MDS_ERR_IO;
        }
        current = stripe_end;
    }

    free(next_alloc);
    free(entries);
    if (what != 0) {
        /* Every unit up to logical EOF is data: the next hole is the
         * implicit one at end-of-file (RFC 7862 S15.11 / lseek(2)
         * SEEK_HOLE), reported with eof set like knfsd does. */
        *out_offset = logical_size;
    }
    *eof = true;
    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Proxy COPY (synchronous, chunked)
 * ----------------------------------------------------------------------- */

enum mds_status mds_proxy_copy_data(const struct mds_proxy_ctx *ctx,
                                    struct mds_catalogue *cat,
                                    uint64_t src_fileid,
                                    uint64_t src_offset,
                                    uint64_t dst_fileid,
                                    uint64_t dst_offset,
                                    uint64_t count,
                                    uint64_t *bytes_copied)
{
    uint8_t *buf = NULL;
    struct mds_inode src_inode;
    uint64_t total = 0;
    uint64_t copy_count;
    enum mds_status st = MDS_OK;
    static const uint32_t chunk = 1024 * 1024; /* 1 MiB */

    if (ctx == NULL || cat == NULL || bytes_copied == NULL) {
        return MDS_ERR_INVAL;
}

    *bytes_copied = 0;
    st = mds_cat_ns_getattr(cat, src_fileid, &src_inode);
    if (st != MDS_OK) {
        return st;
    }
    if (src_offset >= src_inode.size) {
        return MDS_OK;
    }
    copy_count = count;
    if (copy_count > src_inode.size - src_offset) {
        copy_count = src_inode.size - src_offset;
    }

    buf = malloc(chunk);
    if (buf == NULL) {
        return MDS_ERR_NOMEM;
    }

    while (total < copy_count) {
        uint32_t want = chunk;
        uint32_t nr = 0;
        uint32_t nw = 0;
        bool eof_flag = false;
        if (copy_count - total < want) {
            want = (uint32_t)(copy_count - total);
        }

        st = mds_proxy_read(ctx, cat, src_fileid,
                            src_inode.size,
                            src_offset + total, want,
                            buf, &nr, &eof_flag);
        if (st != MDS_OK) {
            break;
        }
        if (nr == 0) {
            break;
        }

        st = mds_proxy_write(ctx, cat, dst_fileid,
                             dst_offset + total,
                             buf, nr, &nw);
        if (st != MDS_OK) {
            break;
        }
        if (nw != nr) {
            st = MDS_ERR_IO;
            break;
        }

        total += nw;
        if (eof_flag) {
            break;
        }
    }

    free(buf);
    *bytes_copied = total;

    /*
     * The chunk writes above landed in THIS host's NFS page cache
     * for the destination DS mounts.  The caller replies FILE_SYNC4
     * (op_copy) or returns success to a CLONE fallback — either way
     * the client may immediately read the destination DS-DIRECT and
     * must see the bytes.  Flush before returning; a flush failure
     * downgrades the whole copy to an I/O error rather than
     * advertising durable data that is not there.
     */
    if (st == MDS_OK && total > 0) {
        st = mds_proxy_flush_file(ctx, cat, dst_fileid);
    }
    return st;
}

/*
 * Flush the MDS-side NFS writeback for every DS backing file of
 * @fileid.  The proxy writes go through this host's kernel NFS mount
 * of each DS, so a successful pwrite() only reaches the MDS page
 * cache — a pNFS client reading DS-DIRECT immediately afterwards
 * races the writeback and sees a short (zero-filled) file.  Callers
 * that advertise durable/visible data (COPY replies FILE_SYNC4)
 * MUST flush before answering.
 */
/*
 * fsync one DS backing file of @fileid (cached fd when the fd cache
 * has one).  A never-written hole stripe (ENOENT) is not an error.
 * *stop is set when the caller must abandon the remaining mirrors of
 * this stripe (unresolvable mount / path / open failure); an fsync
 * failure is reported through the return value only.
 */
static enum mds_status proxy_flush_entry(const struct mds_proxy_ctx *ctx,
                                         uint64_t fileid, uint32_t ds_id,
                                         uint32_t s, uint32_t m,
                                         bool *stop)
{
    const char *mount;
    char path[MDS_MAX_PATH];
    int fd;
    enum mds_status st = MDS_OK;

    *stop = false;
    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        *stop = true;
        return MDS_ERR_NOTFOUND;
    }
    if (build_ds_path(path, sizeof(path), mount, fileid, s, m) != 0) {
        *stop = true;
        return MDS_ERR_IO;
    }
    fd = fd_cache_get(&((struct mds_proxy_ctx *)ctx)->fdc,
                      fileid, ds_id, s, m, O_WRONLY | O_CREAT);
    if (fd < 0) {
        fd = open(path, O_WRONLY);
        if (fd < 0) {
            /* Never written (hole stripe) — nothing to
             * flush for this entry. */
            if (errno == ENOENT) {
                return MDS_OK;
            }
            *stop = true;
            return MDS_ERR_IO;
        }
        if (fsync(fd) != 0) {
            st = MDS_ERR_IO;
        }
        close(fd);
        return st;
    }
    if (fsync(fd) != 0) {
        st = MDS_ERR_IO;
    }
    fd_cache_release(&((struct mds_proxy_ctx *)ctx)->fdc,
                     fileid, ds_id, s, m, O_WRONLY | O_CREAT, fd);
    return st;
}

enum mds_status mds_proxy_flush_file(const struct mds_proxy_ctx *ctx,
                                     struct mds_catalogue *cat,
                                     uint64_t fileid)
{
    struct mds_ds_map_entry *entries = NULL;
    uint32_t stripe_count = 0, mirror_count = 0;
    uint64_t stripe_unit = 0;
    enum mds_status st;

    if (ctx == NULL || cat == NULL) {
        return MDS_ERR_INVAL;
    }

    st = mds_proxy_stripe_map_get(cat, fileid,
                              &stripe_count, &stripe_unit,
                              &mirror_count, &entries);
    if (st != MDS_OK) {
        return st;
    }
    (void)stripe_unit;

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    for (uint32_t s = 0; s < stripe_count && st == MDS_OK; s++) {
        for (uint32_t m = 0; m < mirror_count; m++) {
            uint32_t entry_idx = s * mirror_count + m;
            bool stop;

            if (entry_idx >= stripe_count * mirror_count) {
                st = MDS_ERR_IO;
                break;
            }
            st = proxy_flush_entry(ctx, fileid, entries[entry_idx].ds_id,
                                   s, m, &stop);
            if (stop) {
                break;
            }
        }
    }

    free(entries);
    return st;
}

/* -----------------------------------------------------------------------
 * Proxy WRITE_SAME
 * ----------------------------------------------------------------------- */

enum mds_status mds_proxy_write_same(const struct mds_proxy_ctx *ctx,
                                     struct mds_catalogue *cat,
                                     uint64_t fileid,
                                     uint64_t offset,
                                     uint64_t length,
                                     const void *pattern,
                                     uint32_t pattern_len)
{
    uint64_t written = 0;
    /* cppcheck-suppress variableScope */
    /* cppcheck-suppress variableScope */
    enum mds_status st;

    if (ctx == NULL || cat == NULL || pattern == NULL || pattern_len == 0) {
        return MDS_ERR_INVAL;
}

    while (written < length) {
        uint32_t want = pattern_len;
        uint32_t nw = 0;

        if (length - written < want) {
            want = (uint32_t)(length - written);
}

        st = mds_proxy_write(ctx, cat, fileid,
                             offset + written,
                             pattern, want, &nw);
        if (st != MDS_OK) {
            return st;
}
        written += nw;
    }

    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Proxy CLONE (FICLONERANGE with copy fallback)
 * ----------------------------------------------------------------------- */

/* cppcheck-suppress constParameterPointer */
enum mds_status mds_proxy_clone_range(struct mds_proxy_ctx *ctx,
/* cppcheck-suppress constParameterPointer */
                                      struct mds_catalogue *cat,
                                      uint64_t src_fileid,
                                      uint64_t src_offset,
                                      uint64_t dst_fileid,
                                      uint64_t dst_offset,
                                      uint64_t count)
{
    uint64_t src_local, dst_local;
    int src_fd = -1;
    int dst_fd = -1;
    int rc;

    if (ctx == NULL || cat == NULL) {
        return MDS_ERR_INVAL;
}

    src_fd = open_ds_file(ctx, cat, src_fileid, src_offset,
                          O_RDONLY, NULL, &src_local);
    if (src_fd < 0) {
        return MDS_ERR_IO;
}

    dst_fd = open_ds_file(ctx, cat, dst_fileid, dst_offset,
                          O_WRONLY, NULL, &dst_local);
    if (dst_fd < 0) {
        close(src_fd);
        return MDS_ERR_IO;
    }

    /* Try reflink first. */
#ifdef FICLONERANGE
    {
        struct file_clone_range fcr;

        memset(&fcr, 0, sizeof(fcr));
        fcr.src_fd = src_fd;
        fcr.src_offset = src_local;
        fcr.src_length = count;
        fcr.dest_offset = dst_local;
        rc = ioctl(dst_fd, FICLONERANGE, &fcr);
    }
#else
    rc = -1;
    errno = EOPNOTSUPP;
#endif

    close(src_fd);
    close(dst_fd);

    /* cppcheck-suppress knownConditionTrueFalse */
    if (rc == 0) {
    /* cppcheck-suppress knownConditionTrueFalse */
        return MDS_OK;
}

    /* Only fall back to data copy for unsupported-reflink errors.
     * Real I/O errors (ENOSPC, EIO, etc.) must propagate. */
    if (errno != EOPNOTSUPP && errno != ENOTSUP && errno != EXDEV) {
        return (errno == ENOSPC) ? MDS_ERR_NOSPC : MDS_ERR_IO;
}

    {
        uint64_t copied = 0;

        return mds_proxy_copy_data(ctx, cat,
                                   src_fileid, src_offset,
                                   dst_fileid, dst_offset,
                                   count, &copied);
    }
}

/* -----------------------------------------------------------------------
 * Direct DS file operations for resilver (no stripe-map lookup)
 * ----------------------------------------------------------------------- */

enum mds_status mds_proxy_read_direct(const struct mds_proxy_ctx *ctx,
                                       uint32_t ds_id,
                                       uint64_t fileid,
                                       uint32_t stripe,
                                       uint32_t mirror,
                                       uint64_t offset,
                                       void *buf,
                                       uint32_t count,
                                       uint32_t *bytes_read,
                                       bool *eof)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];
    int fd;
    ssize_t nr;

    if (ctx == NULL || buf == NULL || bytes_read == NULL || eof == NULL) {
        return MDS_ERR_INVAL;
}

    *bytes_read = 0;
    *eof = false;

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
}

    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
}

    fd = open(file_path, O_RDONLY);
    if (fd < 0) {
        return (errno == ENOENT) ? MDS_ERR_NOTFOUND : MDS_ERR_IO;
}

    nr = pread(fd, buf, count, (off_t)offset);
    if (nr < 0) {
        close(fd);
        return MDS_ERR_IO;
    }

    *bytes_read = (uint32_t)nr;
    if ((uint32_t)nr < count) {
        *eof = true;
}

    close(fd);
    return MDS_OK;
}

enum mds_status mds_proxy_seek_direct(const struct mds_proxy_ctx *ctx,
                                       uint32_t ds_id,
                                       uint64_t fileid,
                                       uint32_t stripe,
                                       uint32_t mirror,
                                       uint64_t offset,
                                       uint32_t what,
                                       uint64_t *out_offset,
                                       bool *eof)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];
    int fd, whence;
    off_t result;

    if (ctx == NULL || out_offset == NULL || eof == NULL) {
        return MDS_ERR_INVAL;
}

    *eof = false;

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
}

    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
}

    fd = open(file_path, O_RDONLY);
    if (fd < 0) {
        return (errno == ENOENT) ? MDS_ERR_NOTFOUND : MDS_ERR_IO;
}

    whence = (what == 0) ? SEEK_DATA : SEEK_HOLE;
    result = lseek(fd, (off_t)offset, whence);
    if (result < 0) {
        if (errno == ENXIO) {
            /* past end -- no more data/holes */
            *eof = true;
            close(fd);
            return MDS_OK;
        }
        close(fd);
        return MDS_ERR_IO;
    }

    *out_offset = (uint64_t)result;
    close(fd);
    return MDS_OK;
}

enum mds_status mds_proxy_copy_direct(const struct mds_proxy_ctx *ctx,
                                      uint32_t src_ds_id,
                                      uint32_t dst_ds_id,
                                      uint64_t fileid,
                                      uint32_t stripe,
                                      uint32_t mirror,
                                      uint64_t size,
                                      uint64_t *bytes_copied)
{
    const char *src_mount;
    const char *dst_mount;
    char src_path[MDS_MAX_PATH];
    char dst_path[MDS_MAX_PATH];
    int src_fd = -1;
    int dst_fd = -1;
    uint64_t total = 0;

    if (ctx == NULL || bytes_copied == NULL) {
        return MDS_ERR_INVAL;
    }
    *bytes_copied = 0;

    src_mount = find_mount(ctx, src_ds_id);
    dst_mount = find_mount(ctx, dst_ds_id);
    if (src_mount == NULL || dst_mount == NULL) {
        return MDS_ERR_NOTFOUND;
    }
    if (build_ds_path(src_path, sizeof(src_path), src_mount,
                      fileid, stripe, mirror) != 0 ||
        build_ds_path(dst_path, sizeof(dst_path), dst_mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
    }

    src_fd = open(src_path, O_RDONLY);
    if (src_fd < 0) {
        return (errno == ENOENT) ? MDS_ERR_NOTFOUND : MDS_ERR_IO;
    }
    dst_fd = ds_open_write(dst_path, O_TRUNC);
    if (dst_fd < 0) {
        close(src_fd);
        return MDS_ERR_IO;
    }

    /* copy_file_range: if both files are on NFSv4.2 mounts, the
     * kernel NFS client may delegate the copy to the server(s),
     * avoiding data transfer through the MDS entirely.  On older
     * kernels or non-NFS filesystems, the kernel performs a
     * splice-based copy (still zero-copy in user-space). */
    while (total < size) {
        loff_t off_in  = (loff_t)total;
        loff_t off_out = (loff_t)total;
        size_t chunk = size - total;
        /* NOLINTNEXTLINE(bugprone-implicit-widening-of-multiplication-result) */
        if (chunk > (size_t)(1024 * 1024)) {
            chunk = (size_t)1024 * 1024; /* 1 MiB per call */
        }

        ssize_t rc = copy_file_range(src_fd, &off_in,
                                     dst_fd, &off_out,
                                     chunk, 0);
        if (rc < 0) {
            close(src_fd);
            close(dst_fd);
            return MDS_ERR_IO;
        }
        if (rc == 0) {
            break; /* EOF */
        }
        total += (uint64_t)rc;
    }

    close(src_fd);
    close(dst_fd);
    *bytes_copied = total;
    return MDS_OK;
}

enum mds_status mds_proxy_truncate_ds_file(const struct mds_proxy_ctx *ctx,
                                            uint32_t ds_id,
                                            uint64_t fileid,
                                            uint32_t stripe,
                                            uint32_t mirror)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];
    int rc;

    if (ctx == NULL) {
        return MDS_ERR_INVAL;
}

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
}

    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
}

    rc = truncate(file_path, 0);
    if (rc != 0) {
        return (errno == ENOENT) ? MDS_ERR_NOTFOUND : MDS_ERR_IO;
}

    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Dynamic striping helpers (dyn_stripe.c)
 *
 * A region claim creates its slot objects EXCLUSIVELY at private
 * coordinates (so two heads claiming the same region never share a
 * name), may bind a pool object by hard link (same inode, so the
 * captured handle stays valid), and sizes an object to its sparse
 * length so DS-direct reads below EOF see zeros rather than EOF.
 * ----------------------------------------------------------------------- */

/*
 * Create {mount}/data/{fileid}_{stripe}_{mirror} with O_EXCL at mode
 * 0666 and capture its server file handle (syscall path first, NFS3
 * RPC fallback as for mds_proxy_ensure_ds_file_fh).
 * @return MDS_OK; MDS_ERR_EXISTS when the name already exists (nothing
 *         created, no handle captured); MDS_ERR_NOTFOUND when the DS is
 *         not mounted here; MDS_ERR_IO otherwise.  On an I/O failure
 *         after the create the name is unlinked again (best effort) so
 *         a failed claim leaves nothing behind.
 */
enum mds_status mds_proxy_create_ds_file_excl_fh(
    const struct mds_proxy_ctx *ctx,
    uint32_t ds_id, uint64_t fileid,
    uint32_t stripe, uint32_t mirror,
    uint8_t *fh_out, uint32_t *fh_len)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];
    int fd;
    enum fh_capture_result res;
    int handle_type = -1;
    uint32_t handle_bytes = 0;
    enum mds_status st;

    if (ctx == NULL || fh_out == NULL || fh_len == NULL || *fh_len == 0) {
        return MDS_ERR_INVAL;
    }
    if (ds_id >= MDS_PROXY_MAX_DS || !ctx->mounts[ds_id].registered) {
        return MDS_ERR_NOTFOUND;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL ||
        build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_NOTFOUND;
    }
    fd = open(file_path, O_WRONLY | O_CREAT | O_EXCL, 0666);
    if (fd < 0 && errno == ENOENT) {
        ds_data_dir_ensure(mount);
        fd = open(file_path, O_WRONLY | O_CREAT | O_EXCL, 0666);
    }
    if (fd < 0) {
        return (errno == EEXIST) ? MDS_ERR_EXISTS : MDS_ERR_IO;
    }
    (void)fchmod(fd, 0666);
    close(fd);

    res = proxy_name_to_handle(file_path, ctx->fh_knfsd_strict,
                               fh_out, *fh_len, fh_len,
                               &handle_type, &handle_bytes);
    if (res == FH_CAPTURE_OK) {
        atomic_fetch_add_explicit(&g_branch_metrics.ds_fh_capture_syscall,
                                  1, memory_order_relaxed);
        return MDS_OK;
    }
    st = ensure_ds_file_fh_rpc(ctx, ds_id, fileid, stripe, mirror,
                               fh_out, fh_len);
    if (st == MDS_OK) {
        atomic_fetch_add_explicit(&g_branch_metrics.ds_fh_capture_rpc,
                                  1, memory_order_relaxed);
        return MDS_OK;
    }
    atomic_fetch_add_explicit(&g_branch_metrics.ds_fh_capture_failed,
                              1, memory_order_relaxed);
    (void)unlink(file_path);
    return MDS_ERR_IO;
}

/*
 * Give the object {src_fileid}_{src_stripe}_{src_mirror} the additional
 * name {dst_fileid}_{dst_stripe}_{dst_mirror} on the same DS (link(2)
 * through the MDS's mount).  The inode, and so the captured handle,
 * is unchanged.
 * @return MDS_OK; MDS_ERR_EXISTS when the new name is taken;
 *         MDS_ERR_NOTFOUND when the DS is not mounted or the source is
 *         gone; MDS_ERR_NOSUPPORT when the DS refuses hard links
 *         (EPERM / EOPNOTSUPP / EXDEV); MDS_ERR_IO otherwise.
 */
enum mds_status mds_proxy_link_ds_file(const struct mds_proxy_ctx *ctx,
                                       uint32_t ds_id,
                                       uint64_t src_fileid, uint32_t src_stripe,
                                       uint32_t src_mirror,
                                       uint64_t dst_fileid, uint32_t dst_stripe,
                                       uint32_t dst_mirror)
{
    const char *mount;
    char src_path[MDS_MAX_PATH];
    char dst_path[MDS_MAX_PATH];

    if (ctx == NULL) {
        return MDS_ERR_INVAL;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
    }
    if (build_ds_path(src_path, sizeof(src_path), mount,
                      src_fileid, src_stripe, src_mirror) != 0 ||
        build_ds_path(dst_path, sizeof(dst_path), mount,
                      dst_fileid, dst_stripe, dst_mirror) != 0) {
        return MDS_ERR_IO;
    }
    if (link(src_path, dst_path) != 0) {
        switch (errno) {
        case EEXIST:
            return MDS_ERR_EXISTS;
        case ENOENT:
        case ESTALE:
            return MDS_ERR_NOTFOUND;
        case EPERM:
        case EOPNOTSUPP:
        case EXDEV:
            return MDS_ERR_NOSUPPORT;
        default:
            return MDS_ERR_IO;
        }
    }
    return MDS_OK;
}

enum mds_status mds_proxy_mount_path(const struct mds_proxy_ctx *ctx,
                                     uint32_t ds_id, char *buf, size_t cap)
{
    const char *mount;
    int n;

    if (ctx == NULL || buf == NULL || cap == 0) {
        return MDS_ERR_INVAL;
    }
    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
    }
    n = snprintf(buf, cap, "%s", mount);
    if (n < 0 || (size_t)n >= cap) {
        return MDS_ERR_INVAL;
    }
    return MDS_OK;
}

/*
 * Make a DS object at least @p length bytes long without writing a byte
 * (fallocate(2), mode 0, over the last byte of that length): see
 * proxy_io.h.  NFSv3 and NFSv4.0/4.1 mounts have no allocate and
 * answer MDS_ERR_NOSUPPORT.
 */
enum mds_status mds_proxy_extend_ds_file(const struct mds_proxy_ctx *ctx,
                                         uint32_t ds_id,
                                         uint64_t fileid,
                                         uint32_t stripe,
                                         uint32_t mirror,
                                         uint64_t length)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];
    int fd;
    enum mds_status st = MDS_OK;

    if (ctx == NULL || length > (uint64_t)INT64_MAX) {
        return MDS_ERR_INVAL;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
    }
    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
    }
    fd = open(file_path, O_WRONLY);
    if (fd < 0) {
        return (errno == ENOENT || errno == ESTALE) ? MDS_ERR_NOTFOUND
                                                    : MDS_ERR_IO;
    }
    /* The raw syscall, not posix_fallocate(): glibc emulates the latter
     * on a file system without fallocate by WRITING zero bytes through
     * the range, the one thing this function exists to avoid. */
    if (length > 0U && fallocate(fd, 0, (off_t)(length - 1U), 1) != 0) {
        switch (errno) {
        case EOPNOTSUPP:
        case ENOSYS:
            st = MDS_ERR_NOSUPPORT;
            break;
        case ENOSPC:
            st = MDS_ERR_NOSPC;
            break;
        default:
            st = MDS_ERR_IO;
            break;
        }
    }
    if (close(fd) != 0 && st == MDS_OK) {
        st = MDS_ERR_IO;
    }
    return st;
}

/*
 * Set the length of a DS object exactly (truncate(2)): growing it
 * creates a sparse tail that reads as zeros, shrinking it discards
 * bytes.  Callers decide the policy (dyn_stripe.c only ever grows an
 * unpublished object, and shrinks only on SETATTR(size)).
 * @return MDS_OK; MDS_ERR_NOTFOUND when the DS is not mounted or the
 *         object is gone; MDS_ERR_IO otherwise.
 */
enum mds_status mds_proxy_truncate_ds_file_to(const struct mds_proxy_ctx *ctx,
                                              uint32_t ds_id,
                                              uint64_t fileid,
                                              uint32_t stripe,
                                              uint32_t mirror,
                                              uint64_t length)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];

    if (ctx == NULL || length > (uint64_t)INT64_MAX) {
        return MDS_ERR_INVAL;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
    }
    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
    }
    if (truncate(file_path, (off_t)length) != 0) {
        return (errno == ENOENT || errno == ESTALE) ? MDS_ERR_NOTFOUND
                                                    : MDS_ERR_IO;
    }
    return MDS_OK;
}

enum mds_status mds_proxy_ds_file_length(const struct mds_proxy_ctx *ctx,
                                         uint32_t ds_id,
                                         uint64_t fileid,
                                         uint32_t stripe,
                                         uint32_t mirror,
                                         uint64_t *length)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];
    struct statx stx;

    if (ctx == NULL || length == NULL) {
        return MDS_ERR_INVAL;
    }
    *length = 0;

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
    }
    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
    }
    /* AT_STATX_FORCE_SYNC: the NFS client revalidates (one GETATTR)
     * instead of answering from its attribute cache, which would still
     * show the length from before a pNFS client's direct writes. */
    memset(&stx, 0, sizeof(stx));
    if (statx(AT_FDCWD, file_path, AT_STATX_FORCE_SYNC, STATX_SIZE,
              &stx) != 0) {
        return (errno == ENOENT || errno == ESTALE) ? MDS_ERR_NOTFOUND
                                                    : MDS_ERR_IO;
    }
    if ((stx.stx_mask & STATX_SIZE) == 0U) {
        return MDS_ERR_IO;
    }
    *length = stx.stx_size;
    return MDS_OK;
}

enum mds_status mds_proxy_unlink_ds_file(const struct mds_proxy_ctx *ctx,
                                         uint32_t ds_id,
                                         uint64_t fileid,
                                         uint32_t stripe,
                                         uint32_t mirror,
                                         bool *existed)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];

    if (existed != NULL) {
        *existed = false;
    }

    if (ctx == NULL) {
        return MDS_ERR_INVAL;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        /* DS isn't NFS-mounted on this MDS host -- the GC worker
         * cannot reach the file.  Surface a distinct status so
         * the caller can decide whether to retry later (DS may
         * come online) or treat this entry as unreachable. */
        return MDS_ERR_NOTFOUND;
    }

    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
    }

    if (unlink(file_path) != 0) {
        /* ENOENT is benign -- the GC entry refers to a file that
         * was already removed, possibly by a previous worker run
         * or by an operator wiping /export/ds/data.  Treat as
         * success so the caller dequeues, but signal
         * existed=false so the caller can short-circuit further
         * (s, m) probes. */
        if (errno == ENOENT) {
            return MDS_OK;
        }
        return MDS_ERR_IO;
    }

    if (existed != NULL) {
        *existed = true;
    }
    return MDS_OK;
}

/* RFC 8435 S14: Fencing uid/gid -- revokes client access to DS file. */
#define MDS_FENCE_UID  1
#define MDS_FENCE_GID  1

enum mds_status mds_proxy_fence_ds_file(const struct mds_proxy_ctx *ctx,
                                         uint32_t ds_id, uint64_t fileid,
                                         uint32_t stripe, uint32_t mirror)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];

    if (ctx == NULL) {
        return MDS_ERR_INVAL;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
    }

    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
    }

    /* Revoke access by changing owner to fencing uid.
     * The revoked client's synthetic credentials no longer match. */
    if (chown(file_path, (uid_t)MDS_FENCE_UID,
              (gid_t)MDS_FENCE_GID) != 0) {
        return MDS_ERR_IO;
    }

    return MDS_OK;
}

enum mds_status mds_proxy_set_ds_owner_explicit(
    const struct mds_proxy_ctx *ctx,
    uint32_t ds_id, uint64_t fileid,
    uint32_t stripe, uint32_t mirror,
    uid_t uid, gid_t gid)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];

    if (ctx == NULL) {
        return MDS_ERR_INVAL;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
    }

    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
    }

    /*
     * Loosely coupled, generic-DS chown: align the DS backing file's
     * owner with the (uid, gid) the next LAYOUTGET will advertise in
     * ffl_user / ffl_group, so the DS's AUTH_SYS permission check
     * accepts the client's READ/WRITE.  Caller is responsible for
     * passing the same values it will put on the wire; see
     * compound_layout.c::op_layoutget().
     */
    if (chown(file_path, uid, gid) != 0) {
        return MDS_ERR_IO;
    }

    return MDS_OK;
}

/*
 * RFC 8435 §2.2.1: HMAC-derived synthetic-owner chown.
 *
 * Derives uid from HMAC-SHA256(secret, fileid||stripe||mirror) and
 * chowns the DS data file.  The uid is clamped to [0x40000000,
 * 0x7FFFFFFF] so it cannot collide with real local users.
 * gid is set to 0 (synthetic isolation is uid-only; gid namespace
 * is less sensitive per the RFC).
 */
enum mds_status mds_proxy_set_ds_owner(
    const struct mds_proxy_ctx *ctx,
    uint32_t ds_id, uint64_t fileid,
    uint32_t stripe, uint32_t mirror,
    const uint8_t *secret, uint32_t secret_len)
{
    const char *mount;
    char file_path[MDS_MAX_PATH];
    uint32_t synth_uid;

    if (ctx == NULL || secret == NULL || secret_len == 0) {
        return MDS_ERR_INVAL;
    }

    MDS_PHASE_SCOPE(MDS_PHASE_DS_IO);

    mount = find_mount(ctx, ds_id);
    if (mount == NULL) {
        return MDS_ERR_NOTFOUND;
    }

    if (build_ds_path(file_path, sizeof(file_path), mount,
                      fileid, stripe, mirror) != 0) {
        return MDS_ERR_IO;
    }

    synth_uid = synth_uid_from_secret(secret, secret_len,
                                      fileid, stripe, mirror);

    if (chown(file_path, (uid_t)synth_uid, (gid_t)0) != 0) {
        return MDS_ERR_IO;
    }

    return MDS_OK;
}
