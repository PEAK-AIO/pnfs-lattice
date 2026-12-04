/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * object_length.c -- object lengths of fixed-width (HPC-Shared) files.
 * See object_length.h for the rationale and the rules.
 */

#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>

#include "object_length.h"
#include "mds_catalogue.h"
#include "proxy_io.h"
#include "mds_log.h"

struct object_length_ctx {
    struct mds_catalogue        *cat;
    const struct mds_proxy_ctx  *proxy;
    bool                         enabled;
    /* Counters, exported by object_length_metrics_render(). */
    _Atomic uint64_t             grown;        /* one zero byte written */
    _Atomic uint64_t             already;      /* object long enough */
    _Atomic uint64_t             grow_failed;
    _Atomic uint64_t             set_ok;       /* SETATTR(size) truncate */
    _Atomic uint64_t             set_absent;   /* object not there: nothing */
    _Atomic uint64_t             set_failed;
    _Atomic uint64_t             files_skipped; /* mirrored or unit 0 */
};

static void counter_add(_Atomic uint64_t *counter, uint64_t amount)
{
    atomic_fetch_add_explicit(counter, amount, memory_order_relaxed);
}

/* -----------------------------------------------------------------------
 * Pure geometry
 * ----------------------------------------------------------------------- */

uint64_t object_length_needed(uint64_t size, uint64_t stripe_unit,
                              uint32_t stripe_count, uint32_t stripe)
{
    uint64_t last_unit;     /* index of the last unit that starts below size */
    uint64_t last_of_stripe;
    uint64_t rem;
    uint64_t end;

    if (size == 0U || stripe_unit == 0U || stripe_count == 0U ||
        stripe >= stripe_count) {
        return 0U;
    }
    last_unit = (size - 1U) / stripe_unit;
    /* The last unit of this stripe at or below last_unit: step back
     * from last_unit to the previous unit with index == stripe (mod N). */
    rem = last_unit % stripe_count;
    if (rem >= stripe) {
        last_of_stripe = last_unit - (rem - stripe);
    } else if (last_unit >= stripe_count - (stripe - rem)) {
        last_of_stripe = last_unit - (stripe_count - (stripe - rem));
    } else {
        return 0U;      /* the stripe's first unit starts at or past size */
    }
    if (last_of_stripe + 1U > UINT64_MAX / stripe_unit) {
        return size;    /* the unit end does not fit: it is past size */
    }
    end = (last_of_stripe + 1U) * stripe_unit;
    return (end < size) ? end : size;
}

uint64_t object_length_grow_offset(uint64_t old_size, uint64_t new_size,
                                   uint64_t stripe_unit,
                                   uint32_t stripe_count, uint32_t stripe)
{
    uint64_t need_new;
    uint64_t need_old;

    if (new_size <= old_size) {
        return 0U;
    }
    need_new = object_length_needed(new_size, stripe_unit, stripe_count,
                                    stripe);
    if (need_new == 0U || need_new >= new_size) {
        return 0U;      /* nothing of this stripe below size, or last byte */
    }
    need_old = object_length_needed(old_size, stripe_unit, stripe_count,
                                    stripe);
    return (need_new > need_old) ? need_new : 0U;
}

/* -----------------------------------------------------------------------
 * Context
 * ----------------------------------------------------------------------- */

enum mds_status object_length_create(const struct mds_config *cfg,
                                     struct mds_catalogue *cat,
                                     const struct mds_proxy_ctx *proxy,
                                     struct object_length_ctx **out)
{
    struct object_length_ctx *ctx;

    if (cfg == NULL || cat == NULL || out == NULL) {
        return MDS_ERR_INVAL;
    }
    *out = NULL;
    ctx = calloc(1, sizeof(*ctx));
    if (ctx == NULL) {
        return MDS_ERR_NOMEM;
    }
    ctx->cat = cat;
    ctx->proxy = proxy;
    ctx->enabled = cfg->object_length_sync && proxy != NULL &&
                   cfg->hpc_xdr_form != MDS_HPC_XDR_FORM_LEGACY;
    if (cfg->object_length_sync && !ctx->enabled) {
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "object_length_sync = true but %s; object lengths of "
                     "HPC-Shared files are not kept",
                     proxy == NULL ? "proxy I/O is unavailable"
                                   : "hpc_xdr_form = legacy");
    }
    *out = ctx;
    return MDS_OK;
}

void object_length_destroy(struct object_length_ctx *ctx)
{
    free(ctx);
}

bool object_length_enabled(const struct object_length_ctx *ctx)
{
    return ctx != NULL && ctx->enabled;
}

bool object_length_applies(const struct object_length_ctx *ctx,
                           const struct mds_inode *inode)
{
    if (!object_length_enabled(ctx) || inode == NULL ||
        inode->type != MDS_FTYPE_REG) {
        return false;
    }
    /* Dynamically striped files have their own engine; a file whose
     * data is in the catalogue has no object. */
    if ((inode->flags & (MDS_IFLAG_DYN_STRIPE | MDS_IFLAG_INLINE)) != 0U) {
        return false;
    }
    /* HPC-Shared files (any width, the map decides), and the inline
     * single-stripe files of any directory: one object that holds
     * every byte, which SETATTR(size) must cut and extend like the
     * rest -- bytes past a shrink would otherwise come back after a
     * later extension. */
    return (inode->flags &
            (MDS_IFLAG_HPC_SHARED | MDS_IFLAG_INLINE_STRIPE)) != 0U;
}

/* -----------------------------------------------------------------------
 * The stripe map
 * ----------------------------------------------------------------------- */

/* The map of a managed file: one object per stripe, no mirrors (the
 * one-entry map of an inline single-stripe inode included).
 * MDS_ERR_NOSUPPORT (counted) when the map is not of that shape;
 * MDS_ERR_NOTFOUND when the file has no objects at all. */
static enum mds_status map_get(struct object_length_ctx *ctx,
                               uint64_t fileid, uint32_t *stripe_count,
                               uint64_t *stripe_unit,
                               struct mds_ds_map_entry **entries)
{
    uint32_t mirrors = 0;
    enum mds_status st;

    *entries = NULL;
    *stripe_unit = 0;
    st = mds_proxy_stripe_map_get(ctx->cat, fileid, stripe_count,
                                  stripe_unit, &mirrors, entries);
    if (st != MDS_OK) {
        return st;
    }
    if (*stripe_count < 1U || mirrors != 1U || *stripe_unit == 0U) {
        free(*entries);
        *entries = NULL;
        counter_add(&ctx->files_skipped, 1);
        return MDS_ERR_NOSUPPORT;
    }
    return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Growth
 * ----------------------------------------------------------------------- */

/* One zero byte at @p offset of stripe @p s unless the object already
 * reaches it.  A missing object is an error here: the objects of an
 * HPC-Shared file are created with the file, and creating one on the
 * side could race the create path. */
static enum mds_status grow_one(struct object_length_ctx *ctx,
                                uint64_t fileid, uint32_t ds_id,
                                uint32_t s, uint64_t offset)
{
    static const uint8_t zero = 0U;
    uint64_t length = 0;
    enum mds_status st;

    st = mds_proxy_ds_file_length(ctx->proxy, ds_id, fileid, s, 0U,
                                  &length);
    if (st == MDS_OK && length >= offset) {
        counter_add(&ctx->already, 1);
        return MDS_OK;
    }
    if (st == MDS_OK) {
        st = mds_proxy_write_direct(ctx->proxy, ds_id, fileid, s, 0U,
                                    offset, &zero, 1U);
    }
    if (st != MDS_OK) {
        counter_add(&ctx->grow_failed, 1);
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "object_length: growing %llu_%u_0 on ds %u to %llu "
                     "failed (%s)",
                     (unsigned long long)fileid, (unsigned)s, (unsigned)ds_id,
                     (unsigned long long)offset, mds_status_str(st));
        return st;
    }
    counter_add(&ctx->grown, 1);
    return MDS_OK;
}

enum mds_status object_length_size_grew(struct object_length_ctx *ctx,
                                        const struct mds_inode *inode,
                                        uint64_t old_size, uint64_t new_size)
{
    struct mds_ds_map_entry *entries = NULL;
    uint32_t stripe_count = 0;
    uint64_t stripe_unit = 0;
    enum mds_status first = MDS_OK;
    enum mds_status st;
    uint32_t s;

    if (!object_length_applies(ctx, inode) || new_size <= old_size) {
        return MDS_OK;
    }
    /* One object that holds the file's last byte: its writer sized
     * it; no map lookup on the WRITE path for such files. */
    if ((inode->flags & MDS_IFLAG_INLINE_STRIPE) != 0U) {
        return MDS_OK;
    }
    st = map_get(ctx, inode->fileid, &stripe_count, &stripe_unit, &entries);
    if (st != MDS_OK) {
        return (st == MDS_ERR_NOSUPPORT) ? MDS_OK : st;
    }
    for (s = 0; s < stripe_count; s++) {
        uint64_t offset = object_length_grow_offset(old_size, new_size,
                                                    stripe_unit,
                                                    stripe_count, s);

        if (offset == 0U) {
            continue;
        }
        st = grow_one(ctx, inode->fileid, entries[s].ds_id, s, offset);
        if (st != MDS_OK && first == MDS_OK) {
            first = st;
        }
    }
    free(entries);
    return first;
}

/* -----------------------------------------------------------------------
 * SETATTR(size)
 * ----------------------------------------------------------------------- */

enum mds_status object_length_set(struct object_length_ctx *ctx,
                                  const struct mds_inode *inode,
                                  uint64_t new_size)
{
    struct mds_ds_map_entry *entries = NULL;
    uint32_t stripe_count = 0;
    uint64_t stripe_unit = 0;
    enum mds_status first = MDS_OK;
    enum mds_status st;
    uint32_t s;

    if (!object_length_applies(ctx, inode)) {
        return MDS_OK;
    }
    st = map_get(ctx, inode->fileid, &stripe_count, &stripe_unit, &entries);
    if (st == MDS_ERR_NOSUPPORT || st == MDS_ERR_NOTFOUND) {
        return MDS_OK;      /* not managed, or no objects to size */
    }
    if (st != MDS_OK) {
        return st;
    }
    for (s = 0; s < stripe_count; s++) {
        uint64_t need = object_length_needed(new_size, stripe_unit,
                                             stripe_count, s);

        /* A DS this head has no mount for cannot be sized: that is a
         * failure the caller must not hide, unlike an object that is
         * not there (never written, or gone), which holds nothing. */
        if (mds_proxy_is_mounted(ctx->proxy, entries[s].ds_id)) {
            st = mds_proxy_truncate_ds_file_to(ctx->proxy, entries[s].ds_id,
                                               inode->fileid, s, 0U, need);
            if (st == MDS_OK) {
                counter_add(&ctx->set_ok, 1);
                continue;
            }
            if (st == MDS_ERR_NOTFOUND) {
                counter_add(&ctx->set_absent, 1);
                continue;
            }
        } else {
            st = MDS_ERR_NOTFOUND;
        }
        counter_add(&ctx->set_failed, 1);
        MDS_LOG_WARN(LOG_COMP_MDS,
                     "object_length: setting %llu_%u_0 on ds %u to %llu "
                     "failed (%s)",
                     (unsigned long long)inode->fileid, (unsigned)s,
                     (unsigned)entries[s].ds_id, (unsigned long long)need,
                     mds_status_str(st));
        if (first == MDS_OK) {
            first = st;
        }
    }
    free(entries);
    return first;
}

/* -----------------------------------------------------------------------
 * Metrics
 * ----------------------------------------------------------------------- */

int object_length_metrics_render(const struct object_length_ctx *ctx,
                                 char *buf, size_t cap)
{
    int n;

    if (ctx == NULL || buf == NULL) {
        return 0;
    }
#define C(name) ((unsigned long)atomic_load_explicit(&ctx->name, memory_order_relaxed))
    n = snprintf(buf, cap,
        "# HELP pnfs_mds_object_length_sync_enabled 1 when HPC-Shared object "
        "lengths are kept\n"
        "# TYPE pnfs_mds_object_length_sync_enabled gauge\n"
        "pnfs_mds_object_length_sync_enabled %u\n"
        "# HELP pnfs_mds_object_length_total object length operations by "
        "outcome\n"
        "# TYPE pnfs_mds_object_length_total counter\n"
        "pnfs_mds_object_length_total{outcome=\"grown\"} %lu\n"
        "pnfs_mds_object_length_total{outcome=\"already\"} %lu\n"
        "pnfs_mds_object_length_total{outcome=\"grow_failed\"} %lu\n"
        "pnfs_mds_object_length_total{outcome=\"set\"} %lu\n"
        "pnfs_mds_object_length_total{outcome=\"set_absent\"} %lu\n"
        "pnfs_mds_object_length_total{outcome=\"set_failed\"} %lu\n"
        "pnfs_mds_object_length_total{outcome=\"file_skipped\"} %lu\n",
        ctx->enabled ? 1U : 0U,
        C(grown), C(already), C(grow_failed), C(set_ok), C(set_absent),
        C(set_failed), C(files_skipped));
#undef C
    if (n < 0 || (size_t)n >= cap) {
        return -1;
    }
    return n;
}
