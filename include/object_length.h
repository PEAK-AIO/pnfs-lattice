/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * object_length.h -- object lengths of fixed-width (HPC-Shared) files.
 *
 * The stripe objects of a fixed-width file are sparse DS files addressed
 * at logical file offsets: stripe s of a file striped N wide with unit U
 * holds the units j with j % N == s, each at offset j * U of the object
 * {fileid}_{s}_0.  The Linux client takes a data-server EOF as the truth
 * for an O_DIRECT read (RFC 8881 section 13.10 asks it to substitute
 * zeros for a short read below the file size; the direct path does
 * not), so a read of a never-written unit that lies past its object's
 * end comes back short although the unit is inside the file.  Nothing
 * sized these objects: each ended where the client's own data ended on
 * it, and SETATTR(size) left them alone.
 *
 * With object_length_sync = true the MDS keeps every object of such a
 * file at the sparse length the file size needs on it, the way the
 * dynamic striping engine does for its regions (dyn_stripe.h):
 *   - when the size grows (LAYOUTCOMMIT, the aggregator flush, a proxy
 *     WRITE) every object whose needed length grew, that is shorter
 *     than it, and that does not hold the file's last byte gets one
 *     zero byte at that length.  That offset is the first byte of the
 *     next unit, which belongs to another stripe (N > 1), so no writer
 *     of this object ever puts data there and the byte lands on
 *     nothing; a write only ever extends, unlike a truncate to a length
 *     computed a moment earlier, which could cut a write that landed
 *     in between.  An object that is already long enough (the client
 *     wrote through its last unit) is left alone;
 *   - on SETATTR(size) every object is set to exactly its needed length
 *     with truncate(2), in both directions, so bytes past the new end
 *     are discarded and a later extension reads zeros, not stale data.
 * Only regular HPC-Shared inodes with stripe_count > 1 and
 * mirror_count == 1 are touched, and only on a head whose hpc_xdr_form
 * is auto or striped: the legacy form makes a client treat the stripes
 * as mirrors, every object then holds every byte, and no unit is
 * "another stripe's".  Dynamically striped files have their own engine;
 * single-stripe and mirrored files are untouched.  Best effort: a DS
 * that cannot be reached is logged and counted, the catalogue size is
 * the authority either way, and a client operation never fails for it.
 *
 * Thread safety: the context is immutable after creation apart from its
 * atomic counters; every function may be called from any worker.
 */

#ifndef OBJECT_LENGTH_H
#define OBJECT_LENGTH_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "pnfs_mds.h"

struct mds_catalogue;
struct mds_proxy_ctx;
struct object_length_ctx;

/* ---- pure geometry --------------------------------------------------- */

/**
 * Sparse DS-local length stripe @p stripe of a file striped
 * @p stripe_count wide with unit @p stripe_unit needs for @p size: the
 * end of the stripe's last unit that starts below @p size, clamped to
 * @p size.  0 when the stripe holds no byte below @p size, or for an
 * impossible geometry (unit or count 0, stripe out of range).
 */
uint64_t object_length_needed(uint64_t size, uint64_t stripe_unit,
                              uint32_t stripe_count, uint32_t stripe);

/**
 * The grow decision.  Offset of the one zero byte stripe @p stripe gets
 * when the file size grows from @p old_size to @p new_size: its needed
 * length for @p new_size, when that is larger than for @p old_size and
 * below @p new_size.  0 when nothing is to be written: the needed
 * length did not grow, or the stripe holds the file's last byte (the
 * writer sized that object).
 */
uint64_t object_length_grow_offset(uint64_t old_size, uint64_t new_size,
                                   uint64_t stripe_unit,
                                   uint32_t stripe_count, uint32_t stripe);

/* ---- context ---------------------------------------------------------- */

/**
 * Create the context from the daemon configuration.  The feature is
 * active when @p cfg->object_length_sync is true and hpc_xdr_form is not
 * legacy (mds_config_load refuses that combination; the check here is
 * the last line).  @p cat and @p proxy are borrowed and must outlive
 * the context; a NULL @p proxy leaves the feature inactive.
 * @return MDS_OK, MDS_ERR_INVAL, MDS_ERR_NOMEM.
 */
enum mds_status object_length_create(const struct mds_config *cfg,
                                     struct mds_catalogue *cat,
                                     const struct mds_proxy_ctx *proxy,
                                     struct object_length_ctx **out);

/** Free the context (NULL-safe). */
void object_length_destroy(struct object_length_ctx *ctx);

/** True when the feature is active on this head. */
bool object_length_enabled(const struct object_length_ctx *ctx);

/**
 * True when @p inode is a file this context manages: the feature is
 * active and the inode is a regular HPC-Shared file that is neither
 * dynamically striped nor an inline single-stripe file.  Decided from
 * the inode alone; the stripe map (width, mirrors) is checked by the
 * operations themselves.
 */
bool object_length_applies(const struct object_length_ctx *ctx,
                           const struct mds_inode *inode);

/**
 * The catalogue size of @p inode grew from @p old_size to @p new_size:
 * give every object whose needed length grew, that is shorter than it
 * and that does not hold the last byte its one zero byte.  No-op for a
 * file object_length_applies() rejects or whose map is single-stripe or
 * mirrored.  Best effort per object; returns the first error after
 * trying every object.
 */
enum mds_status object_length_size_grew(struct object_length_ctx *ctx,
                                        const struct mds_inode *inode,
                                        uint64_t old_size, uint64_t new_size);

/**
 * SETATTR(size) on @p inode, after the catalogue holds @p new_size: set
 * every object to exactly the length @p new_size needs on it.  Same
 * conditions and error semantics as object_length_size_grew().
 */
enum mds_status object_length_set(struct object_length_ctx *ctx,
                                  const struct mds_inode *inode,
                                  uint64_t new_size);

/** Prometheus text of the counters; bytes written or -1. */
int object_length_metrics_render(const struct object_length_ctx *ctx,
                                 char *buf, size_t cap);

#endif /* OBJECT_LENGTH_H */
