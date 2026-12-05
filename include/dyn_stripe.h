/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * dyn_stripe.h -- Dynamic (progressive) FlexFiles striping engine.
 *
 * A file created while the feature is on is an ordinary 1x1 file whose
 * inode carries a geometry word (dyn_stripe_geom.h).  Region 0 is the
 * inline object; every later region is mapped by an immutable region
 * record published with mds_cat_xattr_insert_if_absent, so two MDS
 * heads that claim the same region end up with the same mapping (one
 * inserts, the other adopts).  LAYOUTGET grants never cross a region.
 *
 * Objects of a claim are created at claimer-private coordinates
 * (DYN_COORD_PRIVATE_MIN..MAX in the DS name {fileid}_{coord}_0), so
 * the loser of a race leaves nothing another head could read, and its
 * objects are reclaimed through the ordinary DS GC queue.
 *
 * Object lengths: the objects of a grown region are sparse DS files
 * written at logical file offsets, and the Linux client takes a
 * data-server EOF as the truth for O_DIRECT reads (a read stops short
 * at an EOF inside the file, and only stops at an EOF past the file's
 * end).  Every object therefore ends exactly where the file's data ends
 * on it: sized when created, grown as the catalogue size grows
 * (dyn_stripe_size_grew) and set on SETATTR(size) (dyn_stripe_truncate).
 *
 * Thread safety: every function is safe to call from any compound
 * worker; the context's caches are guarded by their own mutexes,
 * never held across catalogue or DS I/O.
 */

#ifndef DYN_STRIPE_H
#define DYN_STRIPE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "pnfs_mds.h"
#include "dyn_stripe_geom.h"

struct mds_catalogue;
struct mds_proxy_ctx;
struct ds_cache;
struct dyn_stripe_ctx;

/** Borrowed dependencies; all must outlive the context. */
struct dyn_stripe_deps {
    struct mds_catalogue        *cat;
    const struct mds_proxy_ctx  *proxy;      /**< may be NULL: claims DELAY */
    const struct ds_cache       *ds_cache;   /**< may be NULL: registry reads */
    uint32_t                     mds_id;
    uint64_t                     boot_epoch;
};

/**
 * Create the engine from the daemon configuration.  Validates the
 * backend (insert-if-absent slot), publishes or verifies the
 * cluster-wide schedule definition, and decides the gate.  A context
 * is always returned when @p cfg->dyn_stripe.enabled is true so that
 * existing dynamically striped files are still served; new files only
 * get the geometry word while dyn_stripe_enabled() is true.
 * @return MDS_OK, MDS_ERR_INVAL, MDS_ERR_NOMEM, or the catalogue error
 *         that prevented the schedule check (context not created).
 */
enum mds_status dyn_stripe_create(const struct mds_config *cfg,
                                  const struct dyn_stripe_deps *deps,
                                  struct dyn_stripe_ctx **out);

/** Stop background work and free the context (NULL-safe). */
void dyn_stripe_destroy(struct dyn_stripe_ctx *ctx);

/**
 * Test-only fault injection in the publish path, armed by the
 * environment variable PNFS_DYN_STRIPE_FAULT="<kind>:<count>" read once
 * by dyn_stripe_create() (never set in production; inert otherwise):
 *   lost_reply      the record is inserted but the reply is reported
 *                   lost (INDOUBT): the engine re-sends and must settle
 *                   on EXISTS / identical without a second set of objects;
 *   before_publish  the claimer stops before the insert with an unknown
 *                   outcome (a crash right before publishing): no record,
 *                   the claim's objects become orphans for the scrub;
 *   publish_io      the insert fails definitively: the claim's own new
 *                   objects are queued for GC at once.
 * <count> faults are injected, then the hook is inert again.  The parser
 * is exported for the unit test.
 */
enum dyn_fault_kind {
    DYN_FAULT_NONE = 0,
    DYN_FAULT_LOST_REPLY,
    DYN_FAULT_BEFORE_PUBLISH,
    DYN_FAULT_PUBLISH_IO
};

bool dyn_stripe_fault_parse(const char *spec, enum dyn_fault_kind *kind,
                            uint32_t *count);

/**
 * True when new files may be created dynamically striped: the feature
 * is on, the start-up checks passed, and (fleet gate) every head in the
 * node registry has announced an aware build.  Reads the cached fleet
 * answer; dyn_stripe_create_flags() refreshes it.
 */
bool dyn_stripe_enabled(const struct dyn_stripe_ctx *ctx);

/** Why the gate is closed (static string for logs / metrics). */
const char *dyn_stripe_gate_reason(const struct dyn_stripe_ctx *ctx);

/** Inode flag bits a new regular file gets (0 when the gate is closed).
 *  Re-evaluates the fleet gate at most every few seconds. */
uint32_t dyn_stripe_create_flags(struct dyn_stripe_ctx *ctx);

/** Region-0 length T of files created now (0 when the gate is closed). */
uint64_t dyn_stripe_threshold(const struct dyn_stripe_ctx *ctx);

/**
 * Geometry of a marked inode.  Fails closed (MDS_ERR_IO) when the word
 * is malformed or names a schedule this head cannot find in the
 * catalogue; MDS_ERR_INVAL when the inode is not marked.
 */
enum mds_status dyn_stripe_geom_of(struct dyn_stripe_ctx *ctx,
                                   const struct mds_inode *inode,
                                   struct dyn_geom *geom);

/**
 * LAYOUTGET grant for a marked inode: the configured hint / lead and
 * max_grant applied to dyn_select_grant().
 */
enum dyn_range_status dyn_stripe_select_grant(const struct dyn_stripe_ctx *ctx,
                                              const struct dyn_geom *geom,
                                              uint64_t offset,
                                              uint64_t minlength,
                                              uint64_t max_grant,
                                              uint32_t *region,
                                              uint64_t *grant_offset,
                                              uint64_t *grant_length);

/**
 * Mapping of region @p region (>= 1): the published record, claimed
 * first when @p claim is set and no record exists.  The record is a
 * private copy the caller frees.
 * @return MDS_OK; MDS_ERR_NOTFOUND (no record and !claim);
 *         MDS_ERR_DELAY (a claim is in flight elsewhere, a DS is not
 *         usable, the region-0 object is not ready yet, or the publish
 *         outcome stayed unknown -- the client retries); MDS_ERR_STALE
 *         (the file is being deleted); MDS_ERR_IO.
 */
enum mds_status dyn_stripe_region_get(struct dyn_stripe_ctx *ctx,
                                      const struct mds_inode *inode,
                                      const struct dyn_geom *geom,
                                      uint32_t region, bool claim,
                                      struct dyn_region_record **out);

/**
 * Duplicate-grant guard (the LAYOUTGET storm of many waiting threads
 * on one client): true when this client was answered with exactly this
 * segment (region and grant offset -- a region's lead split is two
 * different segments) within the configured window, in which case the
 * caller should answer NFS4ERR_DELAY instead of minting it again.
 * dyn_stripe_grant_note() records an answer.  The Linux client retries
 * a DELAYed LAYOUTGET as the same RPC after 100 ms, doubling on every
 * further DELAY, so the window must stay below that first retry.
 */
bool dyn_stripe_grant_recent(struct dyn_stripe_ctx *ctx, uint64_t clientid,
                             uint64_t fileid, uint32_t region,
                             uint64_t grant_offset);
void dyn_stripe_grant_note(struct dyn_stripe_ctx *ctx, uint64_t clientid,
                           uint64_t fileid, uint32_t region,
                           uint64_t grant_offset);

/**
 * Ahead-of-need hooks.  A region-0 RW grant that reaches the hint
 * split queues region 1; an RW grant of bounded region k that reaches
 * its tail queues region k + 1.  Never block.
 */
void dyn_stripe_region0_grant(struct dyn_stripe_ctx *ctx,
                              const struct mds_inode *inode,
                              const struct dyn_geom *geom,
                              uint64_t grant_offset, uint64_t grant_length);
void dyn_stripe_ahead(struct dyn_stripe_ctx *ctx,
                      const struct mds_inode *inode,
                      const struct dyn_geom *geom, uint32_t region,
                      uint64_t grant_offset, uint64_t grant_length);

/**
 * Final unlink.  Region 0's object is the caller's business (it is in
 * the inline map the ordinary remove path already queues); the private
 * objects of the grown regions are named only by the region records,
 * which some backends purge together with the inode.  So the caller
 * snapshots them BEFORE the namespace mutation and hands the snapshot
 * back once the unlink committed:
 *
 *   dyn_stripe_objects_snapshot()  pre-mutation, any failure leaves an
 *                                  empty list (the objects then wait for
 *                                  the scrub);
 *   dyn_stripe_unlinked()          post-commit: queues one GC row per
 *                                  object of the snapshot and of every
 *                                  record still readable (a claim that
 *                                  published in between), deletes the
 *                                  record rows and forgets the cache.
 *                                  @p snapshot may be NULL when the
 *                                  inode row still exists (orphan
 *                                  finalisation after the last CLOSE).
 * Both are no-ops for an unmarked inode.
 */
struct dyn_object_list {
    uint32_t                count;
    struct dyn_region_slot *slots;      /**< heap; dyn_stripe_objects_clear */
};

enum mds_status dyn_stripe_objects_snapshot(struct dyn_stripe_ctx *ctx,
                                            const struct mds_inode *inode,
                                            struct dyn_object_list *out);
void dyn_stripe_objects_clear(struct dyn_object_list *list);
void dyn_stripe_unlinked(struct dyn_stripe_ctx *ctx,
                         const struct mds_inode *inode,
                         const struct dyn_object_list *snapshot);

/** Forget cached records of a file (after unlink / before reuse). */
void dyn_stripe_forget(struct dyn_stripe_ctx *ctx, uint64_t fileid);

/**
 * SETATTR(size) on a marked inode: set every object of the file
 * (region-0 object included) to the sparse length @p new_size needs,
 * so bytes past the new end are discarded and a later extension reads
 * zeros, not stale data.  op_setattr calls it BEFORE the catalogue
 * write for a shrink (a failure then fails the SETATTR with
 * NFS4ERR_DELAY and leaves the size unchanged) and after it for a grow
 * (best effort).  @p inode is the inode as read before the SETATTR;
 * its size is not used.  Every object is tried; the first error is
 * returned: MDS_ERR_NOTFOUND when an object's DS is not mounted on
 * this head, MDS_ERR_IO when a truncate failed.  An object that is not
 * there holds nothing and is skipped.
 */
enum mds_status dyn_stripe_truncate(struct dyn_stripe_ctx *ctx,
                                    const struct mds_inode *inode,
                                    uint64_t new_size);

/**
 * The catalogue size of a marked inode grew from @p old_size to
 * @p new_size (LAYOUTCOMMIT, proxy WRITE): grow every object of the
 * published regions the growth reached to the sparse length the new
 * size needs, so a reader never meets a data-server EOF inside the
 * file (the Linux client ends an O_DIRECT read there).  Grow-only and
 * safe against concurrent writers (see dyn_stripe.c, object lengths).
 * Best effort; returns the first error after trying every object.
 */
enum mds_status dyn_stripe_size_grew(struct dyn_stripe_ctx *ctx,
                                     const struct mds_inode *inode,
                                     uint64_t old_size, uint64_t new_size);

/**
 * Scrub query: is the DS object ({fileid}_{coord}_0 on @p ds_id) named
 * by a published record of @p fileid?  Answers "named" (keep) whenever
 * the question cannot be settled -- a catalogue error, an unreadable
 * record, an inode that is not dynamically striped -- and "unnamed"
 * only for an inode that is gone or whose records are all readable and
 * none names the object.
 */
bool dyn_stripe_object_named(struct dyn_stripe_ctx *ctx, uint64_t fileid,
                             uint32_t ds_id, uint32_t coord);

/**
 * MDS proxy READ / WRITE for a marked inode (clients without a
 * layout).  READ zero-fills unclaimed regions and never claims; WRITE
 * claims on demand.  @p logical_size bounds the read.
 */
enum mds_status dyn_stripe_proxy_read(struct dyn_stripe_ctx *ctx,
                                      const struct mds_inode *inode,
                                      uint64_t logical_size,
                                      uint64_t offset, uint32_t count,
                                      void *buf, uint32_t *bytes_read,
                                      bool *eof);
enum mds_status dyn_stripe_proxy_write(struct dyn_stripe_ctx *ctx,
                                       const struct mds_inode *inode,
                                       uint64_t offset, const void *data,
                                       uint32_t data_len,
                                       uint32_t *bytes_written);

/** Prometheus text of the engine's counters; bytes written or -1. */
int dyn_stripe_metrics_render(const struct dyn_stripe_ctx *ctx, char *buf,
                              size_t cap);

#endif /* DYN_STRIPE_H */
