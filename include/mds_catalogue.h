/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * mds_catalogue.h -- Backend-neutral metadata catalogue interface.
 *
 * Decouples the NFS protocol layer from the storage engine.
 * The unit of work is ONE catalogue operation, committed by the
 * backend on its own (see "Transaction control" below).
 *
 * State classes:
 *
 *   Catalogue data -- inode, dirent, stripe-map, xattr, inline,
 *       DS registry, quota, GC queue, fileid allocation.
 *       Hot metadata path.  Authority vtable dispatches to
 *       the RonDB backend.
 *
 *   Recovery-critical coordination -- shared 2PC journal,
 *       layout_state, ds_layout_idx, client_recovery. Declared in
 *       mds_coordination.h so callers opt into the non-catalogue
 *       state class explicitly.
 *
 *   Ephemeral / optional -- open_state, session, DRC.
 *       Not part of the catalogue interface.
 *
 * See docs/architecture.md for full design context.
 */

#ifndef MDS_CATALOGUE_H
#define MDS_CATALOGUE_H

#include <stdbool.h>
#include <stdint.h>

#include "pnfs_mds.h"

/* Forward declarations -- callers see opaque pointers. */
struct mds_catalogue;
struct mds_cat_txn;

struct ds_prealloc_ctx;
struct mds_ds_info;
struct mds_quota_rule;
struct mds_quota_usage;
struct mds_gc_entry;
struct nfs4_stateid;
struct catalog_image;

/* -----------------------------------------------------------------------
 * Backend-neutral types
 * ----------------------------------------------------------------------- */

/**
 * Directory entry as delivered by the readdir callbacks.
 *
 * cookie is the backend-assigned READDIR cookie for this entry.  Every
 * producer (backend ns_readdir / ns_readdir_plus / ns_readdir_plus_from
 * and any adapter that builds a dirent) MUST set it.  Contract:
 *   - unique per entry within its directory (two hard links to one
 *     inode in one directory get two different cookies);
 *   - stable for the life of the dirent;
 *   - never 0, 1 or 2 (RFC 8881 reserves them: 0 is "first page" and
 *     1/2 are the "." / ".." conventions);
 *   - a later page is fetched with ns_readdir_plus_from(start_after_
 *     cookie) and returns the entries whose cookie is strictly
 *     greater, in the backend's iteration order.
 * The NFS layer hands the cookie to the client unchanged and never
 * derives it from fileid.  memdb assigns a per-dirent sequence; the
 * RonDB backend still assigns cookie = child fileid, which satisfies
 * the contract except for hard links in one directory (documented
 * expected failure until its schema change; see the
 * ns_readdir_plus_from slot in catalogue_internal.h).
 */
struct mds_cat_dirent {
	uint64_t fileid;
	uint64_t cookie;
	uint8_t  type;
	char     name[MDS_MAX_NAME + 1];
};

/**
 * Readdir callback.  Return 0 to continue, non-zero to stop.
 */
typedef int (*mds_readdir_cb)(const struct mds_cat_dirent *entry,
			      void *arg);

/**
 * READDIR_PLUS callback.  Delivers the dirent alongside the fused
 * child-inode read for that entry.
 *
 * @param dirent       Directory entry (always non-NULL).
 * @param inode        Child inode; valid only when inode_valid is true.
 *                     Contents are owned by the callee and must not be
 *                     stored by reference across the callback.
 * @param inode_valid  True when the inode read succeeded for this entry;
 *                     false when the inode no longer exists (the race
 *                     where a dirent points to a concurrently-removed
 *                     inode).  Callers must handle both paths.
 * @param arg          Caller-provided context pointer.
 * @return 0 to continue, non-zero to stop iteration.
 */
typedef int (*mds_readdir_plus_cb)(const struct mds_cat_dirent *dirent,
				   const struct mds_inode *inode,
				   bool inode_valid,
				   void *arg);

/**
 * Xattr-list callback.  Return 0 to continue, non-zero to stop.
 */
typedef int (*mds_xattr_list_cb)(const char *name, size_t name_len,
				 void *arg);

/* -----------------------------------------------------------------------
 * Lifecycle
 * ----------------------------------------------------------------------- */

/**
 * Open a metadata catalogue.
 *
 * The backend is selected by cfg->catalogue_backend and looked up in
 * the factory's registration table (catalogue_factory.c).
 *
 * @param cfg   MDS configuration.
 * @param out   Receives the catalogue handle.
 * @return MDS_OK on success; MDS_ERR_INVAL for NULL arguments, for
 *         MDS_BACKEND_NONE (no backend configured) and for a backend
 *         that is known but not compiled into this binary (see
 *         mds_catalogue_backend_available); otherwise the backend
 *         constructor's status.
 */
enum mds_status mds_catalogue_open(const struct mds_config *cfg,
				   struct mds_catalogue **out);

/* -----------------------------------------------------------------------
 * Backend registry (catalogue_factory.c)
 *
 * One static table lists every KNOWN backend and, when it is compiled
 * into this binary, its constructor.  The mds.conf name <-> enum
 * mapping is deliberately NOT here but in pnfs_common
 * (catalogue_backend_names.h: mds_catalogue_backend_from_name), so the
 * config parser resolves names without depending on the catalogue
 * core; it accepts every known name and leaves the availability
 * question to mds_catalogue_open(), which refuses a known but not
 * compiled-in backend with "not compiled in; available: ...".
 * ----------------------------------------------------------------------- */

/**
 * True when @p backend is compiled into this binary, i.e.
 * mds_catalogue_open() can construct it.  False for MDS_BACKEND_NONE
 * and for any value not in the table.
 */
bool mds_catalogue_backend_available(enum mds_catalogue_backend backend);

/**
 * Write the comma-separated names of the available backends into
 * @p buf ("rondb, memdb"), or "(none)" when nothing is compiled in.
 * The output is truncated to fit; @p cap must be > 0.
 *
 * @return The number of available backends (not the string length);
 *         0 also when buf is NULL or cap is 0.
 */
size_t mds_catalogue_backend_available_names(char *buf, size_t cap);

/**
 * Close the catalogue and free all resources.
 *
 * Safe to call with NULL.
 */
void mds_catalogue_close(struct mds_catalogue *cat);

/**
 * Release process-wide backend resources after the LAST catalogue handle
 * of the process has been closed.
 *
 * Some client libraries hold once-per-process state that a handle
 * close cannot release: the FoundationDB client runs one network
 * thread per process and stopping it is terminal, so no open() may
 * follow.  The daemon calls this exactly once, after its final
 * mds_catalogue_close() and before the log is shut down; the test
 * harness calls it at exit.  Backends that need it register a hook
 * with mds_catalogue_register_process_shutdown() when they start their
 * process-wide state; each registered hook runs once, in reverse
 * registration order, and the table is emptied.  Safe to call with no
 * hooks registered and safe to call more than once.  Backends without
 * process-wide state (RonDB, memdb) register nothing.
 */
void mds_catalogue_process_shutdown(void);

/**
 * Register a backend's process-shutdown hook (backend constructors
 * only).  Bounded static table; a hook already registered is not added
 * twice.
 *
 * @return MDS_OK; MDS_ERR_INVAL for NULL; MDS_ERR_NOSPC when the table
 *         is full.
 */
enum mds_status mds_catalogue_register_process_shutdown(void (*hook)(void));

/** Return the backend's native client handle (e.g. RonDB shim handle)
 *  for backend-specific tools.  Returns NULL if cat is NULL or the
 *  backend exposes no native handle (in-memory test backend). */
void *mds_catalogue_backend_handle(const struct mds_catalogue *cat);

/**
 * Idempotent schema bootstrap: create missing tables and seed the
 * bootstrap rows (schema version, fileid counter, root inode).
 *
 * @return MDS_OK on success; MDS_ERR_NOSUPPORT when the backend has
 *         nothing to bootstrap (see mds_catalogue_bootstrap_supported);
 *         MDS_ERR_INVAL on a NULL handle.
 */
enum mds_status mds_catalogue_bootstrap(struct mds_catalogue *cat);

/** True when the backend implements bootstrap. */
bool mds_catalogue_bootstrap_supported(const struct mds_catalogue *cat);

/**
 * True when the catalogue is ONE authority shared by every MDS node,
 * i.e. an inode is visible from all MDSes and a cross-subtree rename
 * moves only the dirent (MDS_CAT_CAP_SHARED_AUTHORITY).  False for a
 * NULL handle.
 */
bool mds_catalogue_shared_authority(const struct mds_catalogue *cat);

/* -----------------------------------------------------------------------
 * Changefeed / catalog-image feed (optional lifecycle slots)
 *
 * A backend that can replay other MDS nodes' mutations into a local
 * catalog_image exposes a background feed.  The daemon starts it only
 * when catalog_image_mode != off AND the backend has the slots;
 * otherwise it runs authority-only.  The image is caller-owned and
 * must outlive the feed (stop before destroying it).
 * ----------------------------------------------------------------------- */

/**
 * Start the backend's changefeed feed into @p image.
 *
 * @param cat               Catalogue handle.
 * @param image             Caller-owned catalog image to apply deltas to.
 * @param self_mds_id       This MDS's id (its own stream is skipped).
 * @param poll_interval_ms  Polling cadence; 0 = backend default.
 * @return MDS_OK; MDS_ERR_NOSUPPORT when the backend has no feed (see
 *         mds_catalogue_image_feed_supported); MDS_ERR_INVAL on a NULL
 *         handle or image; or the backend's status unchanged.
 */
enum mds_status mds_catalogue_image_feed_start(struct mds_catalogue *cat,
					       struct catalog_image *image,
					       uint32_t self_mds_id,
					       uint32_t poll_interval_ms);

/**
 * Stop (and join) the backend's changefeed feed.  Safe when no feed
 * is running.
 *
 * @return MDS_OK; MDS_ERR_NOSUPPORT when the backend has no feed;
 *         MDS_ERR_INVAL on a NULL handle.
 */
enum mds_status mds_catalogue_image_feed_stop(struct mds_catalogue *cat);

/** True when the backend implements both image feed slots.  False for
 *  a NULL handle. */
bool mds_catalogue_image_feed_supported(const struct mds_catalogue *cat);

/**
 * Backend client-side behaviour counters (cumulative, monotonic).
 *
 * Populated from the backend's own client library instrumentation
 * (e.g. the NDB API per-object counters), so reading them costs the
 * hot path nothing.  exec_waits is the number of backend round trips
 * (times a request thread blocked on a data-node response) -- the
 * denominator-free way to measure metadata cost: sample before and
 * after a workload phase and divide the delta by the op count.
 */
struct mds_cat_backend_client_stats {
	uint64_t exec_waits;      /**< Backend execute round trips. */
	uint64_t scan_waits;      /**< Scan-batch waits. */
	uint64_t meta_waits;      /**< Dictionary/meta waits. */
	uint64_t wait_nanos;      /**< Nanoseconds blocked on the backend. */
	uint64_t bytes_sent;      /**< Bytes sent to the backend. */
	uint64_t bytes_recvd;     /**< Bytes received from the backend. */
	uint64_t txn_started;     /**< Backend transactions started. */
	uint64_t txn_committed;   /**< Backend transactions committed. */
	uint64_t txn_aborted;     /**< Backend transactions aborted. */
	uint64_t txn_closed;      /**< Backend transactions closed. */
	uint64_t pk_ops;          /**< Primary-key operations. */
	uint64_t uk_ops;          /**< Unique-key operations. */
	uint64_t table_scans;     /**< Full table scans. */
	uint64_t range_scans;     /**< Index range scans. */
	uint64_t read_rows;       /**< Rows returned to the API. */
	uint64_t client_objects;  /**< Client objects aggregated. */
};

/**
 * Fill @p out with the backend's client-side counters.
 *
 * @return MDS_OK on success; MDS_ERR_NOSUPPORT when the backend has
 *         no client instrumentation (e.g. the in-memory test backend);
 *         MDS_ERR_INVAL on NULL arguments.
 */
enum mds_status mds_cat_backend_client_stats(
	struct mds_catalogue *cat,
	struct mds_cat_backend_client_stats *out);

/* -----------------------------------------------------------------------
 * Transaction control
 *
 * struct mds_cat_txn is a GROUPING CONTEXT, not a database
 * transaction.  Every mds_cat_* / mds_coord_* write is self-contained:
 * the backend commits it on its own, whether txn is NULL or not.  A
 * non-NULL txn never joins operations into one atomic unit on any
 * backend; mds_cat_txn_commit() and mds_cat_txn_abort() only free the
 * token.  Consequently a sequence such as
 *
 *     mds_cat_txn_begin(cat, MDS_CAT_TXN_WRITE, &txn);
 *     mds_cat_inode_put(cat, txn, &inode);
 *     mds_cat_dirent_put(cat, txn, parent, name, ...);
 *     mds_cat_txn_abort(txn);
 *
 * leaves BOTH rows committed, and a crash between the two puts leaves
 * exactly one of them.  Callers that need several records to change
 * together must use a fused operation; multi-record atomicity exists
 * ONLY there:
 *
 *     mds_cat_ns_create_wide          inode + dirent + stripe map +
 *                                     parent touch
 *     mds_cat_ns_create_with_layout   ns_create + layout_state row
 *     mds_cat_ns_remove_known_gc      dirent + inode + GC rows
 *     mds_cat_ns_rename[_flags]       both dirents + parents (+ victim)
 *     mds_coord_layoutget_fused       stripe map read + layout_state row
 *
 * Every other operation is exactly as atomic as the backend makes
 * that one call; atomicity never spans two calls.
 *
 * Read operations do not take a token and observe the backend's
 * committed state at the time of the call.
 * ----------------------------------------------------------------------- */

enum mds_cat_txn_flags {
	MDS_CAT_TXN_WRITE    = 0,
	MDS_CAT_TXN_RDONLY   = 1,
};

/**
 * Allocate a grouping token.  The token records the catalogue and the
 * flags for callers that pass it through uniformly; it does not start
 * anything in the backend.
 *
 * @return MDS_OK, MDS_ERR_INVAL on NULL arguments, MDS_ERR_NOMEM.
 */
enum mds_status mds_cat_txn_begin(struct mds_catalogue *cat,
				  enum mds_cat_txn_flags flags,
				  struct mds_cat_txn **out);

/** Free the token.  Nothing is committed here: every operation issued
 *  with it has already been committed by the backend individually.
 *  @return MDS_OK, MDS_ERR_INVAL for NULL. */
enum mds_status mds_cat_txn_commit(struct mds_cat_txn *txn);

/** Free the token.  Nothing is rolled back: every operation issued with
 *  it has already been committed by the backend individually.  NULL is
 *  ignored. */
void mds_cat_txn_abort(struct mds_cat_txn *txn);

/* -----------------------------------------------------------------------
 * Catalogue data -- Namespace
 *
 * Each operation is self-contained (atomic commit) whether txn is NULL
 * or not; see "Transaction control" above.
 * ----------------------------------------------------------------------- */

/** Create a file/directory: inode + dirent + parent touch. */
enum mds_status mds_cat_ns_create(struct mds_catalogue *cat,
				  struct mds_cat_txn *txn,
				  uint64_t parent_fileid,
				  const char *name,
				  enum mds_file_type type,
				  uint32_t mode,
				  uint64_t uid, uint64_t gid,
				  struct ds_prealloc_ctx *prealloc,
				  struct mds_inode *out);

/**
 * mds_cat_ns_create with extra inode flag bits committed in the same
 * create transaction.  Only MDS_IFLAG_DYN_WORD_MASK bits (the dynamic
 * striping geometry word) are admitted, and only for regular files;
 * anything else is MDS_ERR_INVAL before the backend is called.  With
 * @p inode_flags == 0 this is exactly mds_cat_ns_create.
 */
enum mds_status mds_cat_ns_create_flags(struct mds_catalogue *cat,
					struct mds_cat_txn *txn,
					uint64_t parent_fileid,
					const char *name,
					enum mds_file_type type,
					uint32_t mode,
					uint64_t uid, uint64_t gid,
					uint32_t inode_flags,
					struct ds_prealloc_ctx *prealloc,
					struct mds_inode *out);
/**
 * Atomically create a preallocated wide regular file.
 *
 * Inserts the supplied child inode, its insert-only parent dirent, the exact
 * stripe-map header and entries, and the parent timestamp/change update in
 * one backend transaction.  @p child must contain a unique preallocated
 * fileid and must not carry MDS_IFLAG_HPC_CREATE_PENDING.
 *
 * @param cat            Catalogue handle.
 * @param parent_fileid  Parent directory fileid.
 * @param name           New child name.
 * @param child          Fully initialized child inode.
 * @param stripe_count   Number of logical stripes.
 * @param stripe_unit    Bytes per logical stripe.
 * @param mirror_count   Mirrors per logical stripe.
 * @param entries        Stripe-major DS entries.
 * @return MDS_OK on success, MDS_ERR_EXISTS on name collision, or an error.
 *
 * @param[out] safe_to_discard  Set true only when the create is PROVEN not to
 *   have published a live file at @p child->fileid (genuine foreign EXISTS or a
 *   definitive abort), so the caller may reclaim the DS bundle.  Set false on
 *   success and on any indeterminate result (MDS_ERR_DELAY), where the commit
 *   may have landed and the DS bundle must NOT be reclaimed.
 *
 * Ownership: callers retain @p child and @p entries.
 * Thread safety: backend transaction serializes concurrent namespace changes.
 */
enum mds_status mds_cat_ns_create_wide(
	struct mds_catalogue *cat,
	uint64_t parent_fileid,
	const char *name,
	const struct mds_inode *child,
	uint32_t stripe_count,
	uint64_t stripe_unit,
	uint32_t mirror_count,
	const struct mds_ds_map_entry *entries,
	bool *safe_to_discard);

/**
 * Fused CREATE + layout pre-grant in ONE backend transaction.
 *
 * ns_create semantics for the child (inode + dirent + parent touch +
 * the 1x1 stripe map from the prealloc pop) plus, when
 * @p layout_clientid != 0, the layout_state row and its indexes for
 * the grant described by (iomode, offset, length, stateid, mds_id).
 * A LAYOUTGET later in the same compound can then be served without a
 * backend round trip.
 *
 * @param[out] layout_ok  True iff the layout grant was persisted.
 *   Always written (false on error / NOSUPPORT).
 * @param[out] layout_entry_out  Optional.  Receives the DS entry of
 *   the single prealloc pop the transaction used; zeroed when no pop
 *   happened.
 * @param[out] layout_pop_stripe_unit_out  Optional.  Stripe unit of
 *   that pop, exactly as persisted in the stripe-map header; 0 when no
 *   pop happened.  Doubles as the "a pop happened" indicator.
 * @param inode_flags  Extra inode flag bits committed with the create
 *   (MDS_IFLAG_DYN_WORD_MASK bits only, regular files only; 0 = none),
 *   as for mds_cat_ns_create_flags.
 * @return MDS_OK, MDS_ERR_EXISTS on name collision, MDS_ERR_NOSUPPORT
 *   when the backend has no fused path (callers fall back to
 *   mds_cat_ns_create; see mds_cat_ns_create_with_layout_supported),
 *   or a backend error.
 */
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
	uint64_t *layout_pop_stripe_unit_out);

/** True when the backend implements the fused create + layout grant. */
bool mds_cat_ns_create_with_layout_supported(
	const struct mds_catalogue *cat);

/** Remove a dirent + inode (if nlink drops to 0) + parent touch. */
enum mds_status mds_cat_ns_remove(struct mds_catalogue *cat,
				  struct mds_cat_txn *txn,
				  uint64_t parent_fileid,
				  const char *name);

/**
 * Remove when the child inode was already looked up (skips re-read).
 *
 * @p child is the caller's snapshot; a backend that re-validates it
 * inside the removing transaction answers MDS_ERR_STALE -- nothing
 * changed -- when the name no longer resolves to child->fileid or the
 * live link count contradicts the final/non-final shape derived from
 * child->nlink.  The caller re-resolves and decides again (a backend
 * that resolves the name itself never answers STALE here).
 */
enum mds_status mds_cat_ns_remove_known(struct mds_catalogue *cat,
					struct mds_cat_txn *txn,
					uint64_t parent_fileid,
					const char *name,
					const struct mds_inode *child,
					uint32_t stripe_count);

struct mds_ds_map_entry;

/**
 * Fused final-unlink: remove-known semantics PLUS the caller's GC
 * rows committed in the same backend transaction.
 *
 * For the final unlink of a regular file, the caller passes the
 * de-duplicated per-DS entries of the file's stripe map; the backend
 * commits the namespace remove and the GC-queue rows atomically.
 * This removes the separate per-DS gc_enqueue commit from the REMOVE
 * hot path and closes the crash window where the name is gone but
 * the DS objects are not yet queued for collection.
 *
 * @param gc_entries      Unique-DS entries to enqueue (ds_id + FH).
 * @param gc_entry_count  Number of entries (> 0 for a real fold).
 * @param gc_sweep_hint   MDS_GC_SWEEP_* coverage stamped on every row
 *                        (typically MDS_GC_SWEEP_GEOM(sc, mc) of the
 *                        file's stripe map; 0 = legacy dense sweep).
 * @param gc_folded       Receives true when the rows were committed
 *                        with the remove; false when the remove
 *                        degenerated to a plain known-remove.
 * @return MDS_OK on success.  MDS_ERR_NOSUPPORT when the backend has
 *         no fused path (caller must run the legacy split path).
 *         MDS_ERR_STALE when the dirent no longer resolves to @child
 *         (concurrent replace) or @child is no longer the final link
 *         (concurrent LINK): nothing changed, *gc_folded is false, the
 *         caller re-resolves.
 */
enum mds_status mds_cat_ns_remove_known_gc(struct mds_catalogue *cat,
					   struct mds_cat_txn *txn,
					   uint64_t parent_fileid,
					   const char *name,
					   const struct mds_inode *child,
					   uint32_t stripe_count,
					   const struct mds_ds_map_entry *gc_entries,
					   uint32_t gc_entry_count,
					   uint32_t gc_sweep_hint,
					   bool *gc_folded);

/** Atomic rename: src dirent -> dst dirent + parent touches. */
enum mds_status mds_cat_ns_parent_touch(struct mds_catalogue *cat,
                                        uint64_t fileid,
                                        uint64_t change_delta,
                                        struct timespec stamp);
bool mds_cat_ns_parent_touch_supported(const struct mds_catalogue *cat);

enum mds_status mds_cat_ns_rename(struct mds_catalogue *cat,
				  struct mds_cat_txn *txn,
				  uint64_t src_parent,
				  const char *src_name,
				  uint64_t dst_parent,
				  const char *dst_name);

/*
 * ns_rename behaviour flags.
 *
 * MDS_CAT_RNF_KEEP_DST_ORPHAN — when the rename overwrites the LAST
 * link of a regular file, keep the overwritten inode row instead of
 * deleting it: nlink stays 0 and MDS_IFLAG_UNLINK_ORPHAN is set in
 * the same rename transaction.  Used when live opens reference the
 * overwritten file (POSIX unlink-of-open semantics); the caller
 * finalizes the orphan after the last CLOSE.  Non-final links and
 * non-regular targets are unaffected by the flag.
 */
#define MDS_CAT_RNF_KEEP_DST_ORPHAN (1U << 0)

/**
 * Flags-aware rename.  With ns_flags == 0 behaves exactly like
 * mds_cat_ns_rename.  Returns MDS_ERR_NOSUPPORT when ns_flags != 0
 * and the backend does not implement the flags-aware op (callers
 * choose their own degradation).
 */
enum mds_status mds_cat_ns_rename_flags(struct mds_catalogue *cat,
					struct mds_cat_txn *txn,
					uint64_t src_parent,
					const char *src_name,
					uint64_t dst_parent,
					const char *dst_name,
					uint32_t ns_flags);

/** Hard link: create dirent + bump nlink on target. */
enum mds_status mds_cat_ns_link(struct mds_catalogue *cat,
				struct mds_cat_txn *txn,
				uint64_t parent_fileid,
				const char *name,
				uint64_t target_fileid);

/** Lookup: dirent resolve + child inode read. */
enum mds_status mds_cat_ns_lookup(struct mds_catalogue *cat,
				  uint64_t parent_fileid,
				  const char *name,
				  struct mds_inode *child);

/** Read inode by fileid. */
enum mds_status mds_cat_ns_getattr(struct mds_catalogue *cat,
				   uint64_t fileid,
				   struct mds_inode *inode);

/** Update inode fields selected by mask. */
enum mds_status mds_cat_ns_setattr(struct mds_catalogue *cat,
				   struct mds_cat_txn *txn,
				   uint64_t fileid,
				   const struct mds_inode *attrs,
				   uint32_t mask);

/** Iterate directory entries (start_after = NULL for first page).
 *  When max_entries > 0, return at most that many entries (0 = unlimited). */
enum mds_status mds_cat_ns_readdir(struct mds_catalogue *cat,
				   uint64_t parent_fileid,
				   const char *start_after,
				   uint32_t max_entries,
				   struct mds_cat_txn *txn,
				   mds_readdir_cb cb, void *ctx);

/**
 * Look up a directory entry name by child fileid within a parent.
 * Used by the readdir_plus_from_cookie fallback to translate a
 * cookie back into a start_after name; only meaningful while the
 * backend assigns cookie = child fileid.
 */
enum mds_status mds_cat_ns_dirent_name_for_child(
	struct mds_catalogue *cat,
	uint64_t parent_fileid,
	uint64_t child_fileid,
	char *name_out,
	size_t name_out_len);

/**
 * Iterate directory entries delivering dirent + child inode together
 * in a single backend call (the RonDB backend fuses the DIRENTS scan
 * and the per-entry INODES reads into one NDB transaction).
 *
 * Backends that do not implement a native fused path fall back to
 * mds_cat_ns_readdir followed by a per-entry mds_cat_ns_getattr; the
 * callback signature is identical regardless of which path was taken.
 *
 * @param cat           Catalogue handle.
 * @param parent_fileid Directory fileid.
 * @param start_after   NULL for first page; otherwise skip entries
 *                      whose names are <= start_after (bytewise).
 * @param max_entries   Maximum entries to return (0 = unlimited).
 * @param txn           Reserved for future use; pass NULL.
 * @param cb            Called once per entry.
 * @param ctx           Passed to cb.
 * @return MDS_OK on success or a backend error code.
 */
enum mds_status mds_cat_ns_readdir_plus(struct mds_catalogue *cat,
					uint64_t parent_fileid,
					const char *start_after,
					uint32_t max_entries,
					struct mds_cat_txn *txn,
					mds_readdir_plus_cb cb,
					void *ctx);

/**
 * Fused readdir_plus resumed by a READDIR cookie: the
 * struct mds_cat_dirent.cookie of the last entry the caller received
 * (0 for the first page).  Entries whose cookie is strictly greater
 * than @cookie are returned in the backend's iteration order, up to
 * @max_entries; each carries its own cookie for the next resume.
 *
 * Fast path: backends exposing ns_readdir_plus_from satisfy this with
 * an indexed range scan (O(log N + page)).  Fallback: the cookie is
 * translated back to a name via dirent_name_for_child and the
 * name-order ns_readdir_plus resume is used, preserving behaviour on
 * backends without the cursor (valid only while that backend assigns
 * cookie = child fileid).  A stale cookie (its entry was removed)
 * yields an empty, drained page on the fallback path; the fast path is
 * inherently safe because the resume is a strict cookie > @cookie
 * range.
 */
enum mds_status mds_cat_ns_readdir_plus_from_cookie(
					struct mds_catalogue *cat,
					uint64_t parent_fileid,
					uint64_t cookie,
					uint32_t max_entries,
					struct mds_cat_txn *txn,
					mds_readdir_plus_cb cb,
					void *ctx);

/**
 * Resolve an absolute namespace path to its fileid.
 *
 * Walks the namespace from root using backend-neutral lookup operations.
 *
 * @param cat         Catalogue handle.
 * @param path        Absolute path beginning with '/'.
 * @param out_fileid  Receives the resolved fileid.
 * @return MDS_OK on success, MDS_ERR_NOTFOUND if a component is missing,
 *         or MDS_ERR_INVAL for invalid input.
 */
enum mds_status mds_cat_resolve_path(struct mds_catalogue *cat,
				     const char *path,
				     uint64_t *out_fileid);

/** Adjust nlink without full setattr. */
enum mds_status mds_cat_ns_nlink_adjust(struct mds_catalogue *cat,
					uint64_t fileid, int32_t delta);

/** Allocate a globally unique fileid. */
enum mds_status mds_cat_alloc_fileid(struct mds_catalogue *cat,
				     struct mds_cat_txn *txn,
				     uint64_t *fileid);

/* -----------------------------------------------------------------------
 * Catalogue data -- Low-level inode/dirent ops
 *
 * These supplement the higher-level ns_* operations for callers
 * that need direct inode or dirent access without the composite
 * create/remove/rename semantics.
 * ----------------------------------------------------------------------- */

/** Read a dirent: resolve (parent, name) -> (fileid, type). */
enum mds_status mds_cat_dirent_get(struct mds_catalogue *cat,
				   uint64_t parent_fileid,
				   const char *name,
				   uint64_t *child_fileid,
				   uint8_t *child_type);

/** Write a dirent directly (used by 2PC rename, migration). */
enum mds_status mds_cat_dirent_put(struct mds_catalogue *cat,
				   struct mds_cat_txn *txn,
				   uint64_t parent_fileid,
				   const char *name,
				   uint64_t child_fileid,
				   uint8_t child_type);

/** Insert a dirent; MDS_ERR_EXISTS if the name is already present.
 * Create paths MUST use this instead of mds_cat_dirent_put -- the
 * put variant overwrites an existing name and orphans its inode. */
enum mds_status mds_cat_dirent_insert(struct mds_catalogue *cat,
				      struct mds_cat_txn *txn,
				      uint64_t parent_fileid,
				      const char *name,
				      uint64_t child_fileid,
				      uint8_t child_type);

/** Delete a single dirent (used by 2PC rename, migration). */
enum mds_status mds_cat_dirent_del(struct mds_catalogue *cat,
				   struct mds_cat_txn *txn,
				   uint64_t parent_fileid,
				   const char *name);

/** Check if a directory is empty. */
enum mds_status mds_cat_dir_is_empty(struct mds_catalogue *cat,
				     uint64_t parent_fileid,
				     bool *empty);

/** Delete an inode by fileid (used by remove when nlink == 0). */
enum mds_status mds_cat_inode_del(struct mds_catalogue *cat,
				  struct mds_cat_txn *txn,
				  uint64_t fileid);

/** Write full inode (non-masked put). */
enum mds_status mds_cat_inode_put(struct mds_catalogue *cat,
				  struct mds_cat_txn *txn,
				  const struct mds_inode *inode);

/** Flush backend to durable storage (no-op for RonDB). */
enum mds_status mds_cat_sync(struct mds_catalogue *cat);

/* -----------------------------------------------------------------------
 * Catalogue data -- Inline data (small file acceleration)
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_inline_get(struct mds_catalogue *cat,
				   uint64_t fileid,
				   void *buf, uint32_t buflen,
				   uint32_t *outlen);

enum mds_status mds_cat_inline_put(struct mds_catalogue *cat,
				   struct mds_cat_txn *txn,
				   uint64_t fileid,
				   const void *buf, uint32_t len);

enum mds_status mds_cat_inline_del(struct mds_catalogue *cat,
				   struct mds_cat_txn *txn,
				   uint64_t fileid);

/* -----------------------------------------------------------------------
 * Catalogue data -- Extended attributes
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_xattr_get(struct mds_catalogue *cat,
				  uint64_t fileid, const char *name,
				  void **val, uint32_t *vallen);

enum mds_status mds_cat_xattr_put(struct mds_catalogue *cat,
				  struct mds_cat_txn *txn,
				  uint64_t fileid, const char *name,
				  const void *val, uint32_t vallen);

enum mds_status mds_cat_xattr_del(struct mds_catalogue *cat,
				  struct mds_cat_txn *txn,
				  uint64_t fileid, const char *name);

enum mds_status mds_cat_xattr_list(struct mds_catalogue *cat,
				   uint64_t fileid,
				   mds_xattr_list_cb cb, void *ctx);

enum mds_status mds_cat_xattr_exists(struct mds_catalogue *cat,
				     uint64_t fileid,
				     const char *name);

/*
 * Guard the owning inode must satisfy for mds_cat_xattr_insert_if_absent:
 * its type must equal required_type (0 = any type), every bit of
 * required_flags must be set and no bit of forbidden_flags may be set.
 * A missing inode never satisfies the guard.
 */
struct mds_xattr_guard {
	uint8_t  required_type;
	uint32_t required_flags;
	uint32_t forbidden_flags;
};

/**
 * Insert an xattr row only when no row of that name exists, in one
 * backend transaction that also reads the owning inode under a shared
 * lock and checks @a guard.  The row is never overwritten and the
 * inode is not modified (no ctime/change touch: the rows this exists
 * for are server-internal and hidden from clients).
 *
 * This is the publication primitive of dynamic striping: whoever
 * inserts first owns the region, a loser sees EXISTS and adopts the
 * stored row, and a file that has started deletion cannot gain a row.
 *
 * @return MDS_OK inserted; MDS_ERR_EXISTS a row exists (nothing
 *         written -- read it back and compare); MDS_ERR_STALE the
 *         guard failed or the inode is missing (nothing written);
 *         MDS_ERR_INDOUBT the commit outcome is unknown (re-send the
 *         identical row: EXISTS then means it landed); MDS_ERR_IO;
 *         MDS_ERR_NOSUPPORT when the backend has no slot (feature off).
 */
enum mds_status mds_cat_xattr_insert_if_absent(struct mds_catalogue *cat,
					       struct mds_cat_txn *txn,
					       uint64_t fileid,
					       const char *name,
					       const void *val, uint32_t vallen,
					       const struct mds_xattr_guard *guard);

/** True when the backend populates the insert-if-absent slot. */
bool mds_cat_xattr_insert_if_absent_supported(const struct mds_catalogue *cat);

/* -----------------------------------------------------------------------
 * Catalogue data -- Stripe maps
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_stripe_map_get(struct mds_catalogue *cat,
				       uint64_t fileid,
				       uint32_t *stripe_count,
				       uint64_t *stripe_unit,
				       uint32_t *mirror_count,
				       struct mds_ds_map_entry **entries);

enum mds_status mds_cat_stripe_map_put(struct mds_catalogue *cat,
				       struct mds_cat_txn *txn,
				       uint64_t fileid,
				       uint32_t stripe_count,
				       uint64_t stripe_unit,
				       uint32_t mirror_count,
				       const struct mds_ds_map_entry *entries);

enum mds_status mds_cat_stripe_map_del(struct mds_catalogue *cat,
				       struct mds_cat_txn *txn,
				       uint64_t fileid);

/**
 * Scan all stripe map entries.
 *
 * Calls @a cb for each stripe map record.  If cb returns non-zero,
 * the scan stops early.  Used by rebalance/resilver to find files
 * on a specific DS.
 *
 * @param cat  Catalogue handle.
 * @param cb   Callback per entry (same signature as stripe_map_scan_cb).
 * @param ctx  Opaque context for cb.
 * @return MDS_OK on success.
 */
typedef int (*mds_cat_stripe_map_scan_cb)(uint64_t fileid,
					 uint32_t stripe_count,
					 uint64_t stripe_unit,
					 uint32_t mirror_count,
					 const struct mds_ds_map_entry *entries,
					 void *ctx);

enum mds_status mds_cat_stripe_map_scan(struct mds_catalogue *cat,
					mds_cat_stripe_map_scan_cb cb,
					void *ctx);

/* -----------------------------------------------------------------------
 * Catalogue data -- DS registry
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_ds_get(struct mds_catalogue *cat,
			       uint32_t ds_id,
			       struct mds_ds_info *info);

enum mds_status mds_cat_ds_put(struct mds_catalogue *cat,
			       struct mds_cat_txn *txn,
			       const struct mds_ds_info *info);

enum mds_status mds_cat_ds_del(struct mds_catalogue *cat,
			       struct mds_cat_txn *txn,
			       uint32_t ds_id);

enum mds_status mds_cat_ds_list(struct mds_catalogue *cat,
				struct mds_ds_info **list,
				uint32_t *count);

enum mds_status mds_cat_ds_provision_get(struct mds_catalogue *cat,
					 uint32_t ds_id,
					 uint8_t *secret,
					 uint32_t secret_len,
					 uint64_t *epoch);

enum mds_status mds_cat_ds_provision_put(struct mds_catalogue *cat,
					 struct mds_cat_txn *txn,
					 uint32_t ds_id,
					 const uint8_t *secret,
					 uint32_t secret_len,
					 uint64_t epoch);

enum mds_status mds_cat_ds_provision_del(struct mds_catalogue *cat,
					 struct mds_cat_txn *txn,
					 uint32_t ds_id);

/* -----------------------------------------------------------------------
 * Catalogue data -- Quota
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_quota_rule_get(struct mds_catalogue *cat,
				       uint8_t scope_type,
				       uint64_t scope_id,
				       struct mds_quota_rule *rule);

enum mds_status mds_cat_quota_rule_put(struct mds_catalogue *cat,
				       struct mds_cat_txn *txn,
				       uint8_t scope_type,
				       uint64_t scope_id,
				       const struct mds_quota_rule *rule);

enum mds_status mds_cat_quota_usage_get(struct mds_catalogue *cat,
					uint8_t usage_type,
					uint64_t scope_id,
					struct mds_quota_usage *usage);

enum mds_status mds_cat_quota_usage_put(struct mds_catalogue *cat,
					struct mds_cat_txn *txn,
					uint8_t usage_type,
					uint64_t scope_id,
					const struct mds_quota_usage *usage);

/* -----------------------------------------------------------------------
 * Catalogue data -- GC queue
 * ----------------------------------------------------------------------- */

/* --- Async-REMOVE delete manifest (ported, schema v10) --- */
struct mds_remove_pending_entry;
typedef int (*mds_cat_remove_pending_scan_cb)(
		const struct mds_remove_pending_entry *entry, void *ctx);

enum mds_status mds_cat_remove_pending_enqueue(struct mds_catalogue *cat,
					       struct mds_cat_txn *txn,
					       uint64_t dir_fileid,
					       const char *name,
					       uint64_t child_fileid,
					       uint64_t child_generation,
					       uint64_t *seq_out);
enum mds_status mds_cat_remove_pending_enqueue_unlink(struct mds_catalogue *cat,
					       struct mds_cat_txn *txn,
					       uint64_t dir_fileid,
					       const char *name,
					       uint64_t child_fileid,
					       uint64_t child_generation,
					       uint64_t *seq_out);
enum mds_status mds_cat_remove_pending_peek_batch(
		struct mds_catalogue *cat, uint64_t now_ns,
		struct mds_remove_pending_entry *entries,
		uint32_t cap, uint32_t *n_out);
enum mds_status mds_cat_remove_pending_claim(
		struct mds_catalogue *cat, uint64_t remove_seq,
		uint32_t mds_id, uint64_t boot_epoch,
		uint64_t now_ns, uint64_t claim_ttl_ns);
enum mds_status mds_cat_remove_pending_complete(struct mds_catalogue *cat,
						uint64_t remove_seq);
enum mds_status mds_cat_remove_pending_bump_retry(struct mds_catalogue *cat,
						  uint64_t remove_seq);
enum mds_status mds_cat_remove_pending_count(struct mds_catalogue *cat,
					     uint32_t *count);
enum mds_status mds_cat_remove_pending_scan_all(
		struct mds_catalogue *cat,
		mds_cat_remove_pending_scan_cb cb, void *ctx);

/* Minimal ns_remove info result: the pre-remove child
 * inode snapshot.  Only child_pre is consumed by the remove manifest's
 * executor; the verified/info remove ops themselves are NOT ported
 * (their dispatchers return NOSUPPORT below) — the delete-at-ack drain
 * always takes the inode-inference path. */
struct mds_ns_remove_info {
	struct mds_inode child_pre;
};

enum mds_status mds_cat_ns_remove_info_flags(struct mds_catalogue *cat,
		struct mds_cat_txn *txn, uint64_t parent_fileid,
		const char *name, struct mds_ns_remove_info *out,
		uint32_t ns_flags);
enum mds_status mds_cat_ns_remove_info_verified_flags(
		struct mds_catalogue *cat, struct mds_cat_txn *txn,
		uint64_t parent_fileid, const char *name,
		uint64_t expected_child_fid, uint64_t expected_generation,
		struct mds_ns_remove_info *out, uint32_t ns_flags);
#define MDS_CAT_NSF_DEFER_PARENT (1U << 0)

enum mds_status mds_cat_gc_enqueue(struct mds_catalogue *cat,
				   struct mds_cat_txn *txn,
				   uint64_t fileid,
				   uint32_t ds_id,
				   const uint8_t *nfs_fh,
				   uint32_t fh_len);

/**
 * Like mds_cat_gc_enqueue, with an explicit MDS_GC_SWEEP_* hint
 * (pnfs_mds.h) telling the ds_gc drainer which (stripe, mirror) DS
 * files the row covers.  Callers that know the file's stripe map
 * geometry MUST use this variant with MDS_GC_SWEEP_GEOM(sc, mc) --
 * the hintless wrapper's legacy dense sweep stops at the first
 * absent stripe and silently leaks every backing file of a wide
 * (multi-stripe) layout whose stripe on that DS is not stripe 0.
 * Single-slot reclaimers (rebalance movers) pass
 * MDS_GC_SWEEP_SLOT(stripe, mirror).
 */
enum mds_status mds_cat_gc_enqueue_hint(struct mds_catalogue *cat,
					struct mds_cat_txn *txn,
					uint64_t fileid,
					uint32_t ds_id,
					const uint8_t *nfs_fh,
					uint32_t fh_len,
					uint32_t sweep_hint);

enum mds_status mds_cat_gc_peek(struct mds_catalogue *cat,
				struct mds_gc_entry *entry);

/**
 * Batched peek: fetch up to @a cap of the oldest queued entries in a
 * single backend call.
 *
 * Backends that implement this op natively (e.g. RonDB shim's single
 * full-table scan that keeps the smallest-cap seqs) drop the per-row
 * scan amortisation cost from O(N) per entry to O(N) per batch.
 * Backends that do not implement it fall back to a single mds_cat_gc_peek
 * call inside the dispatcher, so callers may use this entry point
 * unconditionally.
 *
 * @param cat      Catalogue handle.
 * @param entries  Caller-allocated array, must have room for @a cap.
 * @param cap      Maximum entries to return.  Must be >= 1.
 * @param[out] n_out  Receives the number of entries written (0..cap).
 *                Always set to 0 on error.
 * @return MDS_OK on success (including the empty-queue case where
 *         *n_out == 0), MDS_ERR_INVAL on bad arguments, or a
 *         backend-specific error.
 */
enum mds_status mds_cat_gc_peek_batch(struct mds_catalogue *cat,
				      struct mds_gc_entry *entries,
				      uint32_t cap,
				      uint32_t *n_out);

enum mds_status mds_cat_gc_dequeue(struct mds_catalogue *cat,
				   struct mds_cat_txn *txn,
				   uint64_t gc_seq);

enum mds_status mds_cat_gc_count(struct mds_catalogue *cat,
				 uint32_t *count);


/* -----------------------------------------------------------------------
 * Catalogue data -- DS prealloc pool (ENABLE_DS_PREALLOC)
 *
 * Persisted ring of precreated DS stub files (fileid PK, ds_id, FH,
 * owner_mds_id) so the pool survives a daemon restart.  Optional:
 * backends that leave the vtable slots NULL return MDS_ERR_NOSUPPORT and
 * the prealloc engine runs in-memory only.  struct
 * mds_prealloc_pool_row is defined in pnfs_mds.h.
 * ----------------------------------------------------------------------- */

/** Persist one precreated slot.  fileid is the PK. */
enum mds_status mds_cat_prealloc_pool_insert(struct mds_catalogue *cat,
		uint64_t fileid, uint32_t ds_id, const uint8_t *nfs_fh,
		uint32_t fh_len, uint32_t owner_mds_id, uint32_t stripe_unit);

/** Remove a slot row once it has been consumed (or reclaimed). */
enum mds_status mds_cat_prealloc_pool_delete(struct mds_catalogue *cat,
		uint64_t fileid);

/**
 * Scan the pool rows owned by @a owner_mds_id (0 = all).  Allocates
 * *rows_out (caller frees with free()); *n_out gets the count.
 */
enum mds_status mds_cat_prealloc_pool_scan(struct mds_catalogue *cat,
		uint32_t owner_mds_id,
		struct mds_prealloc_pool_row **rows_out, uint32_t *n_out);

/**
 * Reclaim a pre-created slot that was never handed out.
 *
 * In one atomic catalogue transaction, inserts the GC record that will
 * unlink the slot's DS file and deletes the slot's pool row.  The row
 * must still exist: if it does not (the slot was consumed by a CREATE or
 * already reclaimed), nothing is written.  Safe to repeat.
 *
 * @param cat         Catalogue handle.
 * @param fileid      Slot fileid (pool row primary key).
 * @param ds_id       DS holding the slot's DS file.
 * @param nfs_fh      DS file handle recorded in the GC row (may be NULL
 *                    when @a fh_len is 0).
 * @param fh_len      Length of @a nfs_fh (0..MDS_NFS_FH_MAX).
 * @param sweep_hint  GC sweep hint (MDS_GC_SWEEP_GEOM(1, 1) for a slot).
 * @return MDS_OK when both changes committed; MDS_ERR_NOTFOUND when the
 *         row did not exist (nothing written); MDS_ERR_NOSUPPORT when the
 *         backend has no pool table; another error otherwise.
 */
enum mds_status mds_cat_prealloc_pool_reclaim(struct mds_catalogue *cat,
		uint64_t fileid, uint32_t ds_id, const uint8_t *nfs_fh,
		uint32_t fh_len, uint32_t sweep_hint);

/**
 * Report which fileids are live inodes, in as few backend round trips as
 * the backend allows.
 *
 * @param cat         Catalogue handle.
 * @param fileids     Fileids to check (may be NULL when @a count is 0).
 * @param count       Number of fileids.
 * @param exists_out  Receives 1 (inode exists) or 0 per fileid.
 * @return MDS_OK; MDS_ERR_NOSUPPORT when the backend cannot answer;
 *         another error otherwise (@a exists_out is then undefined).
 */
enum mds_status mds_cat_ns_fileids_exist(struct mds_catalogue *cat,
		const uint64_t *fileids, uint32_t count, uint8_t *exists_out);


/* -----------------------------------------------------------------------
 * Catalogue data -- Shard routing
 *
 * Maps fileid -> shard_id for cross-shard FH resolution (PUTFH).
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_shard_fileid_get(struct mds_catalogue *cat,
					 uint64_t fileid,
					 uint32_t *shard_id);

enum mds_status mds_cat_shard_fileid_put(struct mds_catalogue *cat,
					 struct mds_cat_txn *txn,
					 uint64_t fileid,
					 uint32_t shard_id);

enum mds_status mds_cat_shard_fileid_del(struct mds_catalogue *cat,
					 struct mds_cat_txn *txn,
					 uint64_t fileid);

/* -----------------------------------------------------------------------
 * Catalogue data -- Cross-shard extended dirents
 *
 * ext_dirents point from a local parent directory to a child inode
 * on a remote shard.  Used by LOOKUP to cross shard boundaries.
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_ext_dirent_get(struct mds_catalogue *cat,
				       uint64_t parent,
				       const char *name,
				       uint32_t *owner_mds_id,
				       uint64_t *target_fileid,
				       uint8_t *target_type,
				       uint64_t *anchor_id);

enum mds_status mds_cat_ext_dirent_put(struct mds_catalogue *cat,
				       struct mds_cat_txn *txn,
				       uint64_t parent,
				       const char *name,
				       uint32_t owner_mds_id,
				       uint64_t target_fileid,
				       uint8_t target_type,
				       uint64_t anchor_id);

enum mds_status mds_cat_ext_dirent_del(struct mds_catalogue *cat,
				       struct mds_cat_txn *txn,
				       uint64_t parent,
				       const char *name);

/* -----------------------------------------------------------------------
 * Catalogue data -- Cross-shard link anchors
 *
 * Anchors record that a remote MDS holds a hard link whose target
 * inode lives on this shard.  Used for nlink tracking on rename/unlink.
 * ----------------------------------------------------------------------- */

enum mds_status mds_cat_link_anchor_put(struct mds_catalogue *cat,
					struct mds_cat_txn *txn,
					uint64_t anchor_id,
					uint32_t remote_mds_id,
					uint64_t parent_fileid,
					const char *name);

enum mds_status mds_cat_link_anchor_del(struct mds_catalogue *cat,
					struct mds_cat_txn *txn,
					uint64_t anchor_id);

/* -----------------------------------------------------------------------
 * Catalogue introspection
 * ----------------------------------------------------------------------- */

struct commit_queue;
struct catalog_stats;

/**
 * Return a pointer to the catalogue's stats counters.
 * Never returns NULL for a valid catalogue handle.
 */
struct catalog_stats *mds_catalogue_stats(struct mds_catalogue *cat);

/** Return the backend type of the catalogue. */
enum mds_catalogue_backend mds_catalogue_backend_type(
	const struct mds_catalogue *cat);

/**
 * Run a backend-specific health probe.
 *
 * RonDB: canary row write/read in pre-created table.
 *
 * @param cat  Catalogue handle.
 * @return MDS_OK on success.
 */
enum mds_status mds_catalogue_probe(struct mds_catalogue *cat);

struct mig_inode_chunk;

/** Callback type for subtree iteration. */
typedef int (*mds_cat_subtree_iter_cb)(const struct mig_inode_chunk *chunk,
                                       void *arg);

/**
 * DFS-traverse a subtree rooted at @a root_fileid.
 *
 * For each inode: reads inode, dirents, stripe map, xattrs, and
 * inline data via the catalogue API, then invokes @a cb.
 *
 * @param cat          Catalogue handle.
 * @param root_fileid  Root of the subtree.
 * @param cb           Per-inode callback.
 * @param arg          Opaque argument for @a cb.
 * @return MDS_OK on success.
 */
enum mds_status mds_cat_subtree_iter(struct mds_catalogue *cat,
                                     uint64_t root_fileid,
                                     mds_cat_subtree_iter_cb cb,
                                     void *arg);

/* Backend-specific constructors (called by factory in catalogue_factory.c). */
#ifdef HAVE_RONDB
enum mds_status catalogue_rondb_open(const struct mds_config *cfg,
				     struct mds_catalogue **out);
#endif

/**
 * Wire a commit queue into the catalogue (non-owning).
 *
 * When set, write operations route through the CQ for batched
 * atomic commits + replication.  The catalogue does NOT own the
 * CQ -- the caller is responsible for destroying the CQ before
 * closing the catalogue.
 *
 * @param cat  Catalogue handle.
 * @param cq   Commit queue (NULL to disable CQ routing).
 */
void mds_catalogue_set_cq(struct mds_catalogue *cat,
			  struct commit_queue *cq);

/**
 * Return the commit queue wired into the catalogue (may be NULL).
 *
 * Transition helper for callers not yet migrated to catalogue
 * write operations.
 */
struct commit_queue *mds_catalogue_get_cq(const struct mds_catalogue *cat);

#endif /* MDS_CATALOGUE_H */
