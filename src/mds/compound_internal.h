/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * compound_internal.h -- Private dispatch header for compound op modules.
 *
 * NOT a public API header.  Only included by compound_*.c and
 * compound.c for cross-file function calls.
 */

#ifndef COMPOUND_INTERNAL_H
#define COMPOUND_INTERNAL_H

#include "compound.h"
#include "parent_touch.h"
#include "mds_catalogue.h"
#include "mds_coordination.h"
#include "mds_shard.h"

/* Forward declarations for subsystem types used in compound_data. */
struct mds_proxy_ctx;
struct subtree_map;
struct health_monitor;
struct cluster_membership;
struct copy_offload_table;
struct mds_quota_ctx;
struct commit_queue;
struct ds_health_monitor;
struct io_tracker;
struct rename_2pc_transport;

/* -----------------------------------------------------------------------
 * Cross-cutting helpers (defined in compound.c)
 * ----------------------------------------------------------------------- */

/**
 * Apply a shard to the request context: sets cd->db, cd->cq, and
 * cd->current_shard.  If @a shard is NULL, the context is unchanged.
 * Used by FH/path transition handlers (PUTROOTFH, PUTFH, LOOKUP, etc.).
 */
static inline void apply_shard(struct compound_data *cd,
			       const struct mds_shard *shard)
{
	if (shard == NULL) {
		return;
	}
	cd->current_shard = shard;
	cd->cq = shard->cq;
	if (shard->cat != NULL) {
		cd->cat = shard->cat;
	}
}

/**
 * Resolve the shard for the given path from the shard map and apply it.
 * Falls back to the default shard if path is empty or lookup fails.
 * No-op if shard_map is NULL (test/legacy mode).
 */
static inline void resolve_and_apply_shard(struct compound_data *cd,
					   const char *path)
{
	const struct mds_shard *shard;

	if (cd->shard_map == NULL) {
		return;
	}
	if (path != NULL && path[0] != '\0') {
		shard = mds_shard_map_lookup(cd->shard_map, path);
	} else {
		shard = mds_shard_map_get_default(cd->shard_map);
	}
	apply_shard(cd, shard);
}

void quota_submit_adjust(struct compound_data *cd,
			 uint64_t uid, uint64_t gid,
			 int64_t delta_bytes, int32_t delta_inodes);

/**
 * Generate a unique layout stateid.
 *
 * Single counter shared across all callers (compound_layout.c,
 * compound_data_io.c).  Thread-safe via _Atomic counter.
 */
void make_layout_stateid(uint32_t mds_id, struct nfs4_stateid *out);

/**
 * True once the in-memory layout-seqid tracker holds
 * LAYOUT_SEQID_MAX_ENTRIES live entries.  The LAYOUTGET and fused
 * OPEN(CREATE) grant paths consult this to refuse a NEW layout grant
 * with NFS4ERR_RESOURCE instead of evicting live state.  Defined in
 * compound_layout.c.
 */
bool layout_seqid_at_capacity(void);

/**
 * LAYOUTGET grant-window policy (defined in compound_layout.c).
 *
 * Computes the request-anchored, cap-widened grant window: the window
 * always starts at the client's requested offset (so a renewal at ANY
 * offset -- including at or beyond layout_grant_max_length_bytes --
 * receives a covering segment; there is no offset wall) and is widened
 * up to the configured maximum window to absorb writeback LAYOUTGET
 * storms.  Exposed for unit tests, which lock this policy down.
 *
 * @return NFS4_OK, NFS4ERR_INVAL on overflowing/absurd requests, or
 *         NFS4ERR_IO on NULL arguments.
 */
enum nfs4_status layout_select_grant_range(
	const struct nfs4_arg_layoutget *a,
	const struct mds_inode *inode,
	uint64_t configured_stripe_unit,
	uint64_t *grant_offset,
	uint64_t *grant_length);

/**
 * LAYOUTGET stripe-unit ceiling (defined in compound_layout.c).
 *
 * A layout of more than one stripe whose unit is above the ceiling set
 * by compound_layout_set_stripe_unit_max(), or a files layout whose
 * unit does not fit nfl_util, is not handed out: the client gets
 * NFS4ERR_LAYOUTUNAVAILABLE and uses MDS I/O, which addresses the
 * stripes server-side.  @a dyn_file is true for a dynamically striped
 * file, whose later regions are multi-stripe: its unit is checked
 * whatever the width of the requested region, so the whole file takes
 * one I/O path.  A single-stripe layout is never refused for its unit.
 * Refusals are logged at most once per second.  Exposed for unit tests.
 *
 * @return NFS4_OK or NFS4ERR_LAYOUTUNAVAILABLE.
 */
enum nfs4_status layout_stripe_unit_status(uint64_t fileid,
					   uint32_t layout_type,
					   uint32_t stripe_count,
					   uint64_t stripe_unit,
					   bool dyn_file);

/**
 * Read an inode using the request-local snapshot if available.
 *
 * Checks current_inode/saved_inode snapshots first.  On miss,
 * falls back to mds_ns_getattr() and seeds the current_inode
 * snapshot if the fileid matches current_fh.
 */
enum mds_status compound_inode_get(struct compound_data *cd,
				   uint64_t fileid,
				   struct mds_inode *out);

/**
 * Invalidate the snapshot for @a fileid.
 *
 * Must be called immediately after any mutation to the inode,
 * BEFORE any post-mutation re-read in the same handler.
 */
void compound_inode_invalidate(struct compound_data *cd, uint64_t fileid);

/**
 * Compound-local LOOKUP: parent check via snapshot, then local
 * dirent/inode reads from the active namespace backend.
 *
 * Does NOT perform explicit ext_dirent reroute, junction handling,
 * or child snapshot seeding.  Those remain in op_lookup().
 *
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_NOTDIR, or MDS_ERR_IO.
 */
enum mds_status compound_lookup_local_child(
	struct compound_data *cd,
	uint64_t parent_fileid,
	const char *name,
	struct mds_inode *child);

/**
 * Compatibility hook for mutation handlers that historically reset
 * the request-scoped read snapshot.
 *
 * Phase 5A retired that snapshot, so this is now a no-op.  Callers
 * should continue to invalidate request-local inode snapshots after
 * mutations via compound_inode_invalidate().
 */
void compound_ro_txn_reset(struct compound_data *cd);

/** Invalidate a dirent cache entry after a namespace mutation. */
void compound_dirent_invalidate(struct compound_data *cd,
				uint64_t parent_fileid, const char *name);

enum nfs4_status op_delegreturn(struct compound_data *cd,
			       const struct nfs4_op *op,
			       struct nfs4_result *res);

enum nfs4_status op_get_dir_delegation(struct compound_data *cd,
				       const struct nfs4_op *op,
				       struct nfs4_result *res);

/**
 * Recall every directory delegation on @p dir_fileid held by a
 * client other than the requesting client.  Called from namespace
 * mutation handlers before the mutation is committed so the
 * delegation holder learns the dirent set or attrs have changed.
 *
 * Null-safe: if dir delegations are disabled (cd->ddt == NULL) this
 * is a zero-cost no-op, preserving the Phase 8a path bit-for-bit.
 */
void compound_recall_dir_delegations(struct compound_data *cd,
				     uint64_t dir_fileid);

/**
 * RFC 8881 S12.7 / S16.4.5 / S18.26.4 -- component4 name validation.
 *
 * Returns NFS4_OK iff @a name is a valid component4:
 *   - non-empty                          (else NFS4ERR_INVAL)
 *   - not "." or ".."                    (else NFS4ERR_BADNAME)
 *   - well-formed UTF-8 with no NUL or '/' (else NFS4ERR_INVAL)
 *
 * Caller passes a NUL-terminated string read out of the per-op arg
 * struct (struct nfs4_arg_lookup.name etc.); the decoder NUL-
 * terminates these buffers, so strlen() is safe.  Length is implicitly
 * bounded by the decoder's MDS_MAX_NAME cap.
 */
enum nfs4_status compound_validate_name(const char *name);

/* -----------------------------------------------------------------------
 * POSIX DAC helpers (compound_access.c)
 *
 * Permission-bit masks for compound_access_mode_check(), matching the
 * classic POSIX r/w/x triplet layout within each mode-bit group.
 * ----------------------------------------------------------------------- */

#define COMPOUND_MAY_EXEC  0x1u
#define COMPOUND_MAY_WRITE 0x2u
#define COMPOUND_MAY_READ  0x4u

/** True when POSIX DAC enforcement applies to this request
 *  (cfg_posix_dac set AND the RPC credential is AUTH_SYS). */
bool compound_dac_active(const struct compound_data *cd);

/** True when the caller's primary or supplementary GID matches @p gid. */
bool compound_cred_in_group(const struct compound_data *cd, uint32_t gid);

/** POSIX mode-bit check; @p may is a COMPOUND_MAY_* mask.
 *  Returns NFS4_OK or NFS4ERR_ACCESS.  Root and inactive DAC pass. */
enum nfs4_status compound_access_mode_check(const struct compound_data *cd,
					    const struct mds_inode *inode,
					    uint32_t may);

/** OPEN-time file-mode check: always enforced for AUTH_SYS callers
 *  regardless of posix_dac (the historical pre-DAC behaviour).
 *  Returns NFS4_OK or NFS4ERR_ACCESS. */
enum nfs4_status compound_open_mode_check(const struct compound_data *cd,
					  const struct mds_inode *inode,
					  uint32_t may);

/** Write+search on a directory (namespace mutations).  ACCESS on deny. */
enum nfs4_status compound_dir_mutate_check(const struct compound_data *cd,
					   const struct mds_inode *dir);

/** Search (execute) on a directory (LOOKUP).  ACCESS on deny. */
enum nfs4_status compound_dir_search_check(const struct compound_data *cd,
					   const struct mds_inode *dir);

/** S_ISVTX restricted-deletion rule.  Returns NFS4_OK or NFS4ERR_PERM. */
enum nfs4_status compound_sticky_delete_check(const struct compound_data *cd,
					      const struct mds_inode *dir,
					      const struct mds_inode *victim);

/** True when a content write by this caller must clear SUID/SGID;
 *  @p mode_out then carries the cleared mode to persist with
 *  MDS_ATTR_MODE. */
bool compound_write_clears_setid(const struct compound_data *cd,
				 const struct mds_inode *inode,
				 uint32_t *mode_out);

/** SETATTR DAC matrix; may rewrite attrs_inout->mode and OR
 *  MDS_ATTR_MODE into *mask_inout (SGID drop, chown/truncate
 *  SUID/SGID clearing).  Returns NFS4_OK, NFS4ERR_PERM, or
 *  NFS4ERR_ACCESS. */
enum nfs4_status compound_setattr_dac_check(const struct compound_data *cd,
					    const struct mds_inode *pre,
					    const struct nfs4_arg_setattr *arg,
					    struct mds_inode *attrs_inout,
					    uint32_t *mask_inout);

/**
 * Notify-or-recall dispatcher for namespace mutations.
 *
 * For each dir delegation on @p dir_fileid held by a different
 * client, either emit CB_NOTIFY (if the event is covered by the
 * client's granted notification mask) or CB_RECALL (otherwise).
 *
 * @param event     One of NOTIFY4_REMOVE_ENTRY / _ADD_ENTRY / _RENAME_ENTRY.
 * @param old_name  See dir_deleg_notify_dir().
 * @param new_name  See dir_deleg_notify_dir().
 */
void compound_notify_or_recall_dir(struct compound_data *cd,
				   uint64_t dir_fileid,
				   uint32_t event,
				   const char *old_name,
				   const char *new_name);

void compound_maybe_enqueue_ds_prepare(struct compound_data *cd,
				       const struct mds_inode *inode);
int compound_ds_prepare_check(const struct compound_data *cd,
			      uint64_t fileid);
enum mds_status compound_create_tracked_object(
	struct compound_data *cd,
	uint64_t parent_fileid,
	const char *name,
	enum mds_file_type type,
	uint32_t mode,
	uint64_t uid,
	uint64_t gid,
	struct ds_prealloc_ctx *prealloc,
	struct mds_inode *out);
enum mds_status compound_remove_tracked_object(
	struct compound_data *cd,
	uint64_t parent_fileid,
	const char *name);

enum nfs4_status quota_check_inode(struct compound_data *cd,
				   uint64_t uid, uint64_t gid);

enum nfs4_status quota_check_bytes(struct compound_data *cd,
				   uint64_t uid, uint64_t gid,
				   uint64_t additional_bytes);

enum nfs4_status require_current_fh(const struct compound_data *cd);

bool is_xattr_fh(uint64_t fh);

enum nfs4_status require_saved_fh(const struct compound_data *cd);

enum nfs4_status check_fh_frozen(const struct compound_data *cd,
				 uint64_t fh, const char *path);

enum nfs4_status check_subtree_frozen(const struct compound_data *cd);

enum nfs4_status check_repl_health(const struct compound_data *cd);

enum nfs4_status mds_status_to_nfs4(enum mds_status s);

uint64_t xattr_base_fileid(uint64_t fh);

/* -----------------------------------------------------------------------
 * Current-stateid helpers (RFC 8881 S16.2.4)
 *
 * The wire form of the special CURRENT_STATEID4 marker is
 * seqid==1 and other==all-zeros (RFC 8881 S16.2.3.1.2).  Operations
 * that consume a stateid and observe this marker MUST replace it with
 * the per-compound current_stateid stashed by an earlier producer
 * (OPEN, LOCK, LOCKU, OPEN_DOWNGRADE, CLOSE, LAYOUTGET, LAYOUTRETURN).
 *
 * compound_resolve_stateid() encapsulates that lookup; it returns
 * NFS4ERR_BAD_STATEID when the magic value is observed but no
 * producer has set the current_stateid yet (pynfs CSID6
 * testCloseNoStateid) or the FH has changed since the producer ran
 * (pynfs CSID5 testOpenLookupClose).
 *
 * The set/invalidate/save/restore helpers are wired centrally from
 * compound_process() and from op_savefh/op_restorefh; individual
 * handlers should not call them directly.
 * ----------------------------------------------------------------------- */

/** True iff @sid is the wire-form CURRENT_STATEID4 marker. */
bool compound_is_current_stateid(const struct nfs4_stateid *sid);

/**
 * Resolve a possibly-magic stateid.
 *
 * On magic input with current_stateid set: writes the resolved stateid
 * into @out and returns NFS4_OK.  On magic input without a current
 * stateid set: returns NFS4ERR_BAD_STATEID.  Otherwise copies @in to
 * @out verbatim and returns NFS4_OK.
 */
enum nfs4_status compound_resolve_stateid(
	const struct compound_data *cd,
	const struct nfs4_stateid *in,
	struct nfs4_stateid *out);

/** Mark @sid as the producer of the current_stateid for this compound. */
void compound_set_current_stateid(struct compound_data *cd,
				  const struct nfs4_stateid *sid);

/** Clear current_stateid (FH-changing ops invalidate). */
void compound_invalidate_current_stateid(struct compound_data *cd);

/** SAVEFH companion: snapshot current_stateid into saved_stateid. */
void compound_save_current_stateid(struct compound_data *cd);

/** RESTOREFH companion: restore current_stateid from saved_stateid. */
void compound_restore_current_stateid(struct compound_data *cd);

/* -----------------------------------------------------------------------
 * Session ops (compound_session.c)
 * ----------------------------------------------------------------------- */

enum nfs4_status op_sequence(struct compound_data *cd,
			     const struct nfs4_op *op,
			     struct nfs4_result *res);
enum nfs4_status op_exchange_id(struct compound_data *cd,
				const struct nfs4_op *op,
				struct nfs4_result *res);
enum nfs4_status op_create_session(struct compound_data *cd,
				   const struct nfs4_op *op,
				   struct nfs4_result *res);
enum nfs4_status op_destroy_session(struct compound_data *cd,
				    const struct nfs4_op *op,
				    struct nfs4_result *res);
/*
 * RFC 8881 S18.33 BACKCHANNEL_CTL.
 *
 * Updates the callback program number and/or callback security
 * parameters on the SEQUENCE-bound session.  Pynfs DELEG7
 * (testCBSecParmsChange) drives this path.  The session_id is
 * obtained from the leading SEQUENCE operation in the same
 * compound -- BACKCHANNEL_CTL's own arg struct does not carry one
 * (the RFC defines it implicitly via the "current session").
 */
enum nfs4_status op_backchannel_ctl(struct compound_data *cd,
				    const struct nfs4_op *op,
				    struct nfs4_result *res);
enum nfs4_status op_reclaim_complete(const struct compound_data *cd,
				     const struct nfs4_op *op,
				     struct nfs4_result *res);

/* -----------------------------------------------------------------------
 * Namespace ops (compound_namespace.c)
 * ----------------------------------------------------------------------- */

enum nfs4_status op_access(struct compound_data *cd,
			   const struct nfs4_op *op,
			   struct nfs4_result *res);
enum nfs4_status op_putrootfh(struct compound_data *cd,
			      const struct nfs4_op *op,
			      struct nfs4_result *res);
enum nfs4_status op_putfh(struct compound_data *cd,
			  const struct nfs4_op *op,
			  struct nfs4_result *res);
enum nfs4_status op_getfh(const struct compound_data *cd,
			  const struct nfs4_op *op,
			  struct nfs4_result *res);
enum nfs4_status op_savefh(struct compound_data *cd,
			   const struct nfs4_op *op,
			   struct nfs4_result *res);
enum nfs4_status op_restorefh(struct compound_data *cd,
			      const struct nfs4_op *op,
			      struct nfs4_result *res);
enum nfs4_status op_lookup(struct compound_data *cd,
			   const struct nfs4_op *op,
			   struct nfs4_result *res);
enum nfs4_status op_getattr(struct compound_data *cd,
			    const struct nfs4_op *op,
			    struct nfs4_result *res);
enum nfs4_status op_setattr(struct compound_data *cd,
			    const struct nfs4_op *op,
			    struct nfs4_result *res);
enum nfs4_status op_create(struct compound_data *cd,
			   const struct nfs4_op *op,
			   struct nfs4_result *res);
enum nfs4_status op_remove(struct compound_data *cd,
			   const struct nfs4_op *op,
			   struct nfs4_result *res);
enum nfs4_status op_rename(struct compound_data *cd,
			   const struct nfs4_op *op,
			   struct nfs4_result *res);
enum nfs4_status op_link(struct compound_data *cd,
			 const struct nfs4_op *op,
			 struct nfs4_result *res);
enum nfs4_status op_readdir(struct compound_data *cd,
			    const struct nfs4_op *op,
			    struct nfs4_result *res);

/* -----------------------------------------------------------------------
 * Data I/O ops (compound_data_io.c)
 * ----------------------------------------------------------------------- */

enum nfs4_status op_open(struct compound_data *cd,
			 const struct nfs4_op *op,
			 struct nfs4_result *res);
enum nfs4_status op_close(struct compound_data *cd,
			  const struct nfs4_op *op,
			  struct nfs4_result *res);
enum nfs4_status op_open_downgrade(struct compound_data *cd,
				   const struct nfs4_op *op,
				   struct nfs4_result *res);
enum nfs4_status op_openattr(struct compound_data *cd,
			     const struct nfs4_op *op,
			     struct nfs4_result *res);
enum nfs4_status op_read(struct compound_data *cd,
			 const struct nfs4_op *op,
			 struct nfs4_result *res);
enum nfs4_status op_commit(const struct compound_data *cd,
				  const struct nfs4_op *op,
				  struct nfs4_result *res);
enum nfs4_status op_lookupp(struct compound_data *cd,
				   const struct nfs4_op *op,
				   struct nfs4_result *res);
enum nfs4_status op_readlink(struct compound_data *cd,
				    const struct nfs4_op *op,
				    struct nfs4_result *res);
enum nfs4_status op_write(struct compound_data *cd,
			  const struct nfs4_op *op,
			  struct nfs4_result *res);
enum nfs4_status op_io_advise(const struct compound_data *cd,
			      const struct nfs4_op *op,
			      struct nfs4_result *res);

/** Validate a stateid for I/O (shared with io_advise). */
enum nfs4_status validate_io_stateid(const struct compound_data *cd,
				     const struct nfs4_stateid *stateid,
				     uint32_t required_access);

/** Promote an inline file to DS storage. */
enum nfs4_status promote_inline_to_ds(struct compound_data *cd,
				      struct mds_inode *inode);

/* -----------------------------------------------------------------------
 * pNFS layout ops (compound_layout.c)
 * ----------------------------------------------------------------------- */

enum nfs4_status op_layoutget(struct compound_data *cd,
			      const struct nfs4_op *op,
			      struct nfs4_result *res);
enum nfs4_status op_getdeviceinfo(const struct compound_data *cd,
				  const struct nfs4_op *op,
				  struct nfs4_result *res);
enum nfs4_status op_layoutreturn(struct compound_data *cd,
				 const struct nfs4_op *op,
				 struct nfs4_result *res);
enum nfs4_status op_layoutcommit(struct compound_data *cd,
				 const struct nfs4_op *op,
				 struct nfs4_result *res);
enum nfs4_status op_layouterror(struct compound_data *cd,
				const struct nfs4_op *op,
				struct nfs4_result *res);
enum nfs4_status op_layoutstats(const struct compound_data *cd,
				const struct nfs4_op *op,
				struct nfs4_result *res);

/* -----------------------------------------------------------------------
 * NFSv4.2 ops (compound_nfsv42.c)
 * ----------------------------------------------------------------------- */

enum nfs4_status op_allocate(struct compound_data *cd,
			     const struct nfs4_op *op,
			     struct nfs4_result *res);
enum nfs4_status op_deallocate(struct compound_data *cd,
			       const struct nfs4_op *op,
			       struct nfs4_result *res);
enum nfs4_status op_seek(struct compound_data *cd,
			 const struct nfs4_op *op,
			 struct nfs4_result *res);
enum nfs4_status op_read_plus(struct compound_data *cd,
			      const struct nfs4_op *op,
			      struct nfs4_result *res);
enum nfs4_status op_copy(struct compound_data *cd,
			 const struct nfs4_op *op,
			 struct nfs4_result *res);
enum nfs4_status op_copy_notify(const struct compound_data *cd,
				const struct nfs4_op *op,
				struct nfs4_result *res);
enum nfs4_status op_offload_cancel(struct compound_data *cd,
				   const struct nfs4_op *op,
				   struct nfs4_result *res);
enum nfs4_status op_offload_status(struct compound_data *cd,
				   const struct nfs4_op *op,
				   struct nfs4_result *res);
enum nfs4_status op_write_same(struct compound_data *cd,
			       const struct nfs4_op *op,
			       struct nfs4_result *res);
enum nfs4_status op_clone(struct compound_data *cd,
			  const struct nfs4_op *op,
			  struct nfs4_result *res);

/* RFC 8276 extended attribute operations */
enum nfs4_status op_getxattr(struct compound_data *cd,
			     const struct nfs4_op *op,
			     struct nfs4_result *res);
enum nfs4_status op_setxattr(struct compound_data *cd,
			     const struct nfs4_op *op,
			     struct nfs4_result *res);
enum nfs4_status op_listxattrs(struct compound_data *cd,
			       const struct nfs4_op *op,
			       struct nfs4_result *res);
enum nfs4_status op_removexattr(struct compound_data *cd,
				const struct nfs4_op *op,
				struct nfs4_result *res);

/* -----------------------------------------------------------------------
 * Catalogue dispatch helpers
 *
 * Shard-local helpers route through the catalogue.
 * Root-global helpers route through the root catalogue even if
 * cd has already been switched to a child shard.
 *
 * This split is critical for multi-shard correctness:
 * - namespace and inline/xattr/stripe-map state follow cd->db
 * - DS registry follows the root-global catalogue db
 * - layout/recovery coordination state follows cd->root_db
 * ----------------------------------------------------------------------- */

/**
 * True when the catalogue handle covers the current request db.
 *
 * Returns false when:
 *   - cd->cat is NULL (test / legacy path)
 *   - cd->db has been swapped to a child shard by apply_shard()
 *
 */
/**
 * True when the catalogue handle is available.
 * Always true in RonDB-only mode when cat is set.
 */
static inline bool cat_on_root_db(const struct compound_data *cd)
{
	return (cd != NULL && cd->cat != NULL);
}

/**
 * True when the catalogue handle covers the root-global state.
 * Always true in RonDB-only mode.
 */
static inline bool cat_on_root_global_db(const struct compound_data *cd)
{
	return (cd != NULL && cd->cat != NULL);
}

/**
 * Root-global catalogue handle.
 * Returns the catalogue directly.
 */
static inline struct mds_catalogue *
cat_root_global_cat(const struct compound_data *cd)
{
	if (cd == NULL) {
		return NULL;
	}
	return cd->cat;
}

/* -- Namespace --------------------------------------------------------- */


/* -- parent_touch integration (ported) ---------------------------------- */

/**
 * Overlay the parent_touch aggregator's authoritative logical view
 * (change counter + monotonic timestamps) onto a directory inode that
 * was just read.  Absolute and idempotent.  No-op for files, when the
 * feature is off, or when the directory has no live bucket.
 */
static inline void
compound_parent_touch_overlay(struct compound_data *cd, uint64_t fid,
			      struct mds_inode *ino)
{
	if (cd->pt != NULL && ino != NULL &&
	    ino->type == MDS_FTYPE_DIR) {
		(void)parent_touch_overlay(cd->pt, fid, ino);
	}
}

/**
 * parent_touch deferral gate: true when this MDS may defer the
 * parent-directory attr bump for a mutation under cd->current_fh.
 * Requires the aggregator, the direct catalogue path (no commit
 * queue), and a single-writer proof: single-MDS deployment, or
 * subtree ownership of the parent by this node.
 */
static inline bool
compound_parent_defer_ok(const struct compound_data *cd)
{
	if (cd->pt == NULL || cd->cq != NULL) {
		return false;
	}
	if (cd->cfg != NULL && cd->cfg->cluster_size <= 1) {
		return true;
	}
	return cd->current_fh.owner_mds_id != 0 &&
	       cd->current_fh.owner_mds_id == cd->mds_id;
}

/**
 * A SYNCHRONOUS in-transaction parent update committed: fold the
 * persisted +1 into the aggregator's logical view so the
 * logical = persisted + pending invariant holds.
 */
static inline void
compound_parent_sync_bumped(struct compound_data *cd,
			    uint64_t parent_fileid)
{
	if (cd->pt != NULL) {
		struct timespec pt_now;

		clock_gettime(CLOCK_REALTIME, &pt_now);
		parent_touch_note_sync_bump(cd->pt, parent_fileid, pt_now);
	}
}

static inline enum mds_status
cat_getattr(struct compound_data *cd, uint64_t fid,
	    struct mds_inode *out)
{
	enum mds_status pt_st;

	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	pt_st = mds_cat_ns_getattr(cd->cat, fid, out);
	if (pt_st == MDS_OK) {
		/* parent_touch: post-mutation parent reads must observe
		 * the authoritative logical view. */
		compound_parent_touch_overlay(cd, fid, out);
	}
	return pt_st;
}

static inline enum mds_status
cat_lookup(struct compound_data *cd, uint64_t parent,
	   const char *name, struct mds_inode *child)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_lookup(cd->cat, parent, name, child);
}

static inline enum mds_status
cat_create(struct compound_data *cd, uint64_t parent,
	   const char *name, enum mds_file_type type,
	   uint32_t mode, uint64_t uid, uint64_t gid,
	   struct ds_prealloc_ctx *pa, struct mds_inode *out)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_create(cd->cat, NULL, parent, name,
				type, mode, uid, gid, pa, out);
}

/**
 * cat_create with initial inode flag bits (dynamic striping geometry
 * word); identical to cat_create when @p inode_flags is 0.
 */
static inline enum mds_status
cat_create_flags(struct compound_data *cd, uint64_t parent,
		 const char *name, enum mds_file_type type,
		 uint32_t mode, uint64_t uid, uint64_t gid,
		 uint32_t inode_flags, struct ds_prealloc_ctx *pa,
		 struct mds_inode *out)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	if (inode_flags == 0U) {
		return mds_cat_ns_create(cd->cat, NULL, parent, name,
					type, mode, uid, gid, pa, out);
	}
	return mds_cat_ns_create_flags(cd->cat, NULL, parent, name,
				      type, mode, uid, gid, inode_flags,
				      pa, out);
}

static inline enum mds_status
cat_remove(struct compound_data *cd, uint64_t parent,
	   const char *name)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_remove(cd->cat, NULL, parent, name);
}

static inline enum mds_status
cat_remove_known(struct compound_data *cd, uint64_t parent,
		 const char *name, const struct mds_inode *child,
		 uint32_t stripe_count)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_remove_known(cd->cat, NULL, parent, name, child,
				       stripe_count);
}

/**
 * Fused final-unlink dispatch: remove-known + the caller's GC rows in
 * one catalogue transaction.  NOSUPPORT on backends without the fused
 * op (caller runs the legacy split path); STALE when the dirent no
 * longer resolves to @child (caller falls back and re-resolves).
 */
static inline enum mds_status
cat_remove_known_gc(struct compound_data *cd, uint64_t parent,
		    const char *name, const struct mds_inode *child,
		    uint32_t stripe_count,
		    const struct mds_ds_map_entry *gc_entries,
		    uint32_t gc_entry_count, uint32_t gc_sweep_hint,
		    bool *gc_folded)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_remove_known_gc(cd->cat, NULL, parent, name,
					  child, stripe_count,
					  gc_entries, gc_entry_count,
					  gc_sweep_hint, gc_folded);
}

static inline enum mds_status
cat_rename(struct compound_data *cd,
	   uint64_t sp, const char *sn,
	   uint64_t dp, const char *dn)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_rename(cd->cat, NULL, sp, sn, dp, dn);
}

/**
 * Flags-aware rename dispatch (MDS_CAT_RNF_*).  NOSUPPORT when the
 * backend lacks the flags-aware op and ns_flags != 0; the caller
 * chooses its degradation (op_rename falls back to the plain rename).
 */
static inline enum mds_status
cat_rename_flags(struct compound_data *cd,
		 uint64_t sp, const char *sn,
		 uint64_t dp, const char *dn, uint32_t ns_flags)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_rename_flags(cd->cat, NULL, sp, sn, dp, dn,
				       ns_flags);
}

/**
 * Finalize an MDS_IFLAG_UNLINK_ORPHAN inode after its last CLOSE:
 * GC the DS objects, drop orphaned stripe rows, delete the inode row
 * and account quota.  Implemented in compound_namespace.c (shares the
 * final-unlink GC helpers with op_remove / op_rename).
 */
void compound_orphan_finalize(struct compound_data *cd,
			      const struct mds_inode *ino);

static inline enum mds_status
cat_link(struct compound_data *cd, uint64_t parent,
	 const char *name, uint64_t target)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_link(cd->cat, NULL, parent, name,
			       target);
}

static inline enum mds_status
cat_setattr(struct compound_data *cd, uint64_t fid,
	    const struct mds_inode *attrs, uint32_t mask)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_setattr(cd->cat, NULL, fid, attrs,
				  mask);
}

static inline enum mds_status
cat_nlink_adjust(struct compound_data *cd, uint64_t fid,
		 int32_t delta)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_nlink_adjust(cd->cat, fid, delta);
}

/**
 * Readdir dispatch: catalogue-only.
 */
static inline enum mds_status
cat_readdir(struct compound_data *cd, uint64_t parent,
	    const char *start_after, uint32_t max_entries,
	    mds_readdir_cb cat_cb, void *ctx)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_readdir(cd->cat, parent, start_after,
				  max_entries, NULL, cat_cb, ctx);
}

/**
 * Readdir_plus dispatch: catalogue-only.  Delivers dirent + child
 * inode attrs in a single backend call (one NDB txn on the RonDB
 * backend; transparent fallback to ns_readdir + per-entry ns_getattr
 * for backends that do not implement the fused op natively).
 */
static inline enum mds_status
cat_readdir_plus(struct compound_data *cd, uint64_t parent,
		 const char *start_after, uint32_t max_entries,
		 mds_readdir_plus_cb cat_cb, void *ctx)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_readdir_plus(cd->cat, parent, start_after,
				       max_entries, NULL, cat_cb, ctx);
}

/**
 * Readdir_plus dispatch resumed by a READDIR cookie (the last child
 * fileid seen, 0 for the first page).  Backends with an ordered
 * (parent, child_fileid) index resume in O(log N + page); others fall
 * back to the name-order resume.  See
 * mds_cat_ns_readdir_plus_from_cookie.
 */
static inline enum mds_status
cat_readdir_plus_from_cookie(struct compound_data *cd, uint64_t parent,
			     uint64_t cookie, uint32_t max_entries,
			     mds_readdir_plus_cb cat_cb, void *ctx)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ns_readdir_plus_from_cookie(cd->cat, parent, cookie,
						   max_entries, NULL,
						   cat_cb, ctx);
}

/* -- Inline data ------------------------------------------------------- */

static inline enum mds_status
cat_inline_get(struct compound_data *cd, uint64_t fid,
	       void *buf, uint32_t buflen, uint32_t *outlen)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_inline_get(cd->cat, fid, buf,
				  buflen, outlen);
}

/* -- Extended attributes ----------------------------------------------- */

static inline enum mds_status
cat_xattr_get(struct compound_data *cd, uint64_t fid,
	      const char *name, void **val, uint32_t *vallen)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_xattr_get(cd->cat, fid, name, val,
				  vallen);
}

static inline enum mds_status
cat_xattr_list(struct compound_data *cd, uint64_t fid,
	       mds_xattr_list_cb cb, void *ctx)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_xattr_list(cd->cat, fid, cb, ctx);
}

static inline enum mds_status
cat_xattr_exists(struct compound_data *cd, uint64_t fid,
		 const char *name)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_xattr_exists(cd->cat, fid, name);
}

static inline enum mds_status
cat_xattr_put(struct compound_data *cd, uint64_t fid,
	      const char *name, const void *val, uint32_t vallen)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_xattr_put(cd->cat, NULL, fid, name,
				 val, vallen);
}

static inline enum mds_status
cat_xattr_del(struct compound_data *cd, uint64_t fid,
	      const char *name)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_xattr_del(cd->cat, NULL, fid, name);
}

/* -- Stripe maps ------------------------------------------------------- */

static inline enum mds_status
cat_stripe_map_get(struct compound_data *cd, uint64_t fid,
		   uint32_t *sc, uint64_t *su, uint32_t *mc,
		   struct mds_ds_map_entry **entries)
{
	if (cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_stripe_map_get(cd->cat, fid, sc, su,
				      mc, entries);
}

/* -- DS registry ------------------------------------------------------- */

static inline enum mds_status
cat_ds_get(const struct compound_data *cd, uint32_t ds_id,
	   struct mds_ds_info *info)
{
	if (cd == NULL || cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ds_get(cd->cat, ds_id, info);
}

static inline enum mds_status
cat_ds_list(const struct compound_data *cd, struct mds_ds_info **list,
	    uint32_t *count)
{
	if (cd == NULL || cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ds_list(cd->cat, list, count);
}

static inline enum mds_status
cat_ds_provision_get(const struct compound_data *cd, uint32_t ds_id,
		     uint8_t *secret, uint32_t secret_len,
		     uint64_t *epoch)
{
	if (cd == NULL || cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_cat_ds_provision_get(cd->cat, ds_id, secret,
					secret_len, epoch);
}

/* -- Coordination state (read-only lookups) ---------------------------- */

static inline enum mds_status
coord_layout_get_by_stateid(const struct compound_data *cd,
			    const uint8_t other[12],
			    uint64_t *cid, uint64_t *fid,
			    uint32_t *iomode, uint64_t *off,
			    uint64_t *len, uint32_t *seqid)
{
	if (cd == NULL || cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_coord_layout_get_by_stateid(cd->cat, other,
					       cid, fid, iomode,
					       off, len, seqid);
}

static inline enum mds_status
coord_layout_scan_for_file(const struct compound_data *cd, uint64_t fid,
			   bool *has)
{
	if (cd == NULL || cd->cat == NULL) {
		return MDS_ERR_INVAL;
	}
	return mds_coord_layout_scan_for_file(cd->cat, fid, has);
}

#endif /* COMPOUND_INTERNAL_H */
