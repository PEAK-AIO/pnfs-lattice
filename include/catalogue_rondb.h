/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * catalogue_rondb.h -- RonDB backend configuration + C ABI shim interface.
 *
 * The RonDB native API is C++.  All C++ code is contained in
 * catalogue_rondb_shim.cpp which exports extern "C" functions.
 * This header is pure C and safe to include from any MDS module.
 */

#ifndef CATALOGUE_RONDB_H
#define CATALOGUE_RONDB_H

#include "pnfs_mds.h"

struct mds_catalogue;
struct mds_coord_journal_record;

/** RonDB backend configuration. */
struct mds_rondb_config {
    char     connect_string[512];  /**< NDB mgm endpoints ("mgm1:1186"). */
    char     schema_name[64];      /**< Database/schema name (default "pnfs_mds"). */
};

/**
 * Parse RonDB backend config from file.
 *
 * @param path  Path to RonDB config file.
 * @param out   Receives parsed config.
 * @return MDS_OK on success.
 */
enum mds_status mds_rondb_config_load(const char *path,
                                      struct mds_rondb_config *out);

/* -----------------------------------------------------------------------
 * C ABI shim -- implemented in catalogue_rondb_shim.cpp
 *
 * These functions hide the C++ NDB API behind a narrow C boundary.
 * The shim is compiled only when ENABLE_RONDB is active.
 * ----------------------------------------------------------------------- */

/** Connect to the RonDB management node(s). */
int rondb_shim_connect(const char *connect_string,
                       const char *schema,
                       void **handle);

/** Connect with explicit NDB connection pool size.
 *  Each connection gets its own TCP socket for parallel NDB ops.
 *  pool_size <= 0 defaults to 2. Max 8. */
int rondb_shim_connect_pool(const char *connect_string,
                            const char *schema,
                            int pool_size,
                            void **handle);

/** One-time: create the dedicated RonDB probe table. */
/* parent_touch: interpreted parent-inode update (change += delta, stamp). */
/* Async-REMOVE delete manifest (ported). */
typedef int (*rondb_remove_pending_scan_cb)(
    const struct mds_remove_pending_entry *entry, void *ctx);
int rondb_shim_remove_pending_seq_alloc(void *handle, uint64_t *seq_out);
int rondb_shim_remove_pending_enqueue(void *handle, uint64_t seq,
                                      uint64_t dir_fileid,
                                      const char *name,
                                      uint64_t child_fileid,
                                      uint64_t child_generation,
                                      uint64_t enqueued_ns);
int rondb_shim_remove_pending_enqueue_unlink(void *handle, uint64_t seq,
                                      uint64_t dir_fileid,
                                      const char *name,
                                      uint64_t child_fileid,
                                      uint64_t child_generation,
                                      uint64_t enqueued_ns);
int rondb_shim_remove_pending_peek_batch(
    void *handle, uint64_t now_ns,
    struct mds_remove_pending_entry *entries,
    uint32_t cap, uint32_t *n_out);
int rondb_shim_remove_pending_scan_all(void *handle,
                                       rondb_remove_pending_scan_cb cb,
                                       void *ctx);
int rondb_shim_remove_pending_claim(void *handle, uint64_t seq,
                                    uint32_t mds_id,
                                    uint64_t boot_epoch,
                                    uint64_t now_ns,
                                    uint64_t claim_expires_ns);
int rondb_shim_remove_pending_complete(void *handle, uint64_t seq);
int rondb_shim_remove_pending_bump_retry(void *handle, uint64_t seq);
int rondb_shim_remove_pending_count(void *handle, uint32_t *count);

int rondb_shim_ns_parent_touch(void *handle, uint64_t fileid,
                               uint64_t change_delta,
                               int64_t stamp_sec, uint32_t stamp_nsec);
int rondb_shim_bootstrap(void *handle, const char *schema);

/** Health probe: read/write canary row in pre-created table. No DDL. */
int rondb_shim_probe(void *handle);

/** Explicit cleanup: drop the dedicated RonDB probe table. */
int rondb_shim_cleanup(void *handle, const char *schema);

/** Disconnect and free resources. */
void rondb_shim_disconnect(void *handle);

/**
 * Aggregated NDB API client-side behaviour counters.
 *
 * The NDB client library maintains these per Ndb object at zero extra
 * cost to the hot path; this struct is the sum across every Ndb object
 * the shim has created (thread-local pool + async connection contexts).
 * All values are cumulative since object creation and monotonically
 * non-decreasing, so callers can compute round-trips-per-operation by
 * sampling before/after a workload phase and dividing the delta by the
 * operation count -- hardware-independent and reproducible.
 *
 * exec_waits is the number of times a client thread blocked waiting
 * for a data-node response to an execute() -- i.e. the NDB round-trip
 * count the metadata paths are tuned against.
 */
struct rondb_client_stats {
    uint64_t exec_waits;      /**< Execute round trips (PK/UK/scan requests). */
    uint64_t scan_waits;      /**< Waits for the next scan result batch. */
    uint64_t meta_waits;      /**< Waits for dictionary/meta operations. */
    uint64_t wait_nanos;      /**< Nanoseconds spent blocked on the kernel. */
    uint64_t bytes_sent;      /**< Bytes sent to data nodes. */
    uint64_t bytes_recvd;     /**< Bytes received from data nodes. */
    uint64_t txn_started;     /**< Transactions started. */
    uint64_t txn_committed;   /**< Transactions committed. */
    uint64_t txn_aborted;     /**< Transactions aborted. */
    uint64_t txn_closed;      /**< Transactions closed. */
    uint64_t pk_ops;          /**< Primary-key operations. */
    uint64_t uk_ops;          /**< Unique-key operations. */
    uint64_t table_scans;     /**< Full table scans. */
    uint64_t range_scans;     /**< Ordered-index range scans. */
    uint64_t read_rows;       /**< Rows returned to the API. */
    uint64_t client_objects;  /**< Ndb objects aggregated into the sums. */
};

/** Sum the NDB API client counters across every Ndb object owned by
 *  @p handle.  Counter reads are relaxed (no locking against concurrent
 *  mutators beyond the pool registry lock): values may lag in-flight
 *  operations by a few counts, which is acceptable for monitoring and
 *  before/after workload sampling.  Returns 0 on success, -1 on error. */
int rondb_shim_client_stats(void *handle, struct rondb_client_stats *out);

/**
 * Phase 4 feature flag plumbing.  Toggle whether ns_create and
 * ns_remove should route through the rondb_async_exec batch
 * pipeline (executeAsynchPrepare + sendPreparedTransactions driven
 * by the per-connection flush thread).
 *
 * The flag only arms the code path; the async variant of
 * rondb_shim_ns_create is a separate landing gated on empirical
 * concurrent-mutator throughput numbers (see
 * docs/phase4-ndb-async-writes.md).  Until that wire-up lands the
 * flag is a no-op: callers still take the sync execute() path.
 *
 * Safe to call multiple times; atomic, lock-free.
 */
void rondb_shim_set_async_writes(void *handle, int enabled);

/** Benchmark: tight-loop NDB inode+dirent inserts (no NFS overhead).
 *  Creates n_ops dummy rows, returns elapsed_us and error count.
 *  Caller must clean up the test rows afterward. */
int rondb_shim_bench_create(void *handle, uint32_t n_ops,
                            uint64_t parent_fileid, uint64_t base_fileid,
                            uint64_t *elapsed_us, uint32_t *errors);

/* -----------------------------------------------------------------------
 * Stage B shim -- metadata table lifecycle + row-level CRUD
 *
 * Each function is one NDB transaction unless documented otherwise.
 * read_mode: 0=COMMITTED, 1=SHARED, 2=EXCLUSIVE (NDB LockMode).
 * ----------------------------------------------------------------------- */

/** DDL: create all 9 metadata tables and seed only missing bootstrap rows
 *  (schema_version, fileid counter, root inode, partition_map(0)). */
int rondb_shim_bootstrap_metadata(void *handle, const char *schema);

/** 1 when mds_stripe_maps carries the stripe_unit_hi column, 0 when the
 *  column (or the table) is absent, -1 on error. */
int rondb_shim_stripe_unit_hi_present(void *handle);

/** Read the schema version row.  @return 0, or -1 on error. */
int rondb_shim_schema_version_get(void *handle, uint64_t *version_out);

/** Overwrite the schema version row with RONDB_SCHEMA_VERSION or
 *  RONDB_SCHEMA_VERSION_WIDE_UNIT (any other value is refused).  Used
 *  by the wide-stripe-unit guard (rondb_schema.h, v11) and its
 *  rollback.  @return 0, or -1 on error. */
int rondb_shim_schema_version_set(void *handle, uint64_t version);

/** DDL: drop all 9 metadata tables. */
int rondb_shim_cleanup_metadata(void *handle, const char *schema);

/** Atomic fileid batch allocation: read counter, increment by batch_size,
 *  write back, return old value as out_base.  Single NDB transaction. */
int rondb_shim_fileid_batch_alloc(void *handle, uint32_t batch_size,
                                  uint64_t *out_base, uint32_t *out_count);

/** Read inode row into caller-supplied byte buffer (rondb_inode format).
 *  read_mode selects NDB lock mode. */
int rondb_shim_inode_get(void *handle, uint64_t fileid,
                         uint8_t *buf, uint32_t buflen, uint32_t *outlen,
                         int read_mode);

/** Write/update inode row from caller-supplied byte buffer. */
int rondb_shim_inode_put(void *handle, uint64_t fileid,
                         const uint8_t *buf, uint32_t buflen);

/** Atomic setattr: exclusive-lock read + update in one NDB transaction.
 *  Prevents concurrent setattr lost-update race (BUG-2).
 *  updated_buf is the fully-merged inode (mask already applied by caller).
 *  Returns 0 on success, 1 on NOTFOUND, -1 on error.
 *
 *  DEPRECATED for the ns_setattr path -- callers should prefer
 *  rondb_shim_inode_setattr_rmw below, which folds the (previously
 *  separate) committed read into the same transaction as the locked
 *  write.  The merged form eliminates one round-trip's worth of
 *  startTransaction / closeTransaction overhead per setattr and, more
 *  importantly, holds the exclusive row lock for the duration of the
 *  read -- closing a real lost-update window that this older API
 *  leaves open (caller's committed read could be invalidated by
 *  another writer before the locked update lands here).  Retained for
 *  any path that already has the fully-merged inode in hand.
 */
int rondb_shim_inode_setattr_atomic(void *handle, uint64_t fileid,
                                    const uint8_t *updated_buf,
                                    uint32_t buflen);

/** Single-transaction read-modify-write setattr.
 *
 *  Reads the inode under an exclusive row lock, merges the masked
 *  fields from `attrs_buf` into the read-back state, bumps ctime and
 *  change, then writes the merged record -- all inside one NDB
 *  transaction.  Eliminates the lost-update race that the older
 *  inode_get + setattr_atomic sequence was subject to (the committed
 *  read at the start of that sequence is not protected by the same
 *  lock as the eventual write), and saves the startTransaction /
 *  closeTransaction round-trip pair the old form paid for the
 *  preceding unlocked read.
 *
 *  `mask` uses the MDS_ATTR_* bits from pnfs_mds.h.  `attrs_buf` is a
 *  serialised `mds_inode`; only fields whose mask bit is set are
 *  honoured -- everything else comes from the locked read.
 *
 *  Returns 0 on success, 1 on NOTFOUND, -1 on error.
 */
int rondb_shim_inode_setattr_rmw(void *handle, uint64_t fileid,
                                 uint32_t mask,
                                 const uint8_t *attrs_buf,
                                 uint32_t attrs_buflen);

/** Delete inode row. */
int rondb_shim_inode_del(void *handle, uint64_t fileid);

/** Fused LOOKUP: dirent read + inode read in one NDB transaction.
 *  Eliminates one NDB round-trip vs separate dirent_get + inode_get.
 *  Returns 0 on success, 1 on NOTFOUND, -1 on error, -2 transient. */
int rondb_shim_ns_lookup(void *handle, uint64_t parent_fileid,
                         const char *name,
                         uint64_t *child_fileid, uint8_t *child_type,
                         uint8_t *inode_buf, uint32_t inode_buflen,
                         uint32_t *inode_outlen);

/** Read dirent by (parent, name).  read_mode selects NDB lock mode. */
int rondb_shim_dirent_get(void *handle, uint64_t parent_fileid,
                          const char *name,
                          uint64_t *child_fileid, uint8_t *child_type,
                          int read_mode);

/** Write dirent (writeTuple upsert -- rename/migration overwrite). */
int rondb_shim_dirent_put(void *handle, uint64_t parent_fileid,
                          const char *name,
                          uint64_t child_fileid, uint8_t child_type);

/** Insert dirent (insertTuple).  Returns 1 if the name already
 * exists (dirent PK conflict), -2 on retryable NDB error. */
int rondb_shim_dirent_insert(void *handle, uint64_t parent_fileid,
                             const char *name,
                             uint64_t child_fileid, uint8_t child_type);

/** Delete dirent. */
int rondb_shim_dirent_del(void *handle, uint64_t parent_fileid,
                          const char *name);

/** Stage B stub: current implementation returns -1 until stripe CRUD lands.
 *  Intended shape: read stripe map header + entries for a fileid. */
int rondb_shim_stripe_get(void *handle, uint64_t fileid,
                          uint32_t *stripe_count, uint64_t *stripe_unit,
                          uint32_t *mirror_count,
                          uint8_t *entries_buf, uint32_t entries_buflen,
                          uint32_t *entries_outlen);
/** Stage B stub: current implementation returns -1 until stripe CRUD lands.
 *  Intended shape: write stripe map header + entries in one NDB txn. */
int rondb_shim_stripe_put(void *handle, uint64_t fileid,
                          uint32_t stripe_count, uint64_t stripe_unit,
                          uint32_t mirror_count,
                          const uint8_t *entries_buf, uint32_t entries_len);
/** Stage B stub: current implementation returns -1 until stripe CRUD lands.
 *  Intended shape: delete stripe map header + all entries for fileid. */
int rondb_shim_stripe_del(void *handle, uint64_t fileid,
                          uint32_t max_entries);

/** Callback for stripe_map_scan.  Receives one fully-assembled stripe map
 *  per call.  Return 0 to continue, non-zero to stop. */
typedef int (*rondb_stripe_map_scan_cb)(uint64_t fileid,
                                        uint32_t stripe_count,
                                        uint64_t stripe_unit,
                                        uint32_t mirror_count,
                                        const struct mds_ds_map_entry *entries,
                                        void *ctx);

/** Full table scan on mds_stripe_maps + mds_stripe_entries.
 *  Scans all stripe map headers, fetches entries for each, and
 *  calls cb with the assembled result.  Used by rebalance/resilver
 *  to discover files on a specific DS.
 *  Returns 0 on success, -1 on error. */
int rondb_shim_stripe_map_scan(void *handle,
                               rondb_stripe_map_scan_cb cb, void *ctx);

/** Atomic CREATE: insert child inode + dirent + atomic parent update +
 *  optional stripe data.  Single NDB transaction (T2 class).
 *  Parent nlink/change/mtime are updated atomically via
 *  interpretedUpdateTuple (no read-modify-write race).
 *  Returns 0 on success, 1 on EXISTS (dirent conflict), -1 on error. */
int rondb_shim_ns_create(void *handle,
                         uint64_t parent_fileid, const char *name,
                         const uint8_t *child_inode_buf, uint32_t child_ino_len,
                         int32_t parent_nlink_delta,
                         const uint8_t *stripe_buf, uint32_t stripe_len,
                         uint32_t stripe_count);

/** Atomic wide CREATE: insert an already allocated regular-file inode,
 *  dirent, exact stripe header/entries, and parent update in one NDB
 *  transaction.  Entries use the same variable-length wire encoding as
 *  rondb_shim_ns_create.  Returns 0 on success, 1 on name collision,
 *  -2 on a retryable NDB error, or -1 on a permanent error. */
int rondb_shim_ns_create_wide(
    void *handle,
    uint64_t parent_fileid,
    const char *name,
    const uint8_t *child_inode_buf,
    uint32_t child_ino_len,
    uint32_t stripe_count,
    uint64_t stripe_unit,
    uint32_t mirror_count,
    const uint8_t *stripe_buf,
    uint32_t stripe_len);

/** Atomic RENAME: single NDB transaction (T2/T3 class).
 *  Deletes src dirent, writes dst dirent, atomically updates both
 *  parent inodes via interpretedUpdateTuple, optionally handles
 *  overwrite (dst child nlink decrement or delete).
 *
 *  When the overwritten destination is a directory (dst_child_type ==
 *  MDS_FTYPE_DIR) its emptiness is decided inside this transaction --
 *  the victim's inode row is read LM_Exclusive, then a bounded dirent
 *  probe runs; any entry aborts with rc 3 and nothing is mutated.  An
 *  empty victim is deleted outright (delete_dst_child is ignored: a
 *  directory has exactly one name).  The caller accounts for the
 *  victim's ".." link in the parent nlink deltas.
 *
 *  src_child_fid / dst_child_fid and the victim's nlink (dst_child_buf,
 *  delete_dst_child) are the caller's SNAPSHOT; the source dirent, the
 *  destination dirent and the victim inode are re-validated against it
 *  at the data node inside the transaction (interpreted guards; a
 *  no-victim destination is an insert).  A failed guard aborts the
 *  whole transaction with nothing mutated.
 *
 *  Returns 0 on success, 3 when a directory victim is not empty
 *  (MDS_ERR_NOTEMPTY), 4 when the snapshot no longer matches the store
 *  (source or destination name repointed or gone, victim link count
 *  moved, or a destination appeared under a no-victim plan) -- the
 *  caller re-resolves and retries, -2 when the transaction must be
 *  re-resolved and retried (transient NDB error, or a directory victim
 *  that vanished since the caller read it), -1 on error. */
int rondb_shim_rename(void *handle,
                     uint64_t src_parent, const char *src_name,
                     uint64_t dst_parent, const char *dst_name,
                     int32_t src_parent_nlink_delta,
                     int32_t dst_parent_nlink_delta,
                     const uint8_t *src_child_buf, uint32_t sc_len,
                     uint64_t src_child_fid, uint8_t src_child_type,
                     int dst_exists,
                     const uint8_t *dst_child_buf, uint32_t dc_len,
                     uint64_t dst_child_fid, uint8_t dst_child_type,
                     int delete_dst_child);

/** Atomic REMOVE: delete dirent + update/delete child inode + atomic
 *  parent update + delete stripe data if nlink=0.  Single NDB txn.
 *  child_inode_buf contains the updated child inode (nlink decremented).
 *  Parent nlink/change/mtime updated atomically via interpretedUpdateTuple.
 *
 *  Directory target (child type DIR): emptiness is decided inside this
 *  transaction -- the directory inode row is read LM_Exclusive, then a
 *  bounded dirent probe runs; any entry aborts with rc 3 and nothing is
 *  mutated.  An empty directory is deleted outright (delete_child is
 *  ignored: a directory has exactly one name).
 *
 *  child_fileid and delete_child describe the caller's SNAPSHOT of the
 *  child; both are re-validated at the data node inside the transaction
 *  (interpreted guards, no extra round trip): the dirent is deleted only
 *  while it still names child_fileid, the inode is deleted only while
 *  nlink == 1 and decremented only while nlink != 1.  A failed guard
 *  aborts the whole transaction with nothing mutated.
 *
 *  Returns 0 on success (including the idempotent already-removed case:
 *  the dirent is already gone), 3 when a directory target is not empty
 *  (MDS_ERR_NOTEMPTY), 4 when the name no longer resolves to
 *  child_fileid or the inode it names is gone (stale snapshot ->
 *  MDS_ERR_STALE), 5 when the live nlink contradicts delete_child (the
 *  caller re-reads and decides again), -2 when transient NDB contention
 *  survived every retry, -1 on error. */
int rondb_shim_ns_remove(void *handle,
                         uint64_t parent_fileid, const char *name,
                         uint64_t child_fileid,
                         const uint8_t *child_inode_buf, uint32_t child_ino_len,
                         int delete_child,
                         int32_t parent_nlink_delta,
                         uint32_t stripe_count);

/** One pre-minted mds_gc_queue row for the fused REMOVE+GC path.
 *  gc_seq must come from rondb_shim_gc_seq_alloc (block-cached, so
 *  minting is an in-memory operation in steady state). */
struct rondb_gc_row {
    uint64_t       gc_seq;
    uint32_t       ds_id;
    uint32_t       fh_len;   /**< 0..MDS_NFS_FH_MAX */
    const uint8_t *nfs_fh;   /**< May be NULL when fh_len == 0. */
    uint32_t       sweep_hint; /**< MDS_GC_SWEEP_* (0 = legacy sweep). */
};

/** Atomic REMOVE + GC enqueue.
 *
 *  Identical to rondb_shim_ns_remove, but additionally inserts the
 *  caller's mds_gc_queue rows in the SAME NDB transaction as the
 *  namespace remove.  A committed final unlink therefore always has
 *  its DS objects queued for collection: the separate gc_enqueue
 *  commit (one NDB round-trip per unique DS) and the crash window
 *  between the remove commit and the enqueue commit are both gone.
 *
 *  On the duplicate-REMOVE race (dirent already deleted, NDB 626)
 *  the transaction is a no-op success and no rows are inserted --
 *  the earlier winning remove already queued them.
 *
 *  Returns 0 on success, 3 when a directory target is not empty, 4 / 5
 *  for the snapshot guards (see rondb_shim_ns_remove), -1 on error, -2
 *  transient-exhausted. */
int rondb_shim_ns_remove_gc(void *handle,
                            uint64_t parent_fileid, const char *name,
                            uint64_t child_fileid,
                            const uint8_t *child_inode_buf,
                            uint32_t child_ino_len,
                            int delete_child,
                            int32_t parent_nlink_delta,
                            uint32_t stripe_count,
                            const struct rondb_gc_row *gc_rows,
                            uint32_t gc_row_count,
                            uint32_t owner_mds_id);

/** Readdir callback for shim -- called per dirent found.
 *  Return 0 to continue, non-zero to stop. */
typedef int (*rondb_readdir_cb)(uint64_t child_fileid,
                                uint8_t child_type,
                                const char *name,
                                uint32_t name_len,
                                void *ctx);

/** Scan dirents for a parent directory.  Ordered by entry_name.
 *  If start_after is non-NULL, entries with names <= start_after
 *  are skipped.  When max_entries > 0, at most that many entries
 *  are delivered after start_after filtering (0 = unlimited).
 *  Calls cb for each entry found.
 *  Returns 0 on success, -1 on error. */
int rondb_shim_ns_readdir(void *handle,
                          uint64_t parent_fileid,
                          const char *start_after,
                          uint32_t max_entries,
                          rondb_readdir_cb cb, void *ctx);

/** Resolve a child fileid to its entry name within a parent directory.
 *  Returns 0 on success, 1 if not found, -1 on error. */
int rondb_shim_dirent_name_for_child(void *handle,
                                     uint64_t parent_fileid,
                                     uint64_t child_fileid,
                                     char *name_out,
                                     size_t name_out_cap);

/** READDIR_PLUS shim callback -- called once per dirent with both the
 *  dirent columns and the fused child-inode read.
 *
 *  The `inode_buf` / `inode_len` pair uses the same 137-byte
 *  rondb_inode serialisation as rondb_shim_inode_get; when the inode
 *  read returned NDB NOT_FOUND (626) -- the race where a dirent points
 *  at an inode that was concurrently deleted -- `inode_valid` is 0,
 *  `inode_buf` is NULL, `inode_len` is 0 and the caller should treat
 *  the entry's attributes as unavailable rather than failing the
 *  whole RPC.
 *
 *  Return 0 to continue, non-zero to stop. */
typedef int (*rondb_readdir_plus_cb)(uint64_t child_fileid,
                                     uint8_t child_type,
                                     const char *name,
                                     uint32_t name_len,
                                     const uint8_t *inode_buf,
                                     uint32_t inode_len,
                                     int inode_valid,
                                     void *ctx);

/** Fused READDIR_PLUS: dirent scan + batched inode reads in ONE NDB
 *  transaction.  Equivalent in result to rondb_shim_ns_readdir followed
 *  by one rondb_shim_inode_get per entry, but collapses the N+1
 *  round-trips into 2 (one NoCommit scan + one Commit batch).
 *
 *  Entry order matches rondb_shim_ns_readdir (bytewise by name).
 *  `start_after` and `max_entries` semantics match rondb_shim_ns_readdir.
 *
 *  Returns 0 on success, -1 on error. */
int rondb_shim_ns_readdir_plus(void *handle,
                               uint64_t parent_fileid,
                               const char *start_after,
                               uint32_t max_entries,
                               rondb_readdir_plus_cb cb, void *ctx);

/** Fused READDIR_PLUS resumed by a child-fileid cursor.  Returns
 *  entries whose child_fileid is strictly greater than
 *  start_after_fileid, in ascending fileid order, up to max_entries,
 *  via an ordered (parent_fileid, child_fileid) index range scan
 *  (O(log N + page)).  Falls back to a full parent scan sorted by
 *  child_fileid when the index is absent.
 *
 *  Returns 0 on success, -1 on error. */
int rondb_shim_ns_readdir_plus_from(void *handle,
                                    uint64_t parent_fileid,
                                    uint64_t start_after_fileid,
                                    uint32_t max_entries,
                                    rondb_readdir_plus_cb cb, void *ctx);

/** Atomic LINK in ONE NDB transaction (two round trips): parent and
 *  target inode rows are read LM_Exclusive (type validation under the
 *  lock), then the dirent is inserted (insert-only), the target gets an
 *  interpreted nlink+1 / change+1 / ctime update and the parent its
 *  interpreted change/mtime/ctime update.  No full-row write, no read
 *  outside the transaction.
 *  Returns 0 on success, 1 EXISTS (name collision), 2 NOTFOUND (parent
 *  or target inode missing), 3 ISDIR (target is a directory), 4 NOTDIR
 *  (parent is not a directory), -2 transient NDB error, -1 on error.
 *  Every non-zero return leaves the store unchanged. */
int rondb_shim_ns_link(void *handle,
                       uint64_t parent_fileid, const char *name,
                       uint64_t target_fileid);

/** Atomic nlink adjustment on a single inode row.
 *  Returns 0 on success, 1 on NOTFOUND, -1 on error. */
int rondb_shim_ns_nlink_adjust(void *handle,
                               uint64_t fileid,
                               int32_t delta);

/* -----------------------------------------------------------------------
 * Phase 1 shim -- inline data, xattr, DS registry, quota, GC, layout,
 *                client recovery.
 * ----------------------------------------------------------------------- */

/** Read xattr value by (fileid, name). Returns 0/1(NOTFOUND)/-1. */
int rondb_shim_xattr_get(void *handle, uint64_t fileid,
                         const char *name,
                         uint8_t *val_buf, uint32_t val_buflen,
                         uint32_t *val_outlen);

/** Write/overwrite xattr. Returns 0/-1. */
int rondb_shim_xattr_put(void *handle, uint64_t fileid,
                         const char *name,
                         const uint8_t *val, uint32_t val_len);

/** Delete xattr. Returns 0/-1. */
int rondb_shim_xattr_del(void *handle, uint64_t fileid,
                         const char *name);

/** Insert an xattr row only if absent, guarded by the owning inode row
 *  (read LM_Read in the same NDB transaction): inode_type must equal
 *  required_type (0 = any), flags must contain required_flags and none
 *  of forbidden_flags.  The inode row is not modified.
 *  Returns 0 inserted, 1 EXISTS (duplicate key, nothing written),
 *  2 guard failed or inode missing (nothing written), -2 transient NDB
 *  error after the insert was sent (outcome unknown), -1 error. */
int rondb_shim_xattr_insert_guarded(void *handle, uint64_t fileid,
                                    const char *name,
                                    const uint8_t *val, uint32_t val_len,
                                    uint8_t required_type,
                                    uint32_t required_flags,
                                    uint32_t forbidden_flags);

/** Xattr list callback for shim. Return 0 to continue, non-zero to stop. */
typedef int (*rondb_xattr_list_cb)(const char *name, uint32_t name_len,
                                   void *ctx);

/** List all xattrs for a fileid via scan. Returns 0/-1. */
int rondb_shim_xattr_list(void *handle, uint64_t fileid,
                          rondb_xattr_list_cb cb, void *ctx);

/* Inline data intentionally omitted for RonDB
 * data through DS layout paths.  RonDB mode forces inline_enabled=false.
 * Inline data is stored via the catalogue xattr interface.
 *  */

/* -----------------------------------------------------------------------
 * DS registry CRUD (typed columns, no blob serialisation)
 * ----------------------------------------------------------------------- */

struct mds_ds_info;

/** Read DS registry entry by ds_id. Returns 0/1(NOTFOUND)/-1. */
int rondb_shim_ds_registry_get(void *handle, uint32_t ds_id,
                               struct mds_ds_info *info);

/** Write/overwrite DS registry entry. Returns 0/-1. */
int rondb_shim_ds_registry_put(void *handle,
                               const struct mds_ds_info *info);

/** Delete DS registry entry. Returns 0/-1. */
int rondb_shim_ds_registry_del(void *handle, uint32_t ds_id);

/** List all DS registry entries. Caller must free(*list_out). Returns 0/-1. */
int rondb_shim_ds_registry_list(void *handle,
                                struct mds_ds_info **list_out,
                                uint32_t *count_out);

/* -----------------------------------------------------------------------
 * Phase 8A shim -- DS provisioning, quota, GC queue, layout state,
 *                 client recovery.
 * ----------------------------------------------------------------------- */

struct mds_quota_rule;
struct mds_quota_usage;
struct mds_gc_entry;
struct nfs4_stateid;

/* DS provisioning (mds_ds_provision: PK=ds_id). */
int rondb_shim_ds_provision_get(void *handle, uint32_t ds_id,
                                uint8_t *secret_buf, uint32_t secret_buflen,
                                uint32_t *secret_outlen, uint64_t *epoch);
int rondb_shim_ds_provision_put(void *handle, uint32_t ds_id,
                                const uint8_t *secret, uint32_t secret_len,
                                uint64_t epoch);
int rondb_shim_ds_provision_del(void *handle, uint32_t ds_id);

/* Quota rules (mds_quota_rules: PK=(scope_type, scope_id)). */
int rondb_shim_quota_rule_get(void *handle, uint8_t scope_type,
                              uint64_t scope_id,
                              struct mds_quota_rule *rule);
int rondb_shim_quota_rule_put(void *handle, uint8_t scope_type,
                              uint64_t scope_id,
                              const struct mds_quota_rule *rule);

/* Quota usage (mds_quota_usage: PK=(usage_type, scope_id)). */
int rondb_shim_quota_usage_get(void *handle, uint8_t usage_type,
                               uint64_t scope_id,
                               struct mds_quota_usage *usage);
int rondb_shim_quota_usage_put(void *handle, uint8_t usage_type,
                               uint64_t scope_id,
                               const struct mds_quota_usage *usage);

/* GC queue (mds_gc_queue: PK=gc_seq).  sweep_hint is the MDS_GC_SWEEP_*
 * stripe/mirror coverage for the drainer (0 = legacy dense sweep). */
int rondb_shim_gc_seq_alloc(void *handle, uint64_t *seq_out);
int rondb_shim_gc_enqueue(void *handle, uint64_t gc_seq,
                          uint64_t fileid, uint32_t ds_id,
                          const uint8_t *nfs_fh, uint32_t fh_len,
                          uint32_t owner_mds_id,
                          uint32_t sweep_hint);
int rondb_shim_gc_peek(void *handle, struct mds_gc_entry *entry);

/** Batched peek: scan mds_gc_queue once, return the lowest-`cap`
 *  entries by gc_seq into `entries[]` (ascending order).  Caller
 *  must allocate space for `cap` entries.  *n_out gets the number
 *  written (0..cap).  Returns 0 on success (including empty queue,
 *  *n_out == 0) or -1 on error.  Does not commit / does not modify
 *  the queue.  Only rows whose owner_mds_id matches `self_mds_id`
 *  (or 0 = legacy/unassigned) are returned, so each MDS drains a
 *  disjoint slice of the queue. */
int rondb_shim_gc_peek_batch(void *handle, struct mds_gc_entry *entries,
                             uint32_t cap, uint32_t *n_out,
                             uint32_t self_mds_id);
int rondb_shim_gc_dequeue(void *handle, uint64_t gc_seq);
/** Count queued entries owned by `self_mds_id` (or 0 = legacy). */
int rondb_shim_gc_count(void *handle, uint32_t *count, uint32_t self_mds_id);

/* DS prealloc pool (mds_prealloc_pool: PK=fileid). */
int rondb_shim_prealloc_pool_insert(void *handle, uint64_t fileid,
                                    uint32_t ds_id, const uint8_t *nfs_fh,
                                    uint32_t fh_len, uint32_t owner_mds_id,
                                    uint32_t stripe_unit);
int rondb_shim_prealloc_pool_delete(void *handle, uint64_t fileid);
int rondb_shim_prealloc_pool_scan(void *handle, uint32_t owner_mds_id,
                                  struct mds_prealloc_pool_row **rows_out,
                                  uint32_t *n_out);
/** In ONE transaction insert GC row `gc_seq` for the slot's DS file and
 *  delete its pool row.  Returns 0 when both committed, 1 when the pool
 *  row did not exist (nothing written), -1 on error. */
int rondb_shim_prealloc_pool_reclaim(void *handle, uint64_t gc_seq,
                                     uint64_t fileid, uint32_t ds_id,
                                     const uint8_t *nfs_fh, uint32_t fh_len,
                                     uint32_t owner_mds_id,
                                     uint32_t sweep_hint);

/** exists_out[i] = 1 when an mds_inodes row exists for fileids[i], else
 *  0, using batched primary-key reads.  Returns 0 or -1. */
int rondb_shim_inodes_exist(void *handle, const uint64_t *fileids,
                            uint32_t count, uint8_t *exists_out);

/* Shared 2PC journal (mds_rename_journal: PK=(txn_id, role)). */
typedef int (*rondb_journal_scan_cb)(
    const struct mds_coord_journal_record *record, void *ctx);
int rondb_shim_journal_put(void *handle,
                           const struct mds_coord_journal_record *record);
int rondb_shim_journal_get(void *handle, uint64_t txn_id, uint8_t role,
                           struct mds_coord_journal_record *record);
int rondb_shim_journal_del(void *handle, uint64_t txn_id, uint8_t role);
int rondb_shim_journal_scan(void *handle,
                            rondb_journal_scan_cb cb, void *ctx);

/* Layout state (mds_layout_state + 3 index tables). */
int rondb_shim_layout_state_put(void *handle,
                                const uint8_t stateid_other[12],
                                uint64_t clientid, uint64_t fileid,
                                uint32_t iomode, uint64_t offset,
                                uint64_t length, uint32_t seqid,
                                const uint32_t *ds_ids, uint32_t ds_count);

/** Renewal union-put for mds_layout_state.
 *
 *  One NDB transaction: reads the row under an exclusive lock, unions
 *  the byte range with (offset, length) via
 *  layout_range_union_saturating, keeps the seqid monotonic
 *  (max(row, new)), and updates in place -- so concurrent renewals
 *  cannot lose ranges or regress the seqid, and the row stays a
 *  superset of every range granted under the stateid (recall-coverage
 *  invariant).  When the row is absent (first grant with this stateid,
 *  or post-restart renewal), falls back internally to the full
 *  rondb_shim_layout_state_put insert.
 *  Returns 0 on success, -1 on error, -2 transient-exhausted. */
int rondb_shim_layout_state_union_put(void *handle,
                                      const uint8_t stateid_other[12],
                                      uint64_t clientid, uint64_t fileid,
                                      uint32_t iomode, uint64_t offset,
                                      uint64_t length, uint32_t seqid,
                                      const uint32_t *ds_ids,
                                      uint32_t ds_count);

/** Phase 2: Fused stripe_get + layout_grant in one NDB transaction.
 *  Reads stripe map header+entries, then writes layout_state + indexes,
 *  all in a single NDB transaction (saves 1 NDB RT vs separate calls).
 *  Returns 0 on success, 1 on stripe NOTFOUND, -1 on error. */
int rondb_shim_stripe_get_and_layout_grant(
    void *handle, uint64_t fileid,
    uint32_t *stripe_count, uint64_t *stripe_unit, uint32_t *mirror_count,
    uint8_t *entries_buf, uint32_t entries_buflen, uint32_t *entries_outlen,
    const uint8_t stateid_other[12],
    uint64_t clientid, uint32_t iomode, uint64_t offset, uint64_t length,
    uint32_t seqid, uint32_t mds_id);

/** Phase 3: Fused ns_create with optional layout pre-grant.
 *  Same as rondb_shim_ns_create but also writes layout_state + indexes
 *  when layout_clientid != 0.  Eliminates LAYOUTGET NDB round-trips
 *  for CREATE+LAYOUTGET compounds.
 *  Returns 0 on success, 1 on EXISTS, -1 on error. */
int rondb_shim_ns_create_with_layout(
    void *handle,
    uint64_t parent_fileid, const char *name,
    const uint8_t *child_inode_buf, uint32_t child_ino_len,
    int32_t parent_nlink_delta,
    const uint8_t *stripe_buf, uint32_t stripe_len, uint32_t stripe_count,
    uint64_t stripe_unit, uint32_t mirror_count,
    uint64_t layout_clientid, uint32_t layout_iomode,
    uint64_t layout_offset, uint64_t layout_length,
    const uint8_t layout_stateid_other[12], uint32_t layout_seqid,
    const uint32_t *layout_ds_ids, uint32_t layout_ds_count,
    uint32_t layout_mds_id,
    uint64_t prealloc_pool_fileid);
int rondb_shim_layout_state_del(void *handle,
                                const uint8_t stateid_other[12],
                                uint64_t clientid, uint64_t fileid,
                                const uint32_t *ds_ids, uint32_t ds_count);
int rondb_shim_layout_get_by_stateid(void *handle,
                                     const uint8_t stateid_other[12],
                                     uint64_t *clientid, uint64_t *fileid,
                                     uint32_t *iomode, uint64_t *offset,
                                     uint64_t *length, uint32_t *seqid);
int rondb_shim_layout_scan_for_file(void *handle, uint64_t fileid,
                                    int *has_layout);
int rondb_shim_layout_del_all_for_client(void *handle, uint64_t clientid);

/** Scan ds_layout_idx by ds_id, invoking cb for each (clientid, fileid). */
typedef int (*rondb_ds_layout_scan_cb)(uint64_t clientid,
                                       uint64_t fileid, void *ctx);
int rondb_shim_ds_layout_idx_scan(void *handle, uint32_t ds_id,
                                  rondb_ds_layout_scan_cb cb, void *ctx);

/** Iterate layout_by_file + layout_state for a file. */
typedef int (*rondb_layout_file_iter_cb)(uint64_t clientid,
                                         const uint8_t *stateid_other,
                                         uint32_t seqid, uint32_t iomode,
                                         void *ctx);
int rondb_shim_layout_iter_file(void *handle, uint64_t fileid,
                                rondb_layout_file_iter_cb cb, void *ctx);

/* Client recovery (mds_client_recovery: PK=clientid).  Each row records
 * the (owner_mds_id, owner_boot_epoch) of the MDS that served the
 * client; rondb_shim_recovery_scan filters on exactly that owner. */
int rondb_shim_recovery_put(void *handle, uint64_t clientid,
                            const uint8_t *co_ownerid,
                            uint32_t co_ownerid_len,
                            const uint8_t verifier[8],
                            uint32_t owner_mds_id,
                            uint64_t owner_boot_epoch);
int rondb_shim_recovery_del(void *handle, uint64_t clientid);
int rondb_shim_recovery_get(void *handle, uint64_t clientid,
                            uint8_t *co_ownerid,
                            uint32_t *co_ownerid_len,
                            uint8_t verifier[8]);

/** Scan client recovery records owned by filter_mds_id, plus unassigned
 *  rows (stored owner 0, written by a pre-ownership binary); 0 = every
 *  row.  Rows owned by another MDS are never returned.  Callback
 *  receives the STORED (clientid, owner_mds_id, owner_boot_epoch). */
typedef int (*rondb_recovery_scan_cb)(uint64_t clientid,
                                      uint32_t owner_mds_id,
                                      uint64_t owner_boot_epoch,
                                      void *ctx);
int rondb_shim_recovery_scan(void *handle, uint32_t filter_mds_id,
                             rondb_recovery_scan_cb cb, void *ctx);

/* -----------------------------------------------------------------------
 * Stage E shim
 *
 * mds_ns_locks stores one aggregate row per resource so acquires serialize
 * cleanly, while mds_ns_lock_holders stores one row per holder so release can
 * verify ownership safely.
 *
 * Acquire = insert/update resource row + holder row in one NDB transaction.
 * Release = delete holder row + decrement/delete resource row.
 * Test    = read aggregate resource row.
 *
 * Returns: 0 = success, 1 = conflict (lock held), -1 = error.
 * ----------------------------------------------------------------------- */

/** Acquire a namespace lock. Returns 1 if already held by another owner. */
int rondb_shim_lock_acquire(void *handle,
                            uint64_t partition_hint,
                            uint8_t resource_class,
                            const uint8_t *resource_key, uint32_t key_len,
                            uint8_t lock_mode,
                            uint32_t owner_mds_id, uint64_t owner_epoch,
                            uint64_t fencing_epoch,
                            uint32_t ttl_ms);

/** Release a namespace lock held by the specified owner identity. */
int rondb_shim_lock_release(void *handle,
                            uint8_t resource_class,
                            const uint8_t *resource_key, uint32_t key_len,
                            uint32_t owner_mds_id, uint64_t owner_epoch);

/** Test if a namespace lock is held. Returns 0 if held, 1 if not, -1 on error.
 *  Out params filled only when return == 0.
 *  owner_* is meaningful only when lock_mode_out == RONDB_LOCK_MODE_EXCLUSIVE;
 *  shared locks report holder_count and aggregate fencing state but no single
 *  owner identity. */
int rondb_shim_lock_test(void *handle,
                         uint8_t resource_class,
                         const uint8_t *resource_key, uint32_t key_len,
                         uint8_t *lock_mode_out,
                         uint32_t *holder_count_out,
                         uint64_t *fencing_epoch_out,
                         uint32_t *owner_mds_out,
                         uint64_t *owner_epoch_out);

/* -----------------------------------------------------------------------
 * Phase 9A -- Node registry, range allocation, lock reaping
 * ----------------------------------------------------------------------- */

/** Register this MDS incarnation in mds_node_registry: insert when the
 *  row is absent, replace it when its boot_epoch is lower.  Stamps
 *  last_heartbeat_ns with CLOCK_REALTIME.  Returns 0 on success, 1 when
 *  a row with an equal or higher boot_epoch exists (nothing written),
 *  -1 on error.  One transaction: exclusive read + insert/update. */
int rondb_shim_mds_register(void *handle, uint32_t mds_id,
                            uint64_t boot_epoch,
                            const char *hostname,
                            uint16_t nfs_port, uint16_t grpc_port);

/** Refresh last_heartbeat_ns (CLOCK_REALTIME) only when the row exists
 *  AND its boot_epoch equals @boot_epoch -- one interpreted update, no
 *  read-before-write; boot_epoch itself is never written.  Returns 0 on
 *  success, 1 when no row exists for @mds_id, 2 on a boot_epoch
 *  mismatch, -1 on error. */
int rondb_shim_mds_heartbeat(void *handle, uint32_t mds_id,
                             uint64_t boot_epoch);

/** Delete this MDS's registry row only when its boot_epoch equals
 *  @boot_epoch (one interpreted delete).  Returns 0 when deleted or
 *  already absent, 2 on a boot_epoch mismatch (nothing deleted), -1 on
 *  error. */
int rondb_shim_mds_deregister(void *handle, uint32_t mds_id,
                              uint64_t boot_epoch);

/** Callback for scan_stale.  Return 0 to continue, non-zero to stop. */
typedef int (*rondb_stale_node_cb)(uint32_t mds_id, uint64_t boot_epoch,
                                   uint64_t last_heartbeat_ns, void *ctx);

/** Scan mds_node_registry for nodes with last_heartbeat_ns < threshold_ns. */
int rondb_shim_mds_scan_stale(void *handle, uint64_t threshold_ns,
                              rondb_stale_node_cb cb, void *ctx);

/** Atomically claim a fileid range [*range_start, *range_start + batch_size)
 *  via CAS on fileid_counter in mds_meta. */
int rondb_shim_alloc_fileid_range(void *handle, uint32_t batch_size,
                                  uint64_t *range_start);

/** Atomically claim a GC-seq range via CAS on gc_seq_counter. */
int rondb_shim_alloc_gc_seq_range(void *handle, uint32_t batch_size,
                                  uint64_t *range_start);

/** Scan-delete all lock holders for a dead (mds_id, boot_epoch) pair.
 *  Also removes/shrinks the corresponding resource rows.
 *  Returns 0 on success; *reaped_count receives the number of holders
 *  deleted. */
int rondb_shim_lock_reap_by_owner(void *handle,
                                  uint32_t owner_mds_id,
                                  uint64_t owner_boot_epoch,
                                  uint32_t *reaped_count);

/* Catalogue-handle wrappers for the three shim calls above (mds_status
 * mapping, MDS_ERR_INVAL on a NULL handle / output or a zero batch).
 * No in-tree caller yet; kept for the failover reaper and the
 * range-allocation tooling. */
enum mds_status catalogue_rondb_alloc_fileid_range(struct mds_catalogue *cat,
                                                   uint32_t batch_size,
                                                   uint64_t *range_start);
enum mds_status catalogue_rondb_alloc_gc_seq_range(struct mds_catalogue *cat,
                                                   uint32_t batch_size,
                                                   uint64_t *range_start);
enum mds_status catalogue_rondb_lock_reap_by_owner(struct mds_catalogue *cat,
                                                   uint32_t owner_mds_id,
                                                   uint64_t owner_boot_epoch,
                                                   uint32_t *reaped_count);

/* -----------------------------------------------------------------------
 * Phase 9C -- Delta broadcast shim
 * ----------------------------------------------------------------------- */

/** Callback for delta_poll.  Return 0 to continue, non-zero to stop. */
typedef int (*rondb_delta_poll_cb)(uint64_t seqno, uint64_t boot_epoch,
                                   uint8_t delta_type,
                                   const void *payload, uint32_t payload_len,
                                   uint64_t timestamp_ns, void *ctx);

/** Insert a delta broadcast record.
 *  Returns 0 on success, 1 if a row with the same
 *  (source_mds_id, seqno) already exists (duplicate key: the new
 *  record was NOT written -- the caller must advance its seqno and
 *  retry, e.g. after a crash left the persisted seqno counter stale),
 *  -1 on error. */
int rondb_shim_delta_insert(void *handle,
                            uint32_t source_mds_id, uint64_t seqno,
                            uint64_t boot_epoch, uint8_t delta_type,
                            const void *payload, uint32_t payload_len,
                            uint64_t timestamp_ns);

/** Poll delta broadcasts for a given source MDS, seqno > min_seqno.
 *  Calls cb for each row found (up to max_rows, 0=unlimited). */
int rondb_shim_delta_poll(void *handle,
                          uint32_t source_mds_id, uint64_t min_seqno,
                          uint32_t max_rows,
                          rondb_delta_poll_cb cb, void *ctx);

/** Trim (delete) delta broadcast records WHERE source_mds_id=X AND seqno <= max_seqno. */
int rondb_shim_delta_trim(void *handle,
                          uint32_t source_mds_id, uint64_t max_seqno);

/** Load per-MDS delta seqno counter from mds_meta. */
int rondb_shim_delta_seqno_load(void *handle, uint32_t mds_id,
                                uint64_t *seqno);

/** Persist per-MDS delta seqno counter to mds_meta. */
int rondb_shim_delta_seqno_save(void *handle, uint32_t mds_id,
                                uint64_t seqno);

/* -----------------------------------------------------------------------
 * Phase 9C -- Background image poller
 * ----------------------------------------------------------------------- */

struct catalog_image;

/**
 * Start the background delta broadcast poller thread.
 *
 * Polls mds_delta_broadcast for foreign MDS streams, deserialises
 * payloads, and applies them to the local catalog_image.
 *
 * @param cat              Catalogue handle (RonDB backend).
 * @param img              Catalog image to apply deltas to.
 * @param self_mds_id      This MDS's ID (skip own deltas).
 * @param poll_interval_ms Polling cadence (default 50).
 * @return 0 on success, -1 on error.
 */
int catalogue_rondb_poller_start(struct mds_catalogue *cat,
                                 struct catalog_image *img,
                                 uint32_t self_mds_id,
                                 uint32_t poll_interval_ms);

/**
 * Stop the background poller and persist the delta seqno counter.
 * Blocks until the poller thread exits.
 */
void catalogue_rondb_poller_stop(struct mds_catalogue *cat);

/* -----------------------------------------------------------------------
 * Phase 9A -- Node registry
 *
 * The catalogue-level register / heartbeat / deregister / list /
 * scan_stale operations are struct mds_cluster_ops slots registered by
 * catalogue_rondb.c and reached only through the mds_cluster_*
 * dispatchers (mds_cluster.h); they have no direct C entry point here
 * so callers cannot bypass the backend-neutral interface.  The shim
 * callback typedefs (rondb_stale_node_cb, rondb_partition_map_cb,
 * rondb_mds_list_cb) stay: the slots forward the backend-neutral
 * mds_cluster_* callbacks, which have identical shapes, to the shim.
 * ----------------------------------------------------------------------- */

/* -----------------------------------------------------------------------
 * Partition map shim (subtree ownership in mds_partition_map)
 * ----------------------------------------------------------------------- */

/** Callback for partition_map_list. Return 0 to continue, non-zero to stop. */
typedef int (*rondb_partition_map_cb)(uint32_t partition_id,
                                     uint32_t owner_mds_id,
                                     uint8_t state,
                                     const char *subtree_path,
                                     void *ctx);

/** Scan all partition_map rows. */
int rondb_shim_partition_map_list(void *handle,
                                 rondb_partition_map_cb cb, void *ctx);

/** Read a single partition_map entry by partition_id. */
int rondb_shim_partition_map_get(void *handle, uint32_t partition_id,
                                uint32_t *owner_mds_id, uint8_t *state,
                                char *subtree_path, uint32_t path_cap);

/** Write a partition_map entry.  insert_only != 0: insertTuple, and a
 *  duplicate key returns 1 (the partition already has an owner);
 *  insert_only == 0: writeTuple upsert.  Returns 0 on success, -1 on
 *  error. */
int rondb_shim_partition_map_put(void *handle, uint32_t partition_id,
                                uint32_t owner_mds_id, uint8_t state,
                                const char *subtree_path, int insert_only);

/** CAS: update owner_mds_id only if current owner matches expected.
 *  Returns 0 on success, 1 when the row is absent, 2 when the current
 *  owner differs (nothing written), -1 on error.  Reached through the
 *  partition_cas cluster slot (mds_cluster_partition_cas), like list
 *  and put; the failover takeover is its consumer. */
int rondb_shim_partition_map_cas(void *handle, uint32_t partition_id,
                                uint32_t expected_owner,
                                uint32_t new_owner, uint8_t new_state);

/* -----------------------------------------------------------------------
 * Node registry list shim
 * ----------------------------------------------------------------------- */

/** Callback for mds_list. Return 0 to continue, non-zero to stop. */
typedef int (*rondb_mds_list_cb)(uint32_t mds_id, uint64_t boot_epoch,
                                const char *hostname,
                                uint16_t nfs_port, uint16_t grpc_port,
                                uint64_t last_heartbeat_ns, void *ctx);

/** Scan all node_registry rows. */
int rondb_shim_mds_list(void *handle, rondb_mds_list_cb cb, void *ctx);

/* -----------------------------------------------------------------------
 * Phase 2/3 fused operation C wrappers
 *
 * These combine multiple NDB operations into fewer round-trips.
 *
 * The fused LAYOUTGET (stripe_get + layout_grant) and fused CREATE +
 * layout pre-grant are vtable slots (coordination layoutget_fused,
 * authority ns_create_with_layout) reached through
 * mds_coord_layoutget_fused() / mds_cat_ns_create_with_layout(); they
 * have no direct C entry point here so callers cannot bypass the
 * backend-neutral interface.
 * ----------------------------------------------------------------------- */

struct mds_ds_map_entry;
struct nfs4_stateid;
struct ds_prealloc_ctx;

/** Fused final-unlink: ns_remove_known semantics PLUS the caller's
 *  unique-DS mds_gc_queue rows committed in the same NDB transaction.
 *  On success *gc_folded reports whether the rows were folded in
 *  (false when the remove degenerated to a plain known-remove, e.g.
 *  hardlink nlink > 1).  Falls back internally to the plain
 *  known-remove when there is nothing to fold.  Returns
 *  MDS_ERR_NOSUPPORT when the fold cannot be attempted (e.g. gc_seq
 *  minting failed) so the caller can run the legacy split path. */
enum mds_status catalogue_rondb_ns_remove_known_gc(
    struct mds_catalogue *cat,
    uint64_t parent_fileid, const char *name,
    const struct mds_inode *child, uint32_t stripe_count,
    const struct mds_ds_map_entry *gc_entries,
    uint32_t gc_entry_count,
    uint32_t gc_sweep_hint,
    bool *gc_folded);

/**
 * Run RonDB bootstrap via the catalogue handle.
 *
 * @param cat  Catalogue handle (must be RonDB backend).
 * @return MDS_OK on success.
 */
enum mds_status mds_rondb_bootstrap(struct mds_catalogue *cat);
enum mds_status mds_rondb_cleanup(struct mds_catalogue *cat);

/**
 * Undo the wide-stripe-unit guard (rondb_schema.h, v11) so that builds
 * without the 64-bit stripe unit can be started against the cluster
 * again.  Refuses with MDS_ERR_NOTEMPTY while any stripe-map header
 * still carries a unit above 4 GiB - 1 (the count is logged); otherwise
 * sets the schema version row back to RONDB_SCHEMA_VERSION.  A row that
 * is not at the wide-unit version is left alone (MDS_OK).
 *
 * @return MDS_OK, MDS_ERR_NOTEMPTY, MDS_ERR_INVAL or MDS_ERR_IO.
 */
enum mds_status mds_rondb_wide_units_rollback(struct mds_catalogue *cat);

/* -----------------------------------------------------------------------
 * Shared protocol state shim CRUD (shared-attr)
 *
 * Each function operates on a single NDB transaction.
 * Returns: 0 = success, 1 = NOTFOUND, -1 = error.
 * ----------------------------------------------------------------------- */

struct mds_coord_open_row;
struct mds_coord_lock_row;
struct mds_coord_deleg_row;
struct mds_coord_client_row;
struct mds_coord_session_row;
struct mds_coord_drc_slot_row;

/** Atomic xattr put + inode ctime/change touch (Stage 7). */
int rondb_shim_xattr_put_atomic(void *handle, uint64_t fileid,
                                const char *name,
                                const void *val, uint32_t vallen);

/** Atomic xattr del + inode ctime/change touch (Stage 7). */
int rondb_shim_xattr_del_atomic(void *handle, uint64_t fileid,
                                const char *name);

/* Open state */
int rondb_shim_open_put(void *handle, const struct mds_coord_open_row *row);
int rondb_shim_open_get(void *handle, const uint8_t stateid_other[12],
                        struct mds_coord_open_row *row);
int rondb_shim_open_del(void *handle, const uint8_t stateid_other[12]);
typedef int (*rondb_open_scan_cb)(const struct mds_coord_open_row *row,
                                  void *ctx);
int rondb_shim_open_scan_file(void *handle, uint64_t fileid,
                              rondb_open_scan_cb cb, void *ctx);
int rondb_shim_open_scan_client(void *handle, uint64_t clientid,
                                rondb_open_scan_cb cb, void *ctx);

/* Byte-range locks */
int rondb_shim_bytelock_put(void *handle, const struct mds_coord_lock_row *row);
int rondb_shim_bytelock_del(void *handle, uint64_t fileid, uint64_t lock_id);
typedef int (*rondb_lock_scan_cb)(const struct mds_coord_lock_row *row,
                                  void *ctx);
int rondb_shim_bytelock_scan_file(void *handle, uint64_t fileid,
                                  rondb_lock_scan_cb cb, void *ctx);
int rondb_shim_bytelock_reap_client(void *handle, uint64_t clientid);

/* Delegations */
int rondb_shim_deleg_put(void *handle, const struct mds_coord_deleg_row *row);
int rondb_shim_deleg_get(void *handle, const uint8_t stateid_other[12],
                         struct mds_coord_deleg_row *row);
int rondb_shim_deleg_del(void *handle, const uint8_t stateid_other[12]);
typedef int (*rondb_deleg_scan_cb)(const struct mds_coord_deleg_row *row,
                                   void *ctx);
int rondb_shim_deleg_scan_file(void *handle, uint64_t fileid,
                               rondb_deleg_scan_cb cb, void *ctx);
int rondb_shim_deleg_scan_client(void *handle, uint64_t clientid,
                                 rondb_deleg_scan_cb cb, void *ctx);

/* Clients */
int rondb_shim_client_put(void *handle, const struct mds_coord_client_row *row);
int rondb_shim_client_get(void *handle, uint64_t clientid,
                          struct mds_coord_client_row *row);
int rondb_shim_client_del(void *handle, uint64_t clientid);

/* Sessions */
int rondb_shim_session_put(void *handle, const struct mds_coord_session_row *row);
int rondb_shim_session_get(void *handle, const uint8_t session_id[16],
                           struct mds_coord_session_row *row);
int rondb_shim_session_del(void *handle, const uint8_t session_id[16]);
typedef int (*rondb_session_scan_cb)(const struct mds_coord_session_row *row,
                                     void *ctx);
int rondb_shim_session_scan_client(void *handle, uint64_t clientid,
                                   rondb_session_scan_cb cb, void *ctx);

/* DRC slots */
int rondb_shim_drc_slot_put(void *handle, const uint8_t session_id[16],
                            uint32_t slot_id, uint32_t seq_id,
                            const void *cached_reply, uint32_t reply_len);
int rondb_shim_drc_slot_get(void *handle, const uint8_t session_id[16],
                            uint32_t slot_id,
                            struct mds_coord_drc_slot_row *row);

/* -----------------------------------------------------------------------
 * Metadata search scans (mds-find / mds-apid)
 *
 * Read-only building blocks behind the find-style query surface.  Each
 * issues a single LM_CommittedRead table scan across all fragments in
 * parallel and never mutates the catalogue or touches the dictionary.
 *
 * Cost is O(rows scanned), not O(tree depth x fan-out): one scan replaces
 * the LOOKUP/READDIR/GETATTR walk a client would otherwise perform.
 * Callers are expected to bound broad queries with their own result limit
 * and stop the scan early by returning non-zero from the callback.
 * ----------------------------------------------------------------------- */

/** One row produced by rondb_shim_inode_scan. */
struct rondb_inode_scan_row {
    uint64_t fileid;
    uint64_t uid;
    uint64_t gid;
    uint64_t size;
    uint64_t parent_fileid;
    int64_t  mtime_sec;         /**< epoch seconds. */
    int64_t  ctime_sec;         /**< epoch seconds. */
    uint32_t mode;
    uint32_t nlink;
    uint32_t flags;
    uint8_t  type;              /**< MDS_FTYPE_*. */
};

/** Per-row callback for rondb_shim_inode_scan.
 *  Return 0 to continue the scan, non-zero to stop it early. */
typedef int (*rondb_inode_scan_cb)(const struct rondb_inode_scan_row *row,
                                   void *ctx);

/**
 * Server-side predicate filter for rondb_shim_inode_scan.
 *
 * A zero/false field means "no predicate for that column".  Active
 * predicates are pushed into an NdbScanFilter AND-block so non-matching
 * rows are discarded on the data nodes and never cross the wire.
 *
 * Field order is deliberate and must not be reordered to shrink padding:
 * the struct crosses the C/C++ boundary into catalogue_rondb_shim.cpp.
 */
struct rondb_inode_scan_filter {
    uint64_t size_min;
    uint64_t size_max;
    uint64_t uid;
    uint64_t gid;
    int64_t  mtime_min;         /**< epoch seconds. */
    int64_t  mtime_max;
    int64_t  ctime_min;
    int64_t  ctime_max;
    uint8_t  type;              /**< MDS_FTYPE_*, or 0 for any type. */
    bool     has_size_min;
    bool     has_size_max;
    bool     has_uid;
    bool     has_gid;
    bool     has_mtime_min;
    bool     has_mtime_max;
    bool     has_ctime_min;
    bool     has_ctime_max;
};

/**
 * Full table scan over mds_inodes with optional server-side predicates.
 *
 * @param handle  Shim handle.
 * @param filter  Predicates to push down; NULL returns every row.
 * @param cb      Per-row callback (required).
 * @param ctx     Opaque context passed to @p cb.
 * @return 0 on success (including an early stop requested by @p cb);
 *         -1 on a caller/API error.
 */
int rondb_shim_inode_scan(void *handle,
                          const struct rondb_inode_scan_filter *filter,
                          rondb_inode_scan_cb cb, void *ctx);

/**
 * Per-match callback for rondb_shim_dirent_scan_name.
 *
 * @p name points into the NDB result buffer and is NOT NUL-terminated;
 * it is valid only for the duration of the call and must be copied by
 * callers that need to retain it.  @p name_len is its exact length.
 *
 * Return 0 to continue the scan, non-zero to stop it early.
 */
typedef int (*rondb_dirent_scan_cb)(uint64_t parent_fileid,
                                    uint64_t child_fileid,
                                    uint8_t child_type,
                                    const char *name,
                                    uint32_t name_len,
                                    void *ctx);

/**
 * Full table scan over mds_dirents, optionally narrowed by entry name.
 *
 * @p like_pattern is an optional SQL LIKE pattern used purely as a
 * data-node-side pre-filter to cut wire traffic.  It MUST be a superset
 * of the caller's intended match set: the pattern is advisory, and the
 * caller remains responsible for exact name matching on the rows it
 * receives.  Pass NULL to stream every dirent.
 *
 * @return 0 on success (including an early stop requested by @p cb);
 *         -1 on a caller/API error.
 */
int rondb_shim_dirent_scan_name(void *handle,
                                const char *like_pattern,
                                rondb_dirent_scan_cb cb, void *ctx);

/** Catalogue-handle wrapper around rondb_shim_inode_scan.
 *  Returns MDS_ERR_NOSUPPORT when @p cat is not RonDB-backed. */
enum mds_status catalogue_rondb_inode_scan(
    struct mds_catalogue *cat,
    const struct rondb_inode_scan_filter *filter,
    rondb_inode_scan_cb cb, void *ctx);

/** Catalogue-handle wrapper around rondb_shim_dirent_scan_name.
 *  Returns MDS_ERR_NOSUPPORT when @p cat is not RonDB-backed. */
enum mds_status catalogue_rondb_dirent_scan_name(
    struct mds_catalogue *cat,
    const char *like_pattern,
    rondb_dirent_scan_cb cb, void *ctx);

#endif /* CATALOGUE_RONDB_H */
