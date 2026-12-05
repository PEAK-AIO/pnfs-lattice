/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * proxy_io.h -- Non-pNFS client proxy I/O API.
 *
 * Provides stripe-aware READ and mirror-aware WRITE through the MDS
 * for clients that do not support pNFS (no LAYOUTGET).  The MDS
 * forwards I/O to DS data files via its private NFS mounts (or any
 * local mount path in testing).
 *
 * See docs/architecture.md S14 for design overview.
 */

#ifndef PROXY_IO_H
#define PROXY_IO_H

#include <stdint.h>
#include <stdbool.h>
#include <sys/types.h>   /* uid_t, gid_t */

#include "pnfs_mds.h"

/* Forward declarations. */
struct mds_catalogue;

/* Maximum number of DS mount registrations. */
#define MDS_PROXY_MAX_DS 256

/* Opaque proxy context. */
struct mds_proxy_ctx;

/* -----------------------------------------------------------------------
 * Context lifecycle
 * ----------------------------------------------------------------------- */

/**
 * Create a proxy I/O context.
 *
 * @param out  Receives the new context.  Caller owns it.
 * @return MDS_OK on success, MDS_ERR_NOMEM on allocation failure.
 */
enum mds_status mds_proxy_ctx_create(struct mds_proxy_ctx **out);

/**
 * Destroy a proxy I/O context and free all resources.
 *
 * @param ctx  Context from mds_proxy_ctx_create().  NULL is tolerated.
 */
void mds_proxy_ctx_destroy(struct mds_proxy_ctx *ctx);

/* -----------------------------------------------------------------------
 * DS mount registration
 * ----------------------------------------------------------------------- */

/**
 * Register a DS mount path for proxy I/O.
 *
 * The proxy uses this mapping to locate DS data files on the local
 * filesystem.  Data files are expected at: {mount_path}/data/{fileid}_{stripe}_{mirror}
 *
 * @param ctx        Proxy context.
 * @param ds_id      Data server ID (must match ds_registry / stripe_map).
 * @param mount_path Local path where the DS export is mounted.
 * @return MDS_OK, MDS_ERR_INVAL (ds_id too large), MDS_ERR_NOSPC (table full).
 */
enum mds_status mds_proxy_mount_set(struct mds_proxy_ctx *ctx,
                                    uint32_t ds_id,
                                    const char *mount_path);
/**
 * Store DS network info for NFS3 RPC file handle capture.
 *
 * Called after mds_proxy_mount_set() to associate the DS's
 * host/port/export with its ds_id.  Used by
 * mds_proxy_ensure_ds_file_fh() to obtain server FHs via
 * direct NFS3 MOUNT + LOOKUP RPCs (bypassing proxy mounts).
 */
void mds_proxy_mount_set_ds_info(struct mds_proxy_ctx *ctx,
                                 uint32_t ds_id,
                                 const char *host,
                                 uint16_t nfs_port,
                                 const char *export_path);

/**
 * Select DS file-handle validation for the FH-capture fast path.
 *
 * RFC 8435 §2.1 treats DS filehandles as opaque, so the default
 * (knfsd_strict = false, set at context creation) accepts any
 * server FH that passes the structural VFS-wrapper checks --
 * required for NetApp ONTAP and other non-Linux data servers.
 * Enabling knfsd_strict additionally requires the first FH byte to
 * be the Linux-knfsd version byte (0x01): the historical behaviour,
 * useful only as an extra guard on all-knfsd deployments.
 *
 * @param ctx           Proxy context.  NULL is tolerated (no-op).
 * @param knfsd_strict  true = require the knfsd 0x01 version byte.
 */
void mds_proxy_set_fh_knfsd_strict(struct mds_proxy_ctx *ctx,
                                   bool knfsd_strict);

/**
 * Parse a VFS file_handle payload from an NFS mount and extract the
 * embedded opaque server FH.
 *
 * The payload must be exactly the Linux NFS client's export handle for a
 * regular file: a whole number of 32-bit words between 16 and 128 bytes,
 * a handle type equal to its length in words (as the kernel's own
 * decoder requires), the S_IFREG inode type, and an embedded server FH
 * size (1..@a fh_cap) that accounts for the full length.  The server FH
 * bytes themselves are opaque (knfsd, NetApp ONTAP and any other server).
 *
 * Exposed for unit testing; production callers go through
 * mds_proxy_ensure_ds_file_fh().
 *
 * @param f_handle      Raw f_handle bytes from name_to_handle_at().
 * @param handle_bytes  Length of @a f_handle.
 * @param handle_type   VFS handle type from name_to_handle_at().
 * @param knfsd_strict  Require the knfsd 0x01 first FH byte.
 * @param fh_out        Receives the server FH bytes.
 * @param fh_cap        Capacity of @a fh_out.
 * @param fh_len        Receives the server FH length.
 * @return 0 on success, -1 on validation failure (nothing written).
 */
int mds_proxy_extract_server_fh(const uint8_t *f_handle,
                                uint32_t handle_bytes,
                                int handle_type,
                                bool knfsd_strict,
                                uint8_t *fh_out, uint32_t fh_cap,
                                uint32_t *fh_len);

/**
 * @brief Clear (unregister) the mount entry for a given DS.
 *
 * After this call, proxy I/O will no longer route to ds_id.
 *
 * @param ctx    Proxy context.
 * @param ds_id  Data server to unmap.
 */
void mds_proxy_mount_clear(struct mds_proxy_ctx *ctx, uint32_t ds_id);


/**
 * Check whether a DS has a registered mount in the proxy context.
 *
 * @param ctx    Proxy context.
 * @param ds_id  Data server ID.
 * @return true if mounted, false otherwise.
 */
bool mds_proxy_is_mounted(const struct mds_proxy_ctx *ctx, uint32_t ds_id);


struct mds_catalogue;

/**
 * The stripe map the proxy I/O paths address a file by: the catalogue
 * row when the file has one, else the one-entry map synthesised from
 * an inline single-stripe inode (MDS_IFLAG_INLINE_STRIPE, whose DS
 * entry lives on the inode row).  Same contract as
 * mds_cat_stripe_map_get(): the caller frees @p entries with free();
 * MDS_ERR_NOTFOUND when the file has neither.
 */
enum mds_status mds_proxy_stripe_map_get(struct mds_catalogue *cat,
                                         uint64_t fileid,
                                         uint32_t *stripe_count,
                                         uint64_t *stripe_unit,
                                         uint32_t *mirror_count,
                                         struct mds_ds_map_entry **entries);

/* -----------------------------------------------------------------------
 * Proxy READ / WRITE
 * ----------------------------------------------------------------------- */

/**
 * Proxy READ: read file data via DS mount.
 *
 * Looks up the stripe_map for @fileid, computes which stripe holds
 * the requested offset, opens the DS data file, and reads via pread().
 *
 * Reads may span stripe-unit boundaries; the proxy routes each logical
 * stripe unit to its mapped DS entry.
 *
 * @param ctx         Proxy context with DS mounts registered.
 * @param cat         Catalogue handle (for stripe_map lookup).
 * @param fileid      File to read from.
 * @param logical_size Authoritative logical inode size.
 * @param offset      Byte offset into the logical file.
 * @param count       Maximum bytes to read.
 * @param buf         Output buffer (must hold @count bytes).
 * @param bytes_read  Receives actual bytes read.
 * @param eof         Receives true if read reached logical EOF.
 *
 * The proxy clamps the request to @p logical_size.  A short successful DS
 * read is an in-range sparse hole: the unread part of that stripe unit is
 * zero-filled and proxying continues through later stripe units.
 * @return MDS_OK on success (including partial/eof reads),
 *         MDS_ERR_NOTFOUND (no stripe_map),
 *         MDS_ERR_IO (DS file open/read failure).
 */
enum mds_status mds_proxy_read(const struct mds_proxy_ctx *ctx,
                               struct mds_catalogue *cat,
                               uint64_t fileid,
                               uint64_t logical_size,
                               uint64_t offset,
                               uint32_t count,
                               void *buf,
                               uint32_t *bytes_read,
                               bool *eof);

/**
 * Proxy WRITE: write file data to DS mount(s).
 *
 * Looks up the stripe_map for @fileid, computes which stripe holds
 * the requested offset, opens the DS data file for **each mirror**
 * of that stripe, and writes via pwrite().
 *
 * Single-stripe-unit writes only.
 *
 * @param ctx            Proxy context with DS mounts registered.
 * @param cat            Catalogue handle (for stripe_map lookup).
 * @param fileid         File to write to.
 * @param offset         Byte offset into the logical file.
 * @param data           Data to write.
 * @param data_len       Number of bytes to write.
 * @param bytes_written  Receives actual bytes written.
 * @return MDS_OK on success,
 *         MDS_ERR_NOTFOUND (no stripe_map),
 *         MDS_ERR_IO (DS file open/write failure).
 */
enum mds_status mds_proxy_write(const struct mds_proxy_ctx *ctx,
                                struct mds_catalogue *cat,
                                uint64_t fileid,
                                uint64_t offset,
                                const void *data,
                                uint32_t data_len,
                                uint32_t *bytes_written);

/**
 * Ensure a DS data file exists (create if absent).
 *
 * Used by the MDS when creating stripe_map entries so that proxy I/O
 * has a backing file to read/write.  Creates intermediate "data/"
 * directory if needed.
 *
 * @param ctx      Proxy context.
 * @param ds_id    Data server ID.
 * @param fileid   Logical file ID.
 * @param stripe   Stripe index.
 * @param mirror   Mirror index.
 * @return MDS_OK, MDS_ERR_NOTFOUND (ds_id not mounted), MDS_ERR_IO.
 */
enum mds_status mds_proxy_ensure_ds_file(const struct mds_proxy_ctx *ctx,
                                         uint32_t ds_id,
                                         uint64_t fileid,
                                         uint32_t stripe,
                                         uint32_t mirror);

/**
 * Unlink a DS data file via the local NFS3 mount.
 *
 * Used by the GC worker (ds_gc) to reclaim DS-side bytes after a
 * client REMOVE has dropped the catalogue inode.  Treats ENOENT as
 * success (idempotent: a previous attempt may already have unlinked
 * the file, or the DS may have been wiped by an operator).
 *
 * @param ctx          Proxy context.
 * @param ds_id        Data server ID.
 * @param fileid       Logical file ID.
 * @param stripe       Stripe index.
 * @param mirror       Mirror index.
 * @param[out] existed Optional.  When non-NULL, set to true when the
 *                     file was actually present and unlinked, false
 *                     when it was already gone (ENOENT).  Lets the
 *                     GC worker short-circuit its (s, m) sweep once
 *                     it has walked off the end of the layout, so a
 *                     1x1 file does not pay the full 64-unlink probe
 *                     cost.
 * @return MDS_OK on success or ENOENT,
 *         MDS_ERR_NOTFOUND if the DS is not mounted on the MDS,
 *         MDS_ERR_IO on any other unlink failure (transient,
 *         worker should retry).
 */
enum mds_status mds_proxy_unlink_ds_file(const struct mds_proxy_ctx *ctx,
                                         uint32_t ds_id,
                                         uint64_t fileid,
                                         uint32_t stripe,
                                         uint32_t mirror,
                                         bool *existed);

/**
 * Ensure DS data file exists and return its NFS file handle.
 *
 * Primary: creates the file via local NFS mount, then uses
 * name_to_handle_at() syscall to extract the server FH (~0.01ms).
 * Fallback: NFS3 MOUNT + LOOKUP RPC to the DS on a new TCP connection
 * when the syscall path fails (DS not mounted, or a handle that is not
 * in the NFS client format).  Outcomes are counted in
 * g_branch_metrics.ds_fh_capture_{syscall,rpc,failed}.
 */
enum mds_status mds_proxy_ensure_ds_file_fh(
    const struct mds_proxy_ctx *ctx,
    uint32_t ds_id, uint64_t fileid,
    uint32_t stripe, uint32_t mirror,
    uint8_t *fh_out, uint32_t *fh_len);

/**
 * Return the NFS file handle of an existing DS data file.
 *
 * Uses name_to_handle_at() on the local NFS mount only: it never creates
 * the file and never falls back to an NFS3 RPC.  Used to check that a
 * DS still holds the files a pre-creation pool row refers to.
 *
 * @param ctx       Proxy context.
 * @param ds_id     Data server ID.
 * @param fileid    MDS file ID.
 * @param stripe    Stripe index.
 * @param mirror    Mirror index.
 * @param fh_out    Receives the server FH bytes.
 * @param fh_len    In: capacity of @a fh_out (> 0).  Out: FH length.
 * @return MDS_OK; MDS_ERR_NOTFOUND if the DS is not mounted or the file
 *         does not exist; MDS_ERR_NOSUPPORT if the handle is not in the
 *         NFS client format (cannot be checked); MDS_ERR_IO otherwise;
 *         MDS_ERR_INVAL on bad arguments.
 *
 * Thread safety: safe; reads only immutable context state.
 */
enum mds_status mds_proxy_ds_file_fh_lookup(
    const struct mds_proxy_ctx *ctx,
    uint32_t ds_id, uint64_t fileid,
    uint32_t stripe, uint32_t mirror,
    uint8_t *fh_out, uint32_t *fh_len);

/**
 * Ensure + FH-capture a whole batch of (stripe, mirror) DS files in
 * parallel.
 *
 * For every slot i in [0, n): slot geometry is stripe = i %
 * stripe_count, mirror = i / stripe_count, target DS =
 * entries[i].ds_id (set by the caller's placement step).  On return,
 * every slot that captured has entries[i].nfs_fh / nfs_fh_len filled;
 * slots that failed keep nfs_fh_len == 0 so the caller can apply its
 * own fallback (synthetic FH) or rollback policy per slot.
 *
 * Concurrency: fan-out is a bounded fork-join.  Up to
 * MDS_PROXY_FH_CAPTURE_THREADS threads (including the calling thread)
 * pull slot indices from a shared atomic cursor and each writes ONLY
 * its own entries[i] slot; all threads are joined before return, so
 * no capture outlives the call and the caller observes fully-written
 * entries.  mds_proxy_ensure_ds_file_fh is safe to call concurrently:
 * it reads only immutable ctx state (mounts registered at startup)
 * and per-call locals, and its NFS3 RPC fallback path serialises its
 * one process-global directory-FH cache internally -- the enterprise
 * prealloc refill rings already invoke it from multiple threads.
 * Thread spawn failure degrades gracefully: remaining slots are
 * captured on the calling thread (correctness never depends on the
 * fan-out).
 *
 * @param ctx           Proxy context (must be non-NULL).
 * @param fileid        Logical file ID shared by every slot.
 * @param stripe_count  Stripes per mirror row (>= 1).
 * @param entries       Slot array [n]; ds_id in, nfs_fh(_len) out.
 * @param n             Slot count (stripe_count * mirror_count).
 * @return Number of slots that FAILED capture (0 = all captured).
 */
uint32_t mds_proxy_ensure_ds_file_fh_batch(
    const struct mds_proxy_ctx *ctx,
    uint64_t fileid,
    uint32_t stripe_count,
    struct mds_ds_map_entry *entries,
    uint32_t n);


/**
 * Write data directly to a DS file (no stripe-map lookup).
 *
 * Used during inline-to-DS promotion where the stripe map does not
 * yet exist in the catalogue, by the dynamic striping engine and by
 * the object-length sentinels.  Opens, writes and closes the file: on
 * a kernel NFS mount the close writes the data back and commits it,
 * so MDS_OK means the bytes are on the data server.
 *
 * @return MDS_OK, MDS_ERR_NOTFOUND (ds_id not mounted), MDS_ERR_IO
 *         (open, short write, or a close that reported a writeback
 *         error).
 */
enum mds_status mds_proxy_write_direct(const struct mds_proxy_ctx *ctx,
                                        uint32_t ds_id,
                                        uint64_t fileid,
                                        uint32_t stripe,
                                        uint32_t mirror,
                                        uint64_t offset,
                                        const void *data,
                                        uint32_t data_len);

/* -----------------------------------------------------------------------
 * Per-file flush and fd drop
 *
 * The proxy READ/WRITE paths keep the DS backing files open in an fd
 * cache.  On a kernel NFS mount of the DS a pwrite() through such an fd
 * lands in THIS host's page cache: the data reaches the data server
 * when the NFS client writes it back (fsync, close, or its own timer),
 * and a read of the same object through a cached fd on ANOTHER head
 * is served from that head's page cache until its attribute cache
 * revalidates (nfs(5) actimeo; close-to-open on a fresh open()).
 * ----------------------------------------------------------------------- */

/**
 * Make the bytes written through this context's cached write fds of
 * @p fileid durable: fsync each of them, which writes the pages back
 * and COMMITs them on the data server.  A DS file the cache has
 * already closed needs no work: the NFS client writes back and commits
 * on close.  Serves WRITE with DATA_SYNC4/FILE_SYNC4 and COMMIT; a
 * reader on another head that opens the file after this returns sees
 * the data.  Covers the writes acknowledged before the call.
 *
 * @return MDS_OK (nothing cached counts as success), MDS_ERR_INVAL,
 *         MDS_ERR_NOMEM, MDS_ERR_IO when an fsync failed (every cached
 *         fd is still tried; a failed one is dropped so the next write
 *         reopens the file).
 *
 * Thread safety: safe with concurrent proxy I/O on the file; the fds
 * are pinned across the fsync and never closed under an I/O in flight.
 */
enum mds_status mds_proxy_flush_fileid(struct mds_proxy_ctx *ctx,
                                       uint64_t fileid);

/** Which cached fds of a file mds_proxy_fd_cache_drop_file() drops. */
enum mds_proxy_drop_mode {
    MDS_PROXY_DROP_READ_FDS = 0,  /**< O_RDONLY entries only. */
    MDS_PROXY_DROP_ALL_FDS  = 1,  /**< Read and write entries. */
};

/**
 * Drop the cached fds of @p fileid selected by @p modes so the next
 * proxy I/O reopens the DS backing files.  On a kernel NFS mount the
 * reopen is a close-to-open revalidation: the NFS client fetches the
 * file's attributes and discards the pages the data server has since
 * changed, so a read on this head sees what another head wrote and
 * committed.  Closing a write fd writes its data back and commits it.
 * OPEN drops the read fds; the last CLOSE on a head drops all.
 *
 * An fd pinned by an I/O in flight closes when that I/O releases it.
 * NULL-safe.
 */
void mds_proxy_fd_cache_drop_file(struct mds_proxy_ctx *ctx, uint64_t fileid,
                                  enum mds_proxy_drop_mode modes);

/**
 * Read data directly from a DS file (no stripe-map lookup).
 *
 * Symmetric with mds_proxy_write_direct().  Offset is DS-file-local.
 *
 * @param bytes_read  Receives actual bytes read.
 * @param eof         Receives true if read reached end of file.
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_IO.
 */
enum mds_status mds_proxy_read_direct(const struct mds_proxy_ctx *ctx,
                                       uint32_t ds_id,
                                       uint64_t fileid,
                                       uint32_t stripe,
                                       uint32_t mirror,
                                       uint64_t offset,
                                       void *buf,
                                       uint32_t count,
                                       uint32_t *bytes_read,
                                       bool *eof);

/**
 * Seek on a DS file directly (no stripe-map lookup).
 *
 * @param what        0 = SEEK_DATA, 1 = SEEK_HOLE.
 * @param out_offset  Receives the found offset (DS-file-local).
 * @param eof         Receives true if beyond file end.
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_IO.
 */
enum mds_status mds_proxy_seek_direct(const struct mds_proxy_ctx *ctx,
                                       uint32_t ds_id,
                                       uint64_t fileid,
                                       uint32_t stripe,
                                       uint32_t mirror,
                                       uint64_t offset,
                                       uint32_t what,
                                       uint64_t *out_offset,
                                       bool *eof);

/**
 * Server-side copy between two DS files using copy_file_range().
 *
 * If both DS mounts are NFSv4.2, the kernel NFS client may perform
 * the copy entirely on the server side (inter-server COPY or intra-
 * server reflink).  Falls back to kernel-mediated read+write if
 * server-side copy is not supported.
 *
 * @param ctx           Proxy context.
 * @param src_ds_id     Source data server ID.
 * @param dst_ds_id     Destination data server ID.
 * @param fileid        Logical file ID.
 * @param stripe        Stripe index.
 * @param mirror        Mirror index.
 * @param size          Number of bytes to copy.
 * @param bytes_copied  Receives actual bytes copied.
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_IO.
 */
enum mds_status mds_proxy_copy_direct(const struct mds_proxy_ctx *ctx,
                                      uint32_t src_ds_id,
                                      uint32_t dst_ds_id,
                                      uint64_t fileid,
                                      uint32_t stripe,
                                      uint32_t mirror,
                                      uint64_t size,
                                      uint64_t *bytes_copied);

/**
 * Truncate a DS data file to zero length.
 *
 * Used before resilver copy to clear stale data from a prior
 * failed run or recovered DS.
 *
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_IO.
 */
enum mds_status mds_proxy_truncate_ds_file(const struct mds_proxy_ctx *ctx,
                                            uint32_t ds_id,
                                            uint64_t fileid,
                                            uint32_t stripe,
                                            uint32_t mirror);

/* -----------------------------------------------------------------------
 * Dynamic striping helpers (dyn_stripe.c).  See the definitions for
 * the status contract of each.
 * ----------------------------------------------------------------------- */

/** Exclusive create (O_EXCL) of a DS data file plus server FH capture.
 *  MDS_ERR_EXISTS when the name is taken (nothing created).
 *  @param fh_len In: capacity of fh_out (> 0).  Out: handle length. */
enum mds_status mds_proxy_create_ds_file_excl_fh(
    const struct mds_proxy_ctx *ctx,
    uint32_t ds_id, uint64_t fileid,
    uint32_t stripe, uint32_t mirror,
    uint8_t *fh_out, uint32_t *fh_len);

/** Hard-link a DS data file under a second name on the same DS.
 *  MDS_ERR_EXISTS when the new name is taken, MDS_ERR_NOSUPPORT when
 *  the DS refuses links. */
enum mds_status mds_proxy_link_ds_file(const struct mds_proxy_ctx *ctx,
                                       uint32_t ds_id,
                                       uint64_t src_fileid, uint32_t src_stripe,
                                       uint32_t src_mirror,
                                       uint64_t dst_fileid, uint32_t dst_stripe,
                                       uint32_t dst_mirror);

/**
 * Make a DS data file at least @p length bytes long without writing a
 * byte: fallocate(2) with mode 0 over the last byte of that length,
 * which allocates (as zeros) only what is not there and extends the
 * end when the file is shorter; bytes already in the file are never
 * touched, and a longer file keeps its length.  Lets the dynamic
 * striping engine size an object where a sentinel byte may not be
 * written (dyn_stripe.c), when the DS mount offers it: NFSv4.2
 * (ALLOCATE) and local file systems do, NFSv3 and NFSv4.0/4.1 mounts
 * answer MDS_ERR_NOSUPPORT and the caller does without.
 *
 * @return MDS_OK; MDS_ERR_NOSUPPORT when the mount cannot allocate;
 *         MDS_ERR_NOTFOUND when the DS is not mounted or the file is
 *         not there; MDS_ERR_NOSPC; MDS_ERR_IO (open, allocate, or a
 *         close that reported a writeback error); MDS_ERR_INVAL for
 *         a length above INT64_MAX.
 */
enum mds_status mds_proxy_extend_ds_file(const struct mds_proxy_ctx *ctx,
                                         uint32_t ds_id,
                                         uint64_t fileid,
                                         uint32_t stripe,
                                         uint32_t mirror,
                                         uint64_t length);

/** Set a DS data file to exactly @p length bytes (grow = sparse tail). */
enum mds_status mds_proxy_truncate_ds_file_to(const struct mds_proxy_ctx *ctx,
                                              uint32_t ds_id,
                                              uint64_t fileid,
                                              uint32_t stripe,
                                              uint32_t mirror,
                                              uint64_t length);

/** Length of a DS data file as the data server reports it now (one
 *  GETATTR: statx with AT_STATX_FORCE_SYNC through the mount, not the
 *  mount's attribute cache).  MDS_ERR_NOTFOUND when the DS is not
 *  mounted here or the object does not exist, MDS_ERR_IO otherwise. */
enum mds_status mds_proxy_ds_file_length(const struct mds_proxy_ctx *ctx,
                                         uint32_t ds_id,
                                         uint64_t fileid,
                                         uint32_t stripe,
                                         uint32_t mirror,
                                         uint64_t *length);

/** Copy the registered mount path of @p ds_id into @p buf (NUL
 *  terminated).  MDS_ERR_NOTFOUND when the DS is not mounted here,
 *  MDS_ERR_INVAL when @p buf is too small. */
enum mds_status mds_proxy_mount_path(const struct mds_proxy_ctx *ctx,
                                     uint32_t ds_id, char *buf, size_t cap);

/* -----------------------------------------------------------------------
 * NFSv4.2 proxy operations
 * ----------------------------------------------------------------------- */

/**
 * Proxy ALLOCATE: preallocate space on the DS data file.
 *
 * Calls posix_fallocate() on the DS file covering the given logical
 * file region.
 *
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_IO, MDS_ERR_NOSPC.
 */
enum mds_status mds_proxy_allocate(const struct mds_proxy_ctx *ctx,
                                   struct mds_catalogue *cat,
                                   uint64_t fileid,
                                   uint64_t offset,
                                   uint64_t length);

/**
 * Proxy DEALLOCATE: punch a hole in the DS data file.
 *
 * Calls fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE) on the
 * DS file.
 *
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_IO.
 */
enum mds_status mds_proxy_deallocate(const struct mds_proxy_ctx *ctx,
                                     struct mds_catalogue *cat,
                                     uint64_t fileid,
                                     uint64_t offset,
                                     uint64_t length);

/**
 * Proxy SEEK: find next DATA or HOLE boundary on the DS file.
 *
 * @param logical_size Authoritative logical inode size.
 * @param what       0 = SEEK_DATA, 1 = SEEK_HOLE.
 * @param out_offset Receives the found offset.
 * @param eof        Receives true if beyond file end.
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_IO.
 */
enum mds_status mds_proxy_seek(const struct mds_proxy_ctx *ctx,
                               struct mds_catalogue *cat,
                               uint64_t fileid,
                               uint64_t logical_size,
                               uint64_t offset,
                               uint32_t what,
                               uint64_t *out_offset,
                               bool *eof);

/**
 * Proxy COPY: copy data between two files via DS mounts.
 *
 * Reads from src_fileid at src_offset, writes to dst_fileid at
 * dst_offset, up to @count bytes.  Operates in chunks.
 *
 * @param bytes_copied  Receives total bytes actually copied.
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_IO.
 */
/**
 * Flush this host's NFS writeback for every DS backing file of
 * @p fileid (fsync through the proxy's DS mounts).  Required before
 * advertising the file's proxy-written bytes as durable/visible to
 * pNFS clients that read DS-direct (e.g. COPY's FILE_SYNC4 reply).
 *
 * @return MDS_OK, MDS_ERR_NOTFOUND when the stripe map or a DS mount
 *         is missing, MDS_ERR_IO on fsync failure.
 */
enum mds_status mds_proxy_flush_file(const struct mds_proxy_ctx *ctx,
                                     struct mds_catalogue *cat,
                                     uint64_t fileid);

enum mds_status mds_proxy_copy_data(const struct mds_proxy_ctx *ctx,
                                    struct mds_catalogue *cat,
                                    uint64_t src_fileid,
                                    uint64_t src_offset,
                                    uint64_t dst_fileid,
                                    uint64_t dst_offset,
                                    uint64_t count,
                                    uint64_t *bytes_copied);

/**
 * Proxy WRITE_SAME: write a repeating pattern to the DS file.
 *
 * Writes @pattern of @pattern_len bytes repeatedly to fill the
 * range [offset, offset+length) on the DS data file.
 *
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_IO.
 */
enum mds_status mds_proxy_write_same(const struct mds_proxy_ctx *ctx,
                                     struct mds_catalogue *cat,
                                     uint64_t fileid,
                                     uint64_t offset,
                                     uint64_t length,
                                     const void *pattern,
                                     uint32_t pattern_len);

/**
 * Proxy CLONE: clone file data range between DS files.
 *
 * Attempts ioctl(FICLONERANGE) for reflink; falls back to
 * read+write copy if not supported.
 *
 * @return MDS_OK, MDS_ERR_NOTFOUND, MDS_ERR_IO.
 */
enum mds_status mds_proxy_clone_range(struct mds_proxy_ctx *ctx,
                                      struct mds_catalogue *cat,
                                      uint64_t src_fileid,
                                      uint64_t src_offset,
                                      uint64_t dst_fileid,
                                      uint64_t dst_offset,
                                      uint64_t count);

/**
 * Set DS file ownership to synthetic uid/gid per RFC 8435 S2.2.1.
 *
 * Derives uid/gid from HMAC(secret, fileid||stripe||mirror) and
 * calls chown() on the DS data file.  Required for the loosely
 * coupled model so that the client's ffl_user/ffl_group credentials
 * pass the DS's permission check.
 *
 * @param ctx        Proxy context.
 * @param ds_id      Data server ID.
 * @param fileid     MDS file ID.
 * @param stripe     Stripe index.
 * @param mirror     Mirror index.
 * @param secret     DS secret key (32 bytes).
 * @param secret_len Length of secret.
 * @return MDS_OK on success.
 */
/** RFC 8435 S14: Fence client by chowning DS file to neutral uid. */
enum mds_status mds_proxy_fence_ds_file(const struct mds_proxy_ctx *ctx,
                                         uint32_t ds_id, uint64_t fileid,
                                         uint32_t stripe, uint32_t mirror);

enum mds_status mds_proxy_set_ds_owner(const struct mds_proxy_ctx *ctx,
                                        uint32_t ds_id, uint64_t fileid,
                                        uint32_t stripe, uint32_t mirror,
                                        const uint8_t *secret,
                                        uint32_t secret_len);

/**
 * Set DS file ownership to an explicit uid/gid.
 *
 * Loosely coupled, no-secret variant of mds_proxy_set_ds_owner(): the
 * caller passes the uid/gid that the next layout will advertise in
 * ffl_user / ffl_group, and this helper chowns the backing DS file to
 * match so the DS's AUTH_SYS permission check succeeds.  Invoked from
 * the LAYOUTGET grant path right before mirror entries are populated.
 *
 * @return MDS_OK, MDS_ERR_NOTFOUND (ds_id not mounted), MDS_ERR_IO.
 */
enum mds_status mds_proxy_set_ds_owner_explicit(
    const struct mds_proxy_ctx *ctx,
    uint32_t ds_id, uint64_t fileid,
    uint32_t stripe, uint32_t mirror,
    uid_t uid, gid_t gid);

#endif /* PROXY_IO_H */
