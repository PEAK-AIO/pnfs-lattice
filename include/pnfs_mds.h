/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * pnfs_mds.h -- Top-level header for the pNFS MDS project.
 */

#ifndef PNFS_MDS_H
#define PNFS_MDS_H

/* NFS authentication mode. */
enum nfs_auth_mode {
    NFS_AUTH_MODE_SYS   = 0,
    NFS_AUTH_MODE_KRB5  = 1,
    NFS_AUTH_MODE_KRB5I = 2,
    NFS_AUTH_MODE_KRB5P = 3,
};

/* -----------------------------------------------------------------------
 * Toolchain gate -- GCC >= 11.1 is mandatory.
 *
 * GCC 11.x ships with Rocky/RHEL 9, GCC 14.x with Rocky/RHEL 10.
 * The gate was lowered to 11.1 to cover both Rocky 9 and 10.
 * GCC 12, 14, and 15 are fully supported.
 * ----------------------------------------------------------------------- */
#if defined(__GNUC__) && !defined(__clang__)
# define PNFS_GCC_VERSION (__GNUC__ * 10000 + __GNUC_MINOR__ * 100)
# if PNFS_GCC_VERSION < 110100
_Static_assert(0, "pnfs-mds requires GCC >= 11.1 -- see docs/architecture.md section 20");
# endif
#elif !defined(__clang__)
# error "pnfs-mds requires GCC >= 11.1"
#endif

#include <stdint.h>
#include <stdbool.h>
#include <pthread.h>
#include <time.h>
#include <stdio.h>
/* Component-based leveled logging interface: enum log_level,
 * enum log_component, the mds_log* prototypes, and the MDS_LOG_*
 * macros.  Implementation lives in src/common/log.c. */
#include "mds_log.h"

/* -----------------------------------------------------------------------
 * Version
 * ----------------------------------------------------------------------- */
#define PNFS_MDS_VERSION_MAJOR 0
#define PNFS_MDS_VERSION_MINOR 1
#define PNFS_MDS_VERSION_PATCH 0

#define TO_STR(x) #x
#define VERSION(maj, min, patch) TO_STR(maj) "." TO_STR(min) "." TO_STR(patch)

/* A build-time -DPNFS_MDS_VERSION="..." (set by the deb/rpm packaging from
 * PNFS_MDS_VERSION_OVERRIDE) takes precedence over this default; the #ifndef
 * guard avoids a macro redefinition that -Werror would reject. */
#ifndef PNFS_MDS_VERSION
#define PNFS_MDS_VERSION VERSION(PNFS_MDS_VERSION_MAJOR, \
                                 PNFS_MDS_VERSION_MINOR, \
                                 PNFS_MDS_VERSION_PATCH)
#endif

/* Short git commit the build was cut from.  A build-time
 * -DPNFS_MDS_GIT_COMMIT="..." (set by CMake from `git rev-parse`, or by the
 * deb/rpm packaging via PNFS_MDS_GIT_COMMIT_OVERRIDE) wins over this default. */
#ifndef PNFS_MDS_GIT_COMMIT
#define PNFS_MDS_GIT_COMMIT "unknown"
#endif

/**
 * Wire compatibility version -- bumped only on breaking wire/replication/RPC
 * changes.  Used as the promotion/demotion gate during rolling upgrades.
 */
#define PNFS_MDS_WIRE_COMPAT_VERSION  1

/* -----------------------------------------------------------------------
 * Limits
 * ----------------------------------------------------------------------- */
#define MDS_MAX_NODES       128  /* Supports up to 128 MDS nodes */
#define MDS_MAX_DS_NODES    256
#define MDS_MAX_MIRRORS     4
/* Wide-stripe ceiling for HPC N-to-1 workloads (Phase A of
 * docs/hpc-nto1-plan.md).  The catalogue and stripe-map paths must
 * support up to MDS_MAX_STRIPES stripes per file; practical defaults
 * stay much lower (cfg.hpc_max_stripe_count, default 128).  LAYOUTGET
 * and durable layout-state DS arrays are heap-backed and bounded by
 * MDS_MAX_STRIPES * MDS_MAX_MIRRORS. */
#define MDS_MAX_STRIPES     1024
/* Stripe unit.  The flex-files wire format carries 64 bits
 * (ffl_stripe_unit) and every file offset is 64-bit, so the unit is a
 * uint64_t from the configuration down to the data-server object
 * (fixed-width maps, the dynamic striping geometry word and DSR1 record,
 * LAYOUTGET, proxy I/O).  stripe_unit_max_bytes caps what a head hands
 * out in a layout of more than one stripe: its default is 2 GiB, above
 * which a Linux client without the 64-bit flex-files fix (mainline
 * 0cc1191538b1) divides by the low 32 bits of the unit, and its ceiling
 * is the build limit below.  Formats that stay 32-bit (the inline
 * single-stripe inode entry, the pre-creation pool, FDB/DAOS values,
 * migration, the catalogue image, the files layout) refuse a wider unit
 * instead of truncating it. */
#define MDS_STRIPE_UNIT_MAX_DEFAULT (1ULL << 31)
#define MDS_STRIPE_UNIT_MAX_LIMIT   (1ULL << 40)
#define MDS_MAX_PATH        4096
#define MDS_MAX_NAME        255
#define MDS_NFS_FH_MAX      128

/* Extended attribute limits */
#define MDS_XATTR_NAME_MAX       255
#define MDS_XATTR_VAL_MAX        65536   /* 64 KiB */
#define MDS_XATTR_PER_FILE_MAX   1024

/* Inline data limit (small file acceleration) */
#define MDS_INLINE_DATA_MAX      65536   /* 64 KiB max inline file size */

/* DS info field limits */
#define MDS_DS_ADDR_MAX     256
#define MDS_DS_HOST_MAX     256
#define MDS_DS_EXPORT_MAX   256

/* Schema version (bump on incompatible DB changes).
 * v2 -> v3 (Phase A of docs/hpc-nto1-plan.md): MDS_MAX_STRIPES bumped
 * from 16 to 1024 and MDS_IFLAG_HPC_SHARED added.  No on-disk row
 * format change -- stripe maps already serialise stripe_count as a
 * uint32 -- but bump the version anyway so backups produced by older
 * MDSes can be flagged. */
#define MDS_SCHEMA_VERSION  3

/* Pre-allocate fileids in batches */
#define MDS_OPEN_OWNER_MAX  1024
#define NFS4_VERIFIER_SIZE  8
#define NFS4_OTHER_SIZE     12

/* DS states */
#define DS_ONLINE      0
#define DS_OFFLINE     1
#define DS_DRAINING    2
#define DS_REBALANCING 3

/* DS operation mode */
#define DS_MODE_GENERIC     1

/* DS transport bitmask */
#define DS_TRANSPORT_TCP    0x01
#define DS_TRANSPORT_RDMA   0x02

/* DS capabilities */
#define DS_CAP_GPUDIRECT    0x01

/* Attribute mask bits for setattr */
#define MDS_ATTR_MODE       (1U << 0)
#define MDS_ATTR_UID        (1U << 1)
#define MDS_ATTR_GID        (1U << 2)
#define MDS_ATTR_SIZE       (1U << 3)
#define MDS_ATTR_ATIME      (1U << 4)
#define MDS_ATTR_MTIME      (1U << 5)
#define MDS_ATTR_ATIME_NOW  (1U << 6)
#define MDS_ATTR_MTIME_NOW  (1U << 7)
#define MDS_ATTR_FLAGS      (1U << 8)
/* Grow-only size update (LAYOUTCOMMIT); RMW uses max(old,new). */
#define MDS_ATTR_SIZE_EXTEND (1U << 9)

/* Root inode is 2 to match POSIX convention
 * bad-block inode on ext2/3/4; NFS clients expect root != 0/1). */
#define MDS_FILEID_ROOT     2

/* Pre-allocate fileids in batches to reduce catalogue write contention.
 * Each MDS node claims 1024 ids at a time from the global counter. */
#define MDS_FILEID_BATCH    1024

/* -----------------------------------------------------------------------
 * Return codes
 * ----------------------------------------------------------------------- */

enum mds_status {
    MDS_OK             =   0,
    MDS_ERR_NOMEM      =  -1,
    MDS_ERR_IO         =  -2,
    MDS_ERR_NOTFOUND   =  -3,
    MDS_ERR_EXISTS     =  -4,
    MDS_ERR_INVAL      =  -5,
    MDS_ERR_PERM       =  -6,
    MDS_ERR_STALE      =  -7,
    MDS_ERR_GRACE      =  -8,
    MDS_ERR_REPL       =  -9,
    MDS_ERR_MOVED      = -10,
    MDS_ERR_DELAY      = -11,
    MDS_ERR_NOSTANDBY  = -12,
    MDS_ERR_XDEV       = -13,
    MDS_ERR_NOTEMPTY   = -14,
    MDS_ERR_ISDIR      = -15,
    MDS_ERR_NOTDIR     = -16,
    MDS_ERR_NOSPC      = -17,
    MDS_ERR_LAYOUTUNAVAIL = -18,
    MDS_ERR_NOSUPPORT  = -19,
    /*
     * The backend could not determine whether a commit landed: the
     * mutation MAY or MAY NOT be persisted.  Never treat it as success
     * and never retry the operation blindly (a landed CREATE/REMOVE
     * would then come back EXISTS/NOENT and be misreported).  Callers
     * must keep every resource the operation may have consumed
     * (safe_to_discard = false), log the operation identity and
     * surface a hard error to the client.  Appended: values are never
     * renumbered.
     */
    MDS_ERR_INDOUBT    = -20,
};

/* -----------------------------------------------------------------------
 * Cluster mode
 * ----------------------------------------------------------------------- */

enum cluster_mode {
    CLUSTER_MODE_LOCAL = 0,  /**< In-memory only; single-node or test. */
    CLUSTER_MODE_ETCD  = 1,  /**< Authoritative etcd backend (legacy). */
    CLUSTER_MODE_RONDB = 2,  /**< RonDB partition_map + node_registry. */
};

/* -----------------------------------------------------------------------
 * Inode flags (persisted in catalogue inode record)
 * ----------------------------------------------------------------------- */

#define MDS_IFLAG_INLINE  (1U << 0)  /* File data stored inline in catalogue */
#define MDS_IFLAG_PROMOTING (1U << 1)  /* Promotion to DS in progress (serialisation) */
#define MDS_IFLAG_DS_PENDING (1U << 2) /* Stripe map assigned, DS file not yet created */
/* Phase A of docs/hpc-nto1-plan.md -- HPC-Shared mode (N-to-1 wide
 * stripe path).  Set by Phase B's three triggers (layouthint4, the
 * trusted.pnfs.hpc_shared xattr, or `mds-admin hpc set`).  Consumed
 * by Phase C (CREATE pre-warm), Phase D (shared layout cache), and
 * Phase F (aggregated LAYOUTCOMMIT).  Persisted in the inode flags
 * column so all MDSes observe the mode. */
#define MDS_IFLAG_HPC_SHARED (1U << 3)
/* Legacy HPC-Shared wide CREATE crash marker.
 *
 * Earlier releases committed the inode and dirent before separately writing
 * the wide stripe map.  A crash in that window leaves this bit set.  Current
 * hpc_shared_create_wide_layout() uses one RonDB transaction and never sets
 * the bit.  NFS-facing reads continue to hide legacy marked inodes until the
 * migration/recovery path verifies a complete stripe map or removes the
 * incomplete namespace entry.
 */
#define MDS_IFLAG_HPC_CREATE_PENDING (1U << 4)

/*
 * Inline single-stripe layout (schema v9).  Set when the file has
 * stripe_count == 1 && mirror_count == 1 and its one DS map entry is
 * stored directly in the inode (inline_ds_id / inline_fh + stripe_unit)
 * instead of the mds_stripe_maps / mds_stripe_entries side tables.  Lets
 * LAYOUTGET, the unlink fence, and GC enqueue serve the layout straight
 * from the inode read -- no separate cat_stripe_map_get round-trip, and
 * no stripe-table writes on create / deletes on remove.  Multi-stripe
 * (>1) and mirrored files keep the side tables and leave this clear.
 */
#define MDS_IFLAG_INLINE_STRIPE (1U << 5)
/* Final unlink acked (delete-at-ack): dirent already removed; the
 * inode row awaits background finalize by the remove manifest. */
#define MDS_IFLAG_DELETE_PENDING (1U << 6)
/*
 * Unlinked-but-open orphan: the file's last dirent was removed (a
 * rename overwrote it) while local open state still references the
 * fileid.  Unlike DELETE_PENDING — whose filehandles are deliberately
 * dead (compound_inode_get maps it to STALE) — an ORPHAN inode keeps
 * resolving so the open holder's PUTFH+CLOSE succeed (POSIX
 * unlink-of-open semantics; pynfs RNM21).  The LAST CLOSE finalizes
 * the inode: GC of DS objects, stripe rows, the inode row and quota
 * (compound_orphan_finalize).  Known limitation: opens are tracked
 * per-MDS in memory, so a crash between rename and the last CLOSE
 * leaves the row for a future sweeper.
 */
#define MDS_IFLAG_UNLINK_ORPHAN (1U << 7)

/*
 * Dynamic (progressive) striping geometry word, bits 13..28: bit 13 is
 * the marker, bits 14..28 encode the threshold, stripe unit and schedule
 * code (dyn_stripe_geom.h).  Written by the CREATE transaction only and
 * never changed afterwards; a binary that does not know the word must
 * refuse to serve the file (it would otherwise treat it as 1x1).
 */
#define MDS_IFLAG_DYN_STRIPE (1U << 13)
#define MDS_IFLAG_DYN_WORD_MASK 0x1FFFE000U

/* One durable pending-remove manifest row (delete-at-ack). */
struct mds_remove_pending_entry {
	uint64_t remove_seq;        /**< Monotonic PK (per-MDS local minting). */
	uint64_t dir_fileid;        /**< Parent directory of the pending remove. */
	uint64_t child_fileid;      /**< Expected dirent target (guard). */
	uint64_t child_generation;  /**< Expected inode generation (guard). */
	uint64_t enqueued_ns;       /**< Wall-clock at ack time (diag only). */
	uint64_t claim_boot;        /**< Owning MDS's boot_epoch. */
	uint64_t claim_expires_ns;  /**< Lease deadline; 0 if unclaimed. */
	uint32_t claim_mds_id;      /**< 0 = unclaimed; else owning MDS id. */
	uint32_t retries;           /**< Incremented on retryable drainer failure. */
	char     name[MDS_MAX_NAME + 1]; /**< Dirent name being removed. */
};


/* -----------------------------------------------------------------------
 * MDS Node Identity
 * ----------------------------------------------------------------------- */

struct mds_node_id {
    uint32_t id;
    char     hostname[256];
    uint16_t nfs_port;
    uint16_t grpc_port;
};

/* -----------------------------------------------------------------------
 * File types
 * ----------------------------------------------------------------------- */

enum mds_file_type {
    MDS_FTYPE_REG     = 1,
    MDS_FTYPE_DIR     = 2,
    MDS_FTYPE_SYMLINK = 3,
    MDS_FTYPE_BLKDEV  = 4,
    MDS_FTYPE_CHRDEV  = 5,
    MDS_FTYPE_FIFO    = 6,
    MDS_FTYPE_SOCK    = 7,
};

/* -----------------------------------------------------------------------
 * DS data file mapping
 * ----------------------------------------------------------------------- */

struct mds_ds_map_entry {
    uint32_t ds_id;
    uint32_t nfs_fh_len;
    uint8_t  nfs_fh[MDS_NFS_FH_MAX];
    /*
     * Stored synthetic DS-owner (RFC 8435 S2.2), carried prestage ->
     * ring -> create.  Per-file, not per-stripe: the same pair is used
     * for every stripe/mirror of the file and stored once on the inode.
     * NOT serialised into the stripe map (mds_ds_map rows); it lives in
     * the inode's synth_suid/synth_sgid columns.  0 = unset (legacy /
     * ds_synth_owner disabled).
     */
    uint32_t synth_suid;
    uint32_t synth_sgid;
};

/* -----------------------------------------------------------------------
 * DS registry record
 * ----------------------------------------------------------------------- */

struct mds_ds_info {
	uint32_t ds_id;
	uint32_t state;       /**< DS_ONLINE, DS_OFFLINE, etc. */
	uint32_t tier;        /**< 0=hot, 1=warm, 2=cold */
	uint64_t total_bytes;
	uint64_t used_bytes;
	uint16_t port;
	char     addr[MDS_DS_ADDR_MAX];
	uint8_t  mode;        /**< DS_MODE_GENERIC */
	uint8_t  transport;   /**< DS_TRANSPORT_TCP | DS_TRANSPORT_RDMA */
	char     host[MDS_DS_HOST_MAX];
	char     export_path[MDS_DS_EXPORT_MAX];
	uint16_t tcp_port;
	uint16_t rdma_port;
	uint32_t capabilities;
	/*
	 * Placement weight for WRR.  Runtime field populated from
	 * config (ds_weight.<id>) at daemon startup; not persisted in
	 * RonDB so it can be tuned per-MDS without a schema migration.
	 * A value of 0 means "unset" -- the WRR dispatcher then falls
	 * back to the old free-bytes heuristic (which on 3rd-party DSes
	 * collapses to uniform because total_bytes / used_bytes are
	 * never populated).  Operator-assigned weights are the reliable
	 * signal for heterogeneous NetApp / Isilon / Ceph clusters.
	 */
	uint32_t weight;
};

/* -----------------------------------------------------------------------
 * GC queue entry
 * ----------------------------------------------------------------------- */

/*
 * sweep_hint -- tells the ds_gc worker WHICH (stripe, mirror) DS files
 * to unlink for (fileid, ds_id), closing the wide-stripe leak where
 * the legacy dense sweep stopped at the first absent stripe:
 *
 *   0                        Legacy dense sweep (stripes assumed dense
 *                            from 0 on this DS -- true only for 1x1
 *                            files).  Written by pre-hint binaries and
 *                            by enqueue sites with no geometry in scope.
 *   MDS_GC_SWEEP_GEOM(sc,mc) Whole-file reclaim: probe every slot
 *                            (s < sc, m < mc).  Absent slots are
 *                            expected (a wide file holds only its own
 *                            stripes on this DS) and are NOT a
 *                            termination signal.
 *   MDS_GC_SWEEP_SLOT(s,m)   Single-slot reclaim (bit 31 set): unlink
 *                            exactly one (stripe, mirror) file.  Used
 *                            by rebalance-style movers where other
 *                            slots of the same file on the same DS are
 *                            still live.
 */
#define MDS_GC_SWEEP_SLOT_FLAG  (1U << 31)
#define MDS_GC_SWEEP_GEOM(sc, mc) \
	((((uint32_t)(sc)) << 4) | ((uint32_t)(mc) & 0xFU))
#define MDS_GC_SWEEP_SLOT(s, m) \
	(MDS_GC_SWEEP_SLOT_FLAG | (((uint32_t)(s)) << 4) | \
	 ((uint32_t)(m) & 0xFU))
#define MDS_GC_SWEEP_IS_SLOT(h)  (((h) & MDS_GC_SWEEP_SLOT_FLAG) != 0U)
#define MDS_GC_SWEEP_SC(h)       ((((uint32_t)(h)) >> 4) & 0x07FFFFFFU)
#define MDS_GC_SWEEP_MC(h)       (((uint32_t)(h)) & 0xFU)

/* This header is shared with C++ translation units (the RonDB shim),
 * where the C11 _Static_assert keyword is unavailable. */
#ifdef __cplusplus
static_assert(MDS_MAX_STRIPES <= 0x07FFFFFF,
	      "MDS_GC_SWEEP_SC field must hold MDS_MAX_STRIPES");
static_assert(MDS_MAX_MIRRORS <= 0xF,
	      "MDS_GC_SWEEP_MC field must hold MDS_MAX_MIRRORS");
#else
_Static_assert(MDS_MAX_STRIPES <= 0x07FFFFFF,
	       "MDS_GC_SWEEP_SC field must hold MDS_MAX_STRIPES");
_Static_assert(MDS_MAX_MIRRORS <= 0xF,
	       "MDS_GC_SWEEP_MC field must hold MDS_MAX_MIRRORS");
#endif

struct mds_gc_entry {
	uint64_t gc_seq;
	uint64_t fileid;
	uint32_t ds_id;
	uint32_t nfs_fh_len;
	uint8_t  nfs_fh[MDS_NFS_FH_MAX];
	uint32_t owner_mds_id;   /* MDS that enqueued this entry (0 = legacy). */
	uint32_t sweep_hint;     /* MDS_GC_SWEEP_* encoding (0 = legacy). */
};

/* One persisted DS-prealloc slot (ENABLE_DS_PREALLOC).  See
 * mds_cat_prealloc_pool_* in mds_catalogue.h. */
struct mds_prealloc_pool_row {
	uint64_t fileid;
	uint32_t ds_id;
	uint32_t owner_mds_id;
	uint32_t stripe_unit;
	uint32_t nfs_fh_len;
	uint8_t  nfs_fh[MDS_NFS_FH_MAX];
	/* v8: synth owner the prestaged DS file was chowned to (0 if legacy). */
	uint32_t synth_suid;
	uint32_t synth_sgid;
};

/* -----------------------------------------------------------------------
 * Client recovery record
 * ----------------------------------------------------------------------- */

struct client_recovery_rec {
	uint64_t clientid;
	uint32_t co_ownerid_len;
	uint8_t  co_ownerid[1024];
	uint8_t  verifier[8];
};

/* -----------------------------------------------------------------------
 * Inode
 * ----------------------------------------------------------------------- */

struct mds_inode {
    uint64_t            fileid;
    enum mds_file_type  type;
    uint32_t            mode;
    uint32_t            nlink;
    uint64_t            uid;
    uint64_t            gid;
    uint64_t            size;
    uint64_t            space_used;
    struct timespec     atime;
    struct timespec     mtime;
    struct timespec     ctime;
    uint64_t            change;
    uint64_t            generation;
    uint32_t            flags;          /* MDS_IFLAG_* bitfield */
    uint64_t            create_verf;    /* EXCLUSIVE4 verifier (cleared on first SETATTR) */
    uint64_t            parent_fileid;  /* Parent directory (0 = unknown/unmigrated) */

    /*
     * Stored synthetic DS owner (RFC 8435 S2.2, ds_synth_owner mode).
     * Random unguessable (suid, sgid) the file's DS backing files were
     * chowned to at prestage/DS-create; LAYOUTGET advertises these in
     * ffl_user/ffl_group instead of the owner uid/gid, and does no chown.
     * 0 = unset (legacy inode / mode disabled -> owner-aligned chown).
     * Persisted in the synth_suid/synth_sgid inode columns; length-
     * tolerant so pre-feature rows read back as 0.
     */
    uint32_t            synth_suid;
    uint32_t            synth_sgid;

    /* Stripe/mirror layout (regular files only) */
    uint32_t            stripe_count;
    uint64_t            stripe_unit;
    uint32_t            mirror_count;
    struct mds_ds_map_entry *ds_map;   /* [stripe_count * mirror_count] */

    /*
     * Inline single-stripe DS map (schema v9, MDS_IFLAG_INLINE_STRIPE).
     * When the flag is set the file's one (ds_id, nfs_fh) lives here in
     * the inode instead of the stripe side tables, and is packed into the
     * inode wire image so a single inode read serves LAYOUTGET / fence /
     * GC with no cat_stripe_map_get.  All zero when the flag is clear.
     */
    uint32_t            inline_ds_id;
    uint32_t            inline_fh_len;
    uint8_t             inline_fh[MDS_NFS_FH_MAX];

    /* TODO: add refcnt + per-inode lock when inode cache
     * is integrated with write-through coherence (Phase 2). */
};

/* -----------------------------------------------------------------------
 * Replication mode
 * ----------------------------------------------------------------------- */

enum mds_repl_mode {
    MDS_REPL_SYNC      = 0,
    MDS_REPL_ASYNC     = 1,
    MDS_REPL_SEMI_SYNC = 2,
};

/* -----------------------------------------------------------------------
 * Workload profiles (tuning presets)
 * ----------------------------------------------------------------------- */

enum mds_workload_profile {
    MDS_PROFILE_DEFAULT      = 0,
    MDS_PROFILE_HPC          = 1,  /**< Traditional HPC: MPI jobs, large sequential files. */
    MDS_PROFILE_AI_TRAINING  = 2,  /**< Checkpoint-biased: burst creates + large writes. */
    MDS_PROFILE_GENOMICS     = 3,  /**< Bioinformatics: many small files, high metadata rate. */
    MDS_PROFILE_MEDIA        = 4,  /**< Video/render: few very large files, low metadata rate. */
};

/* Bitmask: which tuning fields have deliberate values (from profile or
 * explicit config key).  Used by post-parse auto-sizing and main.c to
 * distinguish "not configured" from "intentionally set to X". */
#define MDS_CFG_SET_WORKER_THREADS         (1ULL << 0)
#define MDS_CFG_SET_PREALLOC_POOL_SIZE     (1ULL << 1)
#define MDS_CFG_SET_COMMIT_BATCH_SIZE      (1ULL << 2)
#define MDS_CFG_SET_COMMIT_FLUSH_MS        (1ULL << 3)
#define MDS_CFG_SET_COMMIT_BATCH_MAX_BYTES (1ULL << 4)
#define MDS_CFG_SET_COMMIT_QUEUE_DEPTH     (1ULL << 5)
#define MDS_CFG_SET_STRIPE_UNIT_BYTES      (1ULL << 6)
#define MDS_CFG_SET_INLINE_ENABLED         (1ULL << 7)
#define MDS_CFG_SET_INLINE_MAX_SIZE        (1ULL << 8)
#define MDS_CFG_SET_DS_PREPARE_QUEUE_DEPTH (1ULL << 9)
#define MDS_CFG_SET_LEASE_TIME_SEC         (1ULL << 10)
#define MDS_CFG_SET_PLACEMENT_POLICY       (1ULL << 11)
#define MDS_CFG_SET_DEFAULT_STRIPE_COUNT   (1ULL << 12)
#define MDS_CFG_SET_DEFAULT_MIRROR_COUNT   (1ULL << 13)
/* Phase C of docs/hpc-nto1-plan.md -- wide-stripe HPC knobs.  Set when
 * an INI key (or a profile) explicitly populates the matching field;
 * leaves the post-parse auto-sizer free to fall back to the
 * compile-time default when the bit is clear. */
#define MDS_CFG_SET_HPC_MAX_STRIPE_COUNT   (1ULL << 14)
#define MDS_CFG_SET_HPC_XDR_FORM           (1ULL << 15)
#define MDS_CFG_SET_STRIPE_LEASE_DURATION   (1ULL << 16)

/* -----------------------------------------------------------------------
 * Catalogue backend selection
 * ----------------------------------------------------------------------- */

/*
 * Values are appended, never renumbered: the enum is logged as %d and
 * compared against config, but never serialised.  MDS_BACKEND_NONE is
 * what mds_catalogue_backend_type() reports for a NULL handle; it is
 * not a selectable backend.
 */
enum mds_catalogue_backend {
    MDS_BACKEND_RONDB   = 0,  /**< Production: RonDB / NDB Cluster (distributed). */
    MDS_BACKEND_MEMDB   = 1,  /**< In-memory reference backend
                               *   (src/catalogue/catalogue_memdb.c); selectable
                               *   via `catalogue_backend = memdb`.  Non-durable,
                               *   single node, bounded capacity. */
    MDS_BACKEND_FDB     = 2,  /**< FoundationDB backend (ENABLE_FDB builds). */
    MDS_BACKEND_NONE    = 3,  /**< No catalogue: NULL handle sentinel, never
                               *   selectable. */
    /* Values are appended after the sentinel, never renumbered. */
    MDS_BACKEND_DAOS    = 4,  /**< DAOS backend (ENABLE_DAOS builds). */
};

/* -----------------------------------------------------------------------
 * DS placement policy (Phase 1 - metadata placement dispatcher)
 *
 * Selects which DS gets a new file's single stripe.  Multi-DS striping
 * is deferred to a later phase; all values currently operate on
 * stripe_count=1, mirror_count=1.
 *
 * PLACEMENT_RR           : round-robin across ONLINE DSes (today's behaviour).
 * PLACEMENT_WEIGHTED_RR  : reservoir pick weighted by (total - used) free bytes.
 * PLACEMENT_CAPACITY     : pick the ONLINE DS with the most free bytes.
 *
 * When `placement_policy_enabled` is false (the v1 default) the
 * dispatcher is bypassed and the legacy `placement_select()` path
 * runs unchanged - i.e. RR.  Flipping the flag on activates the
 * configured policy on LAYOUTGET for new files only; existing files
 * keep their stripe_map.
 * ----------------------------------------------------------------------- */
enum mds_placement_policy {
    PLACEMENT_RR           = 0,
    PLACEMENT_WEIGHTED_RR  = 1,
    PLACEMENT_CAPACITY     = 2,
};

/* -----------------------------------------------------------------------
 * Capacity-derived auto-weighting (Phase B2).
 *
 * When the capacity probe reports total/used for a DS, the probe can
 * also derive a WRR weight from the fullness ratio so an operator
 * does not have to assign a static ds_weight.<id> per DS.  The mode
 * is controlled by `placement_capacity_weighting` in mds.conf.
 *
 * OFF          : probe only records total/used; WRR falls back to
 *                operator weight > free-bytes > uniform (the old
 *                behaviour, unchanged when the key is absent).
 * PROPORTIONAL : probe derives auto_weight = max(1, floor((1 -
 *                used/total) * 100)) and writes it into the DS
 *                cache.  Overlay precedence in the placement path
 *                becomes operator weight > auto_weight > free-bytes
 *                > uniform, so a fuller DS drifts toward the floor
 *                of 1 while an empty DS tops out at 100.
 *
 * The derived value is bounded to [1, 100] so a full DS stays
 * selectable (no silent capacity lockout -- use ds set-state
 * offline for that) and one empty DS cannot dominate peers by more
 * than a factor of 100.  Operators who want sharper skew can still
 * layer ds_weight.<id> on top; the auto_weight path is only
 * consulted when the operator weight is zero.
 * ----------------------------------------------------------------------- */
enum mds_placement_capacity_weighting {
    CAP_WEIGHT_OFF          = 0,
    CAP_WEIGHT_PROPORTIONAL = 1,
};

/* -----------------------------------------------------------------------
 * Catalog image / replay mode (authority/image split)
 * ----------------------------------------------------------------------- */

/** Catalog image lifecycle mode. */
enum mds_catalog_image_mode {
    MDS_IMAGE_OFF     = 0,  /**< No image; authority serves all reads. */
    MDS_IMAGE_SHADOW  = 1,  /**< Image replays but replies from authority. */
    MDS_IMAGE_COMPARE = 2,  /**< Hot reads compare image vs authority. */
    MDS_IMAGE_PRIMARY = 3,  /**< Hot reads from image, fallback to authority. */
};

/** Catalog replay journal mode. */
enum mds_catalog_replay_mode {
    MDS_REPLAY_OFF     = 0,  /**< No replay journal. */
    MDS_REPLAY_LOG     = 1,  /**< File-only debug log (not durable). */
    MDS_REPLAY_JOURNAL = 2,  /**< Durable journal (co-committed with authority). */
};

/* -----------------------------------------------------------------------
 * HPC-Shared GETATTR consistency mode (Phase F of docs/hpc-nto1-plan.md).
 *
 * STRICT      -- default.  GETATTR forces a flush of any in-memory
 *               LAYOUTCOMMIT aggregation for the fileid before
 *               replying.  POSIX `stat()` semantics preserved.
 * OPTIMISTIC  -- GETATTR returns max(persisted_size, aggregated_size)
 *               from memory without forcing a flush.  Cheaper but
 *               deviates from POSIX; opt-in only.  Documented in
 *               docs/hpc-shared-files.md.
 * ----------------------------------------------------------------------- */
enum mds_hpc_getattr_mode {
    MDS_HPC_GETATTR_STRICT     = 0,
    MDS_HPC_GETATTR_OPTIMISTIC = 1,
};

/* -----------------------------------------------------------------------
 * HPC-Shared layout XDR wire form (Phase C of docs/hpc-nto1-plan.md).
 *
 * AUTO        -- default.  Emit the multi-DS-per-mirror form for
 *               HPC-Shared inodes whose layout has mirror_count == 1
 *               and stripe_count > 1.  All other inodes (plain files,
 *               mirrored layouts) keep the legacy one-DS-per-mirror
 *               form so existing clients see bit-for-bit identical
 *               wire output.
 * LEGACY      -- force one-DS-per-mirror unconditionally.  Useful for
 *               operators with pre-6.18 Linux clients in the fleet
 *               (see docs/hpc-nto1-plan.md S14).
 * STRIPED     -- force multi-DS-per-mirror unconditionally.  Used in
 *               lab and on fleets confirmed to be 6.18+ across the
 *               board.
 *
 * The Phase C v1 selector (compound_layout.c) interprets AUTO; the
 * encoder fork and wire-buffer heap-ification needed to honour
 * STRIPED on a 1024-stripe layout land in a follow-up commit and are
 * tracked under TODO Step 1 / Step 6 of the master Phase C plan.  The
 * config field exists now so operators can pin the form ahead of
 * those commits without an mds.conf migration later.
 * ----------------------------------------------------------------------- */
enum mds_hpc_xdr_form {
    MDS_HPC_XDR_FORM_AUTO    = 0,
    MDS_HPC_XDR_FORM_LEGACY  = 1,
    MDS_HPC_XDR_FORM_STRIPED = 2,
};

/* Dynamic striping background-growth modes (dyn_stripe.h). */
enum dyn_trigger_mode {
    DYN_TRIGGER_HINT = 0,   /**< the RW [H, T) grant queues region 1 */
    DYN_TRIGGER_OFF  = 1,
};
enum dyn_ahead_mode {
    DYN_AHEAD_PRECLAIM = 0, /**< background publishes the next record */
    DYN_AHEAD_OFF      = 1,
};
enum dyn_stream_mode {
    DYN_STREAM_OFF       = 0,
    DYN_STREAM_TWO       = 1, /**< escalated file keeps two regions ahead */
    DYN_STREAM_REMAINING = 2, /**< every remaining region at escalation */
};

/* -----------------------------------------------------------------------
 * Configuration
 * ----------------------------------------------------------------------- */

/* NOLINTBEGIN(clang-analyzer-optin.performance.Padding) */
struct mds_config {
    struct mds_node_id  self;
    uint32_t            cluster_size;
    uint32_t            ds_count;

    /* Catalogue backend */
    enum mds_catalogue_backend catalogue_backend; /**< Default: RonDB. */
    char                catalogue_backend_conf[MDS_MAX_PATH]; /**< Backend-specific config file. */

    /* Replication */
    enum mds_repl_mode  repl_mode;
    char                standby_host[256];
    uint16_t            standby_port;
    uint16_t            repl_listen_port; /**< Standby receiver port (default 9401). */
    uint32_t            repl_semi_sync_n;

    /* Failover topology (Seq 9) */
    int                 self_role;              /**< 0 = NODE_ACTIVE (default), 1 = NODE_STANDBY.
                                                 *   Stored as int to avoid circular include with
                                                 *   cluster_membership.h. */
    uint32_t            self_failover_partner_id; /**< Paired partner MDS ID (0 = none). */

    /* Replication health monitoring */
    uint32_t            repl_health_interval_ms;
    bool                gpudirect_required; /**< Require 0 */

    /* NFS authentication (Item 49). */
    enum nfs_auth_mode  nfs_auth_mode;
    char                krb5_keytab_path[256];
    char                krb5_principal[256];

    /* TLS for inter-MDS transport (Item 49 Stage 3). */
    char                cluster_ca_file[256];
    char                node_cert_file[256];
    char                node_key_file[256];
    bool                require_mtls;
    bool                repl_refuse_writes_on_resync;

    /* Data servers: "host:/export" strings */
    char                ds_specs[MDS_MAX_DS_NODES][512];

    /*
     * Per-DS placement weights for WRR, keyed by ds_id
     * (0..MDS_MAX_DS_NODES-1).  Populated from
     * `ds_weight.<ds_id>=<value>` INI keys.  Zero = unset, which
     * lets the WRR dispatcher fall back to free-bytes heuristics
     * for clusters that do maintain live capacity.
     */
    uint32_t            ds_weight_by_id[MDS_MAX_DS_NODES];

    /*
     * Live DS capacity probe interval (milliseconds).  0 disables
     * the probe; the admin-weight path from ds_weight_by_id still
     * works.  Default 60000 (60s) leaves plenty of headroom for
     * statvfs() round-trips on busy mounts.
     */
    uint32_t            ds_capacity_poll_ms;

    /*
     * Per-DS I/O limit probe interval (milliseconds).  The prober
     * asks each ONLINE generic DS for its real rtmax/wtmax via NFSv3
     * FSINFO so GETDEVICEINFO/LAYOUTGET advertise sizes the DS
     * actually accepts (see include/ds_io_limits.h for the policy).
     * 0 disables probing entirely; the wire encoders then fall back
     * to the legacy 1 MiB constants.  Default 60000 (60s).
     */
    uint32_t            ds_iolimit_probe_ms;

    /*
     * DS-health probe: consecutive failure count before a DS is
     * marked OFFLINE.  0 = compile-time default (6).  Promoted
     * from hardcoded DS_HEALTH_DEFAULT_THRESHOLD so operators can
     * harden or loosen failure detection per deployment.
     */
    uint32_t            ds_health_fail_threshold;

    /*
     * Default timeout (ms) applied to CB_RECALL / CB_LAYOUTRECALL
     * / CB_NOTIFY when the caller passes 0.  Promoted from the
     * hardcoded CB_DEFAULT_TIMEOUT in src/mds/nfs4_cb.c so slow
     * backchannel clients can be given more room without a
     * recompile.  Default 5000.
     */
    uint32_t            cb_recall_timeout_ms;

    /*
     * Default timeout (ms) applied to dir_deleg_recall_dir() +
     * dir_deleg_notify_dir() when the caller passes 0.  Promoted
     * from DDT_RECALL_DEFAULT_MS.  Default 5000.
     */
    uint32_t            dir_deleg_recall_timeout_ms;

    /*
     * Prometheus metrics HTTP listener port.  0 disables the
     * endpoint entirely; non-zero binds on 0.0.0.0:<port>.  Default
     * 9090 (industry convention).  Promoted from hardcoded 9090
     * in main.c.
     */
    uint16_t            metrics_http_port;

    /*
     * Master kill-switch for the per-op latency, per-catalogue-op
     * latency, and per-op*phase observability built on top of the
     * mds_op_metrics module.  When false, all `mds_phase_*`,
     * `mds_op_observe_*`, and `mds_cat_op_observe` callers take an
     * early-return path on a single relaxed atomic load (~1-2 ns).
     *
     * The threadpool's plain dispatcher counters (submitted /
     * completed / queue-full totals, active workers, queue depth)
     * stay always-on; its queue-wait sampling (two clock_gettime
     * calls per work item + histogram observe) follows this flag.
     *
     * Default: true.  Set `metrics_op_enabled = false` in mds.conf
     * to disable at startup without recompiling.  Toggle at runtime
     * via mds_op_metrics_set_enabled().
     */
    bool                metrics_op_enabled;

    /*
     * Compound PERF log threshold in microseconds.  When > 0, roughly
     * 1-in-64 compounds whose total wall time exceeds this value
     * are logged at INFO ("PERF: compound ...").  Default 0 disables
     * the sampler entirely (no timing overhead on the hot path).
     */
    uint32_t            compound_perf_threshold_us;

    /*
     * `showmount -e` compatibility responder (mountd_compat).
     *
     * The MDS is an NFSv4.1 / pNFS server and does NOT speak NFSv3
     * MOUNT.  Some operators reach for `showmount -e <host>` as a
     * sanity check, however; when run against an MDS today, that
     * command fails with "RPC: Program not registered".  When this
     * shim is enabled, the MDS answers ONC-RPC program 100005 v3
     * with a synthetic export list (procedure NULL, EXPORT, DUMP
     * only -- every other procedure, including MNT, returns
     * PROC_UNAVAIL so the MDS cannot be NFSv3-mounted).
     *
     * No DS interaction.  ENABLED by default -- see CHANGELOG and
     * docs/mountd-compat.md for the upgrade-path notes.  Operators
     * who want the shim off (no extra port, no rpcbind entry) set
     * `mountd_compat_enabled = false` in mds.conf.
     *
     * Limits below match include/mountd_compat.h:
     *   MOUNTD_COMPAT_MAX_EXPORTS = 16
     *   MOUNTD_COMPAT_PATH_MAX    = 256
     */
    bool                mountd_compat_enabled;          /* default true  */
    uint16_t            mountd_compat_port;             /* default 20048 */
    bool                mountd_compat_register_rpcbind; /* default true  */
    char                mountd_compat_bind_addr[64];    /* default "0.0.0.0" */
    char                mountd_compat_exports[16][256]; /* synthetic export paths */
    uint32_t            mountd_compat_export_count;     /* 0 = use default "/" */

    /* Cluster transport security */
    char                cluster_bind_addr[64];
    char                cluster_allowed_peers[MDS_MAX_NODES][64];
    uint32_t            cluster_allowed_peer_count;
    uint32_t            cluster_max_conns;

    /*
     * Admin-only allowed hosts.  Separate from cluster_peer[] so
     * monitoring / web-UI hosts can connect to the admin transport
     * without being treated as MDS cluster members.  Checked after
     * the cluster peer ACL: a connection is accepted if the source
     * IP matches ANY entry in either list (or if TLS is enabled and
     * neither list is populated).
     *
     * INI key:  admin_allowed_hosts = 192.168.1.10, 10.0.0.0/24
     * Up to 32 entries; plain IPv4 addresses only (no CIDR yet).
     */
    char                admin_allowed_hosts[32][64];
    uint32_t            admin_allowed_host_count;

    /* Tuning */
    uint32_t            worker_threads;
    /* TCP RPC listener (SO_REUSEPORT epoll loop) count.  0 = auto:
     * the historical rule min(worker_threads, 4).  Explicit values
     * are bounded by MAX_RPC_LISTENERS (32, src/mds/main.c) and by
     * online CPUs at startup.  At nconnect=8/16 four listeners can
     * be the binding constraint before worker count -- raise this
     * when a bandwidth sweep shows listener saturation. */
    uint32_t            rpc_listener_threads;
    /* Bounded request pipelining: max COMPOUNDs processed concurrently
     * per TCP connection by the worker pool (0 = default 8).  Higher
     * values let clients with few connections but many session slots
     * use more of the worker pool. */
    uint32_t            max_inflight_per_conn;
    /* Forechannel slot negotiation cap for CREATE_SESSION (RFC 8881
     * §18.36.4 ca_maxrequests).  0 = session-layer default (64).
     * Each session slot admits one in-flight COMPOUND, so this caps
     * per-client metadata concurrency; hosts running many I/O
     * processes over a single mount need more slots.  Clamped by the
     * session layer to its hard ceiling (512); per-slot memory notes
     * live on SESSION_FORE_SLOTS_CEILING in session.h. */
    uint32_t            session_fore_slots;
    uint32_t            ds_heartbeat_ms;
    /* Stripe unit of new fixed-width files (eager and HPC-Shared), in
     * bytes: 1..stripe_unit_max_bytes, a power of two above 2 GiB.
     * INI key stripe_unit_bytes (alias stripe_unit).  Default 65536. */
    uint64_t            stripe_unit_bytes;
    /* The largest stripe unit this head hands out in a layout of more
     * than one stripe (and the largest the keys above accept): a power
     * of two in [MDS_STRIPE_UNIT_MAX_DEFAULT, MDS_STRIPE_UNIT_MAX_LIMIT].
     * INI key stripe_unit_max_bytes.  Default 2 GiB. */
    uint64_t            stripe_unit_max_bytes;
    bool                auto_widen_lease_on_4k;
    uint64_t            layout_grant_max_length_bytes;
    /* Phase 3: default stripe geometry for new files' layouts.
     * Both default to 1 (no striping, no mirroring) unless a
     * profile sets them or an explicit INI key overrides. */
    uint32_t            default_stripe_count;
    uint32_t            default_mirror_count;
    uint32_t            lease_time_sec;
    uint32_t            grace_period_sec;
    uint32_t            prealloc_pool_size;
    uint32_t            prealloc_ring_count;  /* prealloc refill rings/workers
                                               * (0 = engine default). */

    /* Inline data (small file acceleration) */
    bool                inline_enabled;       /* Master switch (default false) */
    uint32_t            inline_max_size;      /* Max bytes for inline storage (default 65536) */

    /* Commit pipeline (single-writer batch commit) */
    uint32_t            commit_batch_size;    /* Max ops per batch (default 128) */
    uint32_t            commit_batch_max_bytes;/* Max payload bytes per batch (default 1 MiB) */
    uint32_t            commit_flush_ms;      /* Max ms before forced flush (default 2) */
    uint32_t            commit_queue_depth;   /* Backpressure limit (default 4096) */

    /* Automatic split evaluator (Tier 3 Phase 1) */
    bool                auto_split_enabled;   /* Proposal collection. Default false. */
    bool                auto_split_execute;   /* Auto-execute approved splits. Default false. */
    uint64_t            auto_split_threshold; /* ops/interval to propose. Default 10000. */
    uint32_t            auto_split_interval;  /* Eval cadence in seconds. Default 300. */
    uint32_t            auto_split_cooldown;  /* Min sec between re-splits. Default 600. */
    uint32_t            auto_split_sustained; /* Consecutive hot intervals. Default 2. */
    uint32_t            auto_split_min_children; /* Min children to be eligible. Default 4. */

    /* DS mount path format (proxy I/O) */
    char                ds_mount_path_fmt[128]; /* printf fmt, e.g. "/mnt/ds%u" */

    /* GETDEVICEINFO transport advertisement for the flex-files device addr.
     * ds_getdev_transport: 0=tcp (default), 1=rdma, 2=both. ds_rdma_port is
     * the RDMA port advertised to clients (default 20049). Values match
     * enum ff_transport_policy. */
    uint8_t             ds_getdev_transport;
    uint16_t            ds_rdma_port;

    /*
     * DS file-handle format for the name_to_handle_at() FH-capture
     * fast path (flex-files layouts / proxy I/O).
     *
     * RFC 8435 §2.1: DS filehandles are opaque to both the MDS and
     * the client, so the default ("opaque") accepts any server FH
     * that passes the structural checks on the VFS wrapper (NFS
     * handle type + embedded size bounds).  This is required for
     * non-Linux data servers -- e.g. NetApp ONTAP NFSv3 FHs are
     * 48/56/60 bytes and lead with a version/flags byte
     * (n3_utility), not knfsd's 0x01 version byte.
     *
     * "knfsd" additionally requires the first FH byte to be the
     * Linux-knfsd version byte (0x01) -- the historical behaviour,
     * useful only as an extra guard on all-knfsd deployments.
     *
     * INI key: ds_fh_format = opaque|knfsd.  Default: opaque.
     */
    bool                ds_fh_knfsd_strict;

    /* Sharding (Tier 3 Phase 3) */
    bool                shard_enabled;         /* Master switch. Default false. */

    /*
     * Cosmetic READDIR filter (default false).  When true, the
     * daemon omits referral junction directories (the /shardN
     * partition entries that surface as fs_locations referrals) from
     * READDIR replies at the namespace ROOT only.  LOOKUP still
     * resolves them, so `cd /mnt/pnfs/shardN` keeps working -- this
     * only hides them from a plain `ls /mnt/pnfs`.  Detection is an
     * exact subtree-map match, so ordinary files and directories are
     * never affected.
     */
    bool                hide_referral_junctions;

    /*
     * POSIX DAC enforcement (default true).  When set, AUTH_SYS
     * requests are subject to classic POSIX permission semantics on
     * mutations: owner-only chmod/chown/utimes, directory
     * write+search bits for CREATE/REMOVE/RENAME/LINK/OPEN(CREATE),
     * the S_ISVTX sticky-deletion rule, and SUID/SGID clearing on
     * chown/truncate/write.  Disabling restores the historical
     * permissive behaviour where any principal could mutate any
     * object (useful only for fully-trusted single-user clusters).
     * INI key: posix_dac = true|false.
     */
    bool                posix_dac;

    /*
     * Enforce referral topology: reject operations on filehandles
     * whose subtree is owned by another MDS with NFS4ERR_MOVED so the
     * client re-walks the path and follows the junction referral.
     * Only affects registered /shardN partition subtrees; the
     * unsharded namespace is served by any MDS.  Default ON.
     * INI key: referral_strict = true|false.
     */
    bool                referral_strict;

    /* DS async prepare (Phase 6) */
    uint32_t            ds_prepare_queue_depth; /* Per-DS queue (0 = default 4096). */
    uint32_t            ds_prepare_workers;     /* Worker threads (0 = 1 per DS). */

    /*
     * DS GC drainer parallelism.  ds_gc_workers controls the number
     * of worker threads consuming GC entries; ds_gc_batch_size sets
     * the bounded queue depth refilled by the coordinator on each
     * tick.  Defaults (4 workers, 256 batch) match the drainer's
     * lab tuning; setting workers=1 reproduces the legacy serial
     * drainer with the addition of batched peek.  Both are clamped
     * by ds_gc_start_ex (workers in [1,32], batch in [1,4096]).
     */
    uint32_t            ds_gc_workers;
    uint32_t            ds_gc_batch_size;

    /* Inode cache */
    uint32_t            inode_cache_size;  /**< Max cached inodes (0 = disabled). */

    /* Dirent cache (positive + negative entries) */
    uint32_t            dirent_cache_size;     /**< Max cached dirents (0 = default 32768). */
    uint32_t            negative_cache_ttl_ms; /**< Negative entry TTL in ms (0 = default 5000). */
    /* Positive (name->fileid / inode) cache entry TTL in ms.  0 = unset:
     * main.c leaves positive entries unbounded on single-MDS and applies
     * a small bound (~1s) on multi-MDS (cluster_size>1) for cross-MDS
     * cache coherence.  An explicit non-zero value always wins. */
    uint32_t            positive_cache_ttl_ms;

    /* HPC-Shared layout cache (Phase D of docs/hpc-nto1-plan.md).
     * Max number of cached stripe maps; cache is sharded 16 ways so
     * each shard gets ceil(N / 16) entries.  Default 1024 entries
     * (~16 KiB metadata + caller-bounded heap for the entry
     * arrays -- see layout_cache.h memory-footprint note). */
    uint32_t            layout_cache_size;     /**< 0 = default 1024. */

    /* HPC-Shared LAYOUTCOMMIT aggregator (Phase F of
     * docs/hpc-nto1-plan.md).  Bucket capacity (sharded 16 ways) and
     * periodic flush interval.  Both fields are consumed by the
     * Phase F integration patch -- v1 keeps the aggregator unwired
     * so the synchronous LAYOUTCOMMIT path stays bit-for-bit
     * identical for every inode regardless of HPC_SHARED. */
    uint32_t            layout_commit_aggregator_size;     /**< 0 = default 4096 buckets. */
    uint32_t            layout_commit_aggregator_flush_ms; /**< 0 = default 200 ms. */
    enum mds_hpc_getattr_mode hpc_getattr_mode;            /**< Default STRICT. */

    /* Phase C of docs/hpc-nto1-plan.md -- wide-stripe pre-warm.
     *
     * hpc_max_stripe_count caps stripe_count for HPC-Shared CREATEs
     * regardless of how many ONLINE DSes the cluster has.  Default
     * 128 matches the master plan's Phase C target geometry; raise
     * up to MDS_MAX_STRIPES (1024) for >128-DS clusters that have
     * been validated against the wire-buffer heap-ification commit.
     *
     * hpc_xdr_form selects the flex-files layout form on the wire
     * for HPC-Shared inodes; see enum mds_hpc_xdr_form above.
     * Default AUTO. */
    uint32_t            hpc_max_stripe_count;              /**< 0 = default 128. */
    enum mds_hpc_xdr_form hpc_xdr_form;                    /**< Default AUTO. */

    /* Serve pNFS layouts for HPC-Shared (wide-striped) inodes.  Off
     * (default) answers their LAYOUTGET with LAYOUTUNAVAILABLE so
     * clients do READ/WRITE through the MDS proxy, which addresses
     * the stripe map server-side -- correct on every client kernel.
     * Turn on ONLY when the whole client fleet runs Linux 6.18+
     * (multi-DS-per-mirror flex-files support); older clients treat
     * the striped form's stripes as mirrors and corrupt data. */
    bool hpc_serve_layouts;                                /**< Default false. */

    /* Keep the stripe objects of HPC-Shared files at the sparse length
     * the file size needs on each (object_length.h): one zero byte past
     * an object's last unit when the size grows, exact lengths on
     * SETATTR(size).  Without it an O_DIRECT read of a never-written
     * unit below the file size comes back short on the Linux client.
     * Costs one DS stat (and at most one 1-byte write) per object on
     * every size growth of such a file.  Refused with hpc_xdr_form =
     * legacy, whose clients treat the stripes as mirrors.
     * INI key: object_length_sync = true|false. */
    bool object_length_sync;                               /**< Default false. */

    /* Startup namespace scan that repairs MDS_IFLAG_HPC_CREATE_PENDING
     * rows left by pre-atomic wide-create releases.  The scan walks the
     * whole namespace from the root, so it is opt-in: enable it once
     * after upgrading from an affected release.  Lazy lookup-time
     * recovery is always active regardless of this switch.
     * INI key: hpc_pending_recovery_scan = true|false. */
    bool hpc_pending_recovery_scan;                        /**< Default false. */

    /* Master switch for client-direct pNFS layouts.  When false, every
     * LAYOUTGET returns LAYOUTUNAVAILABLE and clients fall back to MDS
     * proxy READ/WRITE (correctness over speed).  Use this to keep I/O
     * working while the DS-direct path is broken (stale FH / LAYOUTERROR
     * storms).  Default true.  Independent of hpc_serve_layouts, which
     * only gates wide HPC-Shared layouts when this switch is on. */
    bool serve_layouts;                                    /**< Default true. */

    /* New-file LAYOUTGET fast path (Wave 3, T3.1).  When true, the
     * byte-range conflict-recall holder scan in op_layoutget is
     * skipped for a LAYOUTGET whose target file was created earlier
     * in the SAME compound (fused OPEN(CREATE) pregrant or stripe
     * cache): no other client can hold a layout on a fileid that did
     * not exist before this request, so the scan is a guaranteed-miss
     * catalogue round-trip.  Pre-existing files always keep the full
     * scan + recall behaviour regardless of this switch.
     * INI key: layoutget_newfile_fastpath = true|false. */
    bool layoutget_newfile_fastpath;                       /**< Default false. */

    /*
     * Dynamic (progressive) striping -- dyn_stripe_geom.h / dyn_stripe.h.
     * Off by default.  All keys share the dyn_stripe_ prefix:
     *   enabled               master switch (false)
     *   threshold_bytes       T, power of two >= unit (8 MiB)
     *   unit_bytes            U, power of two >= 4 KiB (1 MiB)
     *   schedule              "first/increment/max/cycles" (4/4/16/8)
     *   schedule_code         1..31 naming the schedule cluster-wide (7)
     *   hint_bytes            H: region-0 split that queues region 1
     *                         (0 = off; multiple of U below T)
     *   lead_bytes            L: tail of a bounded region whose grant
     *                         queues the next region (0 = off; multiple
     *                         of U)
     *   trigger               hint | off           (hint)
     *   ahead                 preclaim | off       (preclaim)
     *   ahead_wait_ms         foreground wait for a running job (200)
     *   ahead_workers         1..8 background workers (4)
     *   stream                off | two | remaining (two)
     *   stream_parallelism    1..16 concurrent binds of one job (12)
     *   pool_depth            standing prepared objects (0 = pool off)
     *   pool_batch            objects per pool batch, 1..16 (4)
     *   layout_recent_ttl_ms  duplicate-grant guard window (100; keep it
     *                         below the Linux client's 100 ms first
     *                         NFS4ERR_DELAY retry)
     *   scrub_enabled         private-object scrub (false)
     *   scrub_interval_sec    scrub period (3600)
     *   scrub_grace_sec       minimum object age before reclaim (600)
     */
    struct {
        bool     enabled;
        uint64_t threshold_bytes;
        uint64_t unit_bytes;
        uint32_t sched_first_width;
        uint32_t sched_increment;
        uint32_t sched_max_width;
        uint32_t sched_cycles;
        uint32_t schedule_code;
        uint64_t hint_bytes;
        uint64_t lead_bytes;
        uint32_t trigger;            /**< enum dyn_trigger_mode */
        uint32_t ahead;              /**< enum dyn_ahead_mode */
        uint32_t ahead_wait_ms;
        uint32_t ahead_workers;
        uint32_t stream;             /**< enum dyn_stream_mode */
        uint32_t stream_parallelism;
        uint32_t pool_depth;
        uint32_t pool_batch;
        uint32_t layout_recent_ttl_ms;
        bool     scrub_enabled;
        uint32_t scrub_interval_sec;
        uint32_t scrub_grace_sec;
    } dyn_stripe;

    /* Transient protocol state caching.
     * When true, open_state and layout_state NDB persistence is
     * skipped -- in-memory tables are authoritative.  Safe for
     * single-MDS deployments.  Default: false (RonDB write-through). */
    bool                transient_state_cache;

    /* Open-state table sizing (Wave 4 T4.2).  0 selects the built-in
     * defaults (OPEN_STATE_DEFAULT_* in open_state.h: 1,048,576
     * buckets per hash and 1,024 lock stripes).  Lower them on
     * memory-constrained hosts; the pre-Wave-4 values were 256
     * buckets and 16 stripes, which serialised 1/16 of the fileid
     * space behind each OPEN's synchronous NDB persist. */
    uint32_t            open_state_file_buckets;    /**< 0 = default. */
    uint32_t            open_state_stateid_buckets; /**< 0 = default. */
    uint32_t            open_state_lock_stripes;    /**< 0 = default. */

    /* Session table bucket sizing (Wave 4 T4.2).  0 selects the
     * built-in defaults (SESSION_DEFAULT_*_BUCKETS in session.h:
     * 65,536 each; pre-Wave-4 value was 256).  The session stripe-
     * lock count is intentionally NOT configurable (see session.h). */
    uint32_t            session_client_buckets;     /**< 0 = default. */
    uint32_t            session_session_buckets;    /**< 0 = default. */
    uint32_t            session_owner_buckets;      /**< 0 = default. */
    /* Deferred parent-dir attr maintenance (parent_touch). */
    bool     parent_touch_deferred;
    uint32_t parent_touch_flush_ms;
    uint32_t parent_touch_max_dirs;
    /* Async-REMOVE delete manifest (delete-at-ack, ported). */
    bool     remove_async;
    uint32_t remove_async_batch;
    uint32_t remove_async_workers;
    uint32_t remove_async_poll_ms;
    uint32_t remove_async_claim_ttl_ms;

    /* Directory delegations (RFC 8881 S10.9, S18.39).
     * When false (the default), GET_DIR_DELEGATION responds with
     * NFS4ERR_DIRDELEG_UNAVAIL regardless of cluster state -- the
     * same behaviour as Phase 8a.  When true, the MDS maintains a
     * dir_deleg_table and grants delegations for LOOKUPed
     * directories; concurrent mutations recall via CB_RECALL. */
    bool                dir_delegations_enabled;

    /* File delegations (RFC 8881 S10.4).
     *
     * When true (the default), op_open() grants OPEN_DELEGATE_READ /
     * OPEN_DELEGATE_WRITE to clients that did not pass
     * OPEN4_SHARE_ACCESS_WANT_NO_DELEG, and uses CB_RECALL to break
     * conflicts between clients.
     *
     * When false, the MDS never wires a delegation table into the RPC
     * server (rpc_cfg.dt = NULL); op_open() short-circuits the deleg
     * grant path because cd->dt == NULL and reports
     * OPEN_DELEGATE_NONE_EXT with WND4_NOT_WANTED.  Useful for
     * deployments that want to avoid CB_RECALL traffic entirely
     * (e.g. PEAK:AIO Mark's two-client harness with
     * `clientaddr=0.0.0.0`, where Linux v4.1+ does not translate the
     * mount option into the OPEN's WANT_NO_DELEG bit).
     *
     * The CB_LAYOUTRECALL path is unaffected by this flag: layout
     * conflict-recall (Mark's byte-range bug) is gated separately by
     * the layout_recall coordinator. */
    bool                file_delegations_enabled;

    /*
     * FoundationDB catalogue backend (catalogue_backend = fdb).
     *
     * fdb_cluster_file: path of the fdb.cluster file; empty selects the
     * FDB_CLUSTER_FILE environment variable, then
     * /etc/foundationdb/fdb.cluster.
     * fdb_key_prefix: byte string prepended to every key so several
     * independent catalogues (or test runs) can share one cluster;
     * empty = the whole key space.
     * fdb_op_deadline_ms: total budget of one catalogue operation across
     * every transaction attempt and commit-outcome resolution (0 =
     * default 8000).  Exhaustion yields MDS_ERR_DELAY when every attempt
     * definitively aborted and MDS_ERR_INDOUBT when a commit outcome
     * could not be resolved in time.
     * fdb_txn_timeout_ms: FDB_TR_OPTION_TIMEOUT of one attempt (0 =
     * default 4000); must stay under the 5 s transaction window.
     */
    char                fdb_cluster_file[MDS_MAX_PATH];
    char                fdb_key_prefix[32];
    uint32_t            fdb_op_deadline_ms;
    uint32_t            fdb_txn_timeout_ms;

    /*
     * DAOS catalogue backend (catalogue_backend = daos).  One container
     * is one catalogue.
     *
     * daos_pool: pool label or UUID (required).
     * daos_cont: container label or UUID (required; created by the
     * operator, bootstrapped by the daemon).
     * daos_sys: DAOS system name (empty = "daos_server").
     * daos_op_deadline_ms: total budget of one catalogue operation across
     * every transaction attempt (0 = default 8000).  Exhaustion yields
     * MDS_ERR_DELAY; a commit whose outcome the client could not
     * determine yields MDS_ERR_INDOUBT.
     * daos_oclass: object class of the entity objects (inodes, clients,
     * registries, queues); must be a single-group class (empty = RP_3G1;
     * S1 on a single-engine development pool).
     * daos_oclass_spread: object class of the point-access state objects
     * (layouts, opens, delegations, sessions, journal, GC rows; empty =
     * RP_3GX).
     * daos_dir_counter_shards: counter shards per directory, 1..256
     * (0 = default 16).  Every value above is stamped on the container at
     * bootstrap and verified at open.
     */
    char                daos_pool[128];
    char                daos_cont[128];
    char                daos_sys[16];
    uint32_t            daos_op_deadline_ms;
    char                daos_oclass[32];
    char                daos_oclass_spread[32];
    uint32_t            daos_dir_counter_shards;

    /* RonDB connection pool */
    /* NDB connections per MDS (0 = auto, max 64). */
    uint32_t            ndb_conn_pool_size;

    /*
     * Phase 4 feature flag: when true, single-Commit creates
     * (ns_create and the fused create+layout) route through the
     * rondb_async_exec pipeline (executeAsynchPrepare +
     * sendPreparedTransactions driven by the per-connection flush
     * thread, armed lazily when this flag is set).  At high
     * concurrency this batches multiple worker threads' commits
     * into fewer TCP segments, reducing network overhead.  Default
     * false: no flush threads are started and the sync execute()
     * path is used -- same correctness, lower per-op latency at low
     * concurrency.  Flip to true and re-run the concurrent mdtest /
     * bench to decide if the async path is worth adopting for a
     * given deployment profile.
     */
    bool                ndb_async_writes;

    /*
     * Placement policy for new files' stripe layout at LAYOUTGET.
     * See `enum mds_placement_policy` above for semantics.  Only
     * consulted when `placement_policy_enabled` is true.  Default
     * PLACEMENT_RR matches the pre-feature behaviour so an operator
     * can enable the dispatcher without choosing a new policy up
     * front.
     */
    enum mds_placement_policy placement_policy;
    bool                placement_policy_enabled;

    /*
     * Phase B2: derive per-DS WRR weights from the statvfs probe.
     * Default CAP_WEIGHT_OFF preserves the pre-feature behaviour
     * (operator weight > free-bytes > uniform).  CAP_WEIGHT_PROPORTIONAL
     * stamps auto_weight into the DS cache from (1 - used/total).
     * See enum mds_placement_capacity_weighting above.
     */
    enum mds_placement_capacity_weighting placement_capacity_weighting;

    /* Workload profile + explicit-set tracking */
    enum mds_workload_profile workload_profile;
    uint64_t            tuning_set;  /**< MDS_CFG_SET_* bitmask. */

    /* Authority / image split (Phase 1 scaffolding) */
    enum mds_catalog_image_mode  catalog_image_mode;  /**< Default MDS_IMAGE_OFF. */
    bool                catalog_compare_reads;  /**< Enable compare-read validation. */
    enum mds_catalog_replay_mode catalog_replay_mode; /**< Default MDS_REPLAY_OFF. */
    char                catalog_replay_snapshot_path[MDS_MAX_PATH];
    bool                catalog_replay_rebuild_on_start;
    char                catalog_delta_log_path[MDS_MAX_PATH];

    /*
     * Stripe lease duration (milliseconds).  When non-zero, LAYOUTGET
     * grants carry FF_FLAGS_STRIPE_LEASE and the MDS enforces per-
     * (fileid, range_offset) leases so concurrent clients on the same
     * stripe must wait or retry.  0 disables.  Default 30000 (30s).
     */
    uint32_t            stripe_lease_duration_ms;

    /*
     * RFC 8435 §2.2.1: DS synthetic-ID secret.
     *
     * When ds_synth_secret_file is non-empty, the daemon loads a
     * 32-byte binary key at startup and uses HMAC-SHA256 to derive
     * per-(fileid, stripe, mirror) synthetic uid values for
     * ffl_user in LAYOUTGET and for chown on the DS backing file.
     * This implements the loosely-coupled model's per-grant
     * credential isolation.
     *
     * When empty (the default), the daemon falls back to the
     * caller's real uid -- the pre-patch behaviour.
     */
    char                ds_synth_secret_file[256];
    uint8_t             ds_synth_secret[32];
    uint32_t            ds_synth_secret_len; /**< 0 = unconfigured, 32 = active */

    /*
     * RFC 8435 §2.2: stored synthetic-owner DS decoupling.
     *
     * When true, each regular file gets a random, unguessable synthetic
     * (suid, sgid) generated when its DS backing file is first created
     * (prestage or the DS_PENDING fallback).  The DS file is chowned to
     * that pair once, at creation time, off the RPC path; the pair is
     * stored on the inode (synth_suid/synth_sgid columns).  LAYOUTGET
     * then advertises the stored synthetic (suid, sgid) in
     * ffl_user/ffl_group and performs NO chown -- DS access is fully
     * decoupled from the file's owner uid/gid, which the MDS alone
     * enforces for metadata.  This removes the per-LAYOUTGET DS chown
     * (and the async-chown race where a client reaches the DS before the
     * chown lands).  Default false -> legacy owner-aligned chown path.
     */
    bool                ds_synth_owner;

    /*
     * Logging (src/common/log.c).  log_file is the diagnostics output
     * path; an empty string sends output to stderr.  log_level_global
     * is the default verbosity (an enum log_level value) applied to
     * every component at startup; log_level_by_component[i] overrides
     * component i when >= 0, or inherits the global when -1.
     * Defaults: stderr, LOG_INFO, all components inheriting.
     */
    char                log_file[MDS_MAX_PATH];
    int                 log_level_global;
    int                 log_level_by_component[LOG_COMP_COUNT];
};
/* NOLINTEND(clang-analyzer-optin.performance.Padding) */

/**
 * @brief Parse configuration from file.
 * @param path  Path to config file.
 * @param cfg   Output config structure.
 * @return MDS_OK on success.
 */
enum mds_status mds_config_load(const char *path, struct mds_config *cfg);


/* -----------------------------------------------------------------------
 * Logging
 * -----------------------------------------------------------------------
 * The logging interface (enum log_level, enum log_component, the
 * mds_log* prototypes, and the MDS_LOG_* convenience macros) lives in
 * mds_log.h, included near the top of this header.
 * ----------------------------------------------------------------------- */

/* -----------------------------------------------------------------------
 * Error helpers  (src/common/error.c)
 * ----------------------------------------------------------------------- */

/** Map mds_status to a human-readable string. */
const char *mds_status_str(enum mds_status s);

/** Map errno to mds_status. */
enum mds_status mds_errno_to_status(int err);

/* -----------------------------------------------------------------------
 * Heartbeat  (src/common/heartbeat.c)
 * ----------------------------------------------------------------------- */

struct heartbeat_ctx;

int  heartbeat_init(uint32_t self_id, uint64_t epoch,
                    uint32_t interval_ms, uint32_t timeout_ms,
                    struct heartbeat_ctx **out);
int  heartbeat_start(struct heartbeat_ctx *ctx);
int  heartbeat_stop(struct heartbeat_ctx *ctx);
void heartbeat_destroy(struct heartbeat_ctx *ctx);

/* -----------------------------------------------------------------------
 * Thread pool  (src/common/threadpool.c)
 * ----------------------------------------------------------------------- */

struct threadpool;
struct mds_histogram;

typedef void (*tp_work_fn)(void *arg);

int  threadpool_create(uint32_t count, struct threadpool **out);
int  threadpool_submit(struct threadpool *tp, tp_work_fn fn, void *arg);
void threadpool_destroy(struct threadpool *tp);

/**
 * Point-in-time snapshot of dispatcher health.  Lets operators
 * answer the "are we worker-starved?" question directly:
 *
 *   - worker_active == worker_total      => fully saturated
 *   - queue_depth     >  0  for long     => backlog forming
 *   - queue_wait_ns_sum / queue_wait_count >> p99 op latency
 *                                        => dispatcher is the bottleneck
 *   - queue_full_total      > 0          => clients getting RST/ECONNRESET
 *
 * `queue_wait_hist` is a live pointer into the threadpool; the
 * Prometheus renderer drains it with relaxed atomic loads.
 */
struct threadpool_stats {
	uint32_t  worker_total;
	uint32_t  worker_active;
	uint32_t  queue_depth;
	uint32_t  queue_capacity;
	uint64_t  submitted_total;
	uint64_t  completed_total;
	uint64_t  queue_full_total;
	uint64_t  queue_wait_ns_sum;
	uint64_t  queue_wait_count;
	struct mds_histogram *queue_wait_hist;
};

/**
 * Capture a snapshot of the threadpool's live counters.
 *
 * Safe to call from any thread; takes the pool mutex briefly to
 * read queue_depth and queue_capacity consistently.  Other fields
 * are loaded atomically without serialisation.
 *
 * (Named with the `_get_` infix so the symbol does not collide
 *  with the `struct threadpool_stats` type when the header is
 *  included from C++ translation units -- gcc -Werror=shadow
 *  flags a same-named function vs. struct as hiding the
 *  implicit constructor.)
 *
 * @param tp   Pool handle (may be NULL; out is zeroed).
 * @param out  Caller-provided snapshot buffer.
 */
void threadpool_get_stats(struct threadpool *tp,
			  struct threadpool_stats *out);


#endif /* PNFS_MDS_H */
