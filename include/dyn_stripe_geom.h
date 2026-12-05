/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * dyn_stripe_geom.h -- Dynamic (progressive) FlexFiles striping: file
 * geometry, region arithmetic, strict grant selection and the durable
 * region record codec.  Pure functions: no catalogue, no I/O, no
 * threads, so every rule here is unit-testable in isolation.
 *
 * Model
 * -----
 * A dynamically striped file starts as an ordinary 1x1 file: its only
 * DS object is the region-0 object at coordinate 0 (the inline stripe
 * entry on the inode).  The logical offset space is divided into
 * regions:
 *
 *   region 0        [0, T)           width 1   (T = threshold)
 *   region k >= 1   [start_k, end_k) width w_k (w_k from the schedule)
 *   last region     [start_n, 2^64)  width w_max
 *
 * with w_k = min(first + (k - 1) * increment, max) and the length of a
 * bounded region k = w_k * U * cycles (U = stripe unit).  Region starts
 * are multiples of U because T is a power of two >= U and every region
 * length is a multiple of U.  Inside region k the stripe unit at
 * logical offset o belongs to slot (o / U) mod w_k -- the absolute-
 * offset rule the Linux flex-files client applies to a STRIPED segment
 * (dss_id = offset / stripe_unit mod dss_count) -- and the DS object of
 * that slot holds the unit at DS offset o (sparse addressing, the same
 * rule proxy_io.c uses for fixed-width files).
 *
 * Durable state
 * -------------
 * The geometry travels in the inode flag word, bits 13..28, written by
 * the CREATE transaction and never changed:
 *
 *   bit 13       MDS_IFLAG_DYN_STRIPE marker
 *   bits 14..18  log2(T) - 16        (T = 64 KiB .. 2^47)
 *   bits 19..23  log2(U) - 12        (U = 4 KiB .. 2^40, the build limit
 *                                     MDS_STRIPE_UNIT_MAX_LIMIT; the field
 *                                     could express 2^43)
 *   bits 24..28  schedule code 1..31
 *
 * The schedule behind a code is a cluster-wide, immutable definition
 * (dyn_schedule_name / dyn_schedule_encode) so files carry only the
 * code.  Every grown region has one immutable record (DSR1, see
 * dyn_record_encode) that names all of its slots: DS id, coordinate
 * and captured file handle.  Slot 0 is always the region-0 object
 * (coordinate 0); the other slots use private coordinates
 * DYN_COORD_PRIVATE_MIN..DYN_COORD_PRIVATE_MAX, chosen by the claimer,
 * so two heads claiming the same region never create the same DS name.
 */

#ifndef DYN_STRIPE_GEOM_H
#define DYN_STRIPE_GEOM_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "pnfs_mds.h"

/* Geometry word layout inside struct mds_inode::flags (marker and mask
 * are MDS_IFLAG_DYN_STRIPE / MDS_IFLAG_DYN_WORD_MASK in pnfs_mds.h). */
#define DYN_WORD_MASK               MDS_IFLAG_DYN_WORD_MASK
#define DYN_WORD_LOG2T_SHIFT        14U
#define DYN_WORD_LOG2U_SHIFT        19U
#define DYN_WORD_CODE_SHIFT         24U
#define DYN_WORD_FIELD_MASK         0x1FU
#define DYN_LOG2T_BASE              16U           /* T >= 64 KiB */
#define DYN_LOG2U_BASE              12U           /* U >= 4 KiB */
/* Largest log2(U) the word may carry: the build limit of the stripe
 * unit (pnfs_mds.h).  A binary with a lower limit refuses a word above
 * its own and fails closed on the file (dyn_stripe_geom_of). */
#define DYN_LOG2U_MAX               40U
_Static_assert((1ULL << DYN_LOG2U_MAX) == MDS_STRIPE_UNIT_MAX_LIMIT,
               "the geometry word's unit limit is the build limit");
_Static_assert(DYN_LOG2U_MAX - DYN_LOG2U_BASE <= 0x1FU,
               "the unit code must fit the 5-bit field");

/* Limits. */
#define DYN_SCHED_CODE_MIN          1U
#define DYN_SCHED_CODE_MAX          31U
#define DYN_MAX_WIDTH               256U  /* record must fit a 64 KiB row */
#define DYN_MAX_WIDTH_LINUX_4K      32U   /* fits a 4 KiB LAYOUTGET reply */
#define DYN_MAX_CYCLES              4096U
#define DYN_COORD_PRIVATE_MIN       64U
#define DYN_COORD_PRIVATE_MAX       1023U
#define DYN_MAX_REGIONS             1024U

/* Reserved xattr names (hidden from and refused to NFS clients). */
#define DYN_XATTR_PREFIX            "system.lattice.dyn."
#define DYN_XATTR_PREFIX_LEN        (sizeof(DYN_XATTR_PREFIX) - 1U)
#define DYN_XATTR_NAME_MAX          64U

/**
 * True when @p name (as it arrives on the wire, i.e. without the
 * "user." prefix Linux strips) lies in the reserved namespace.  A
 * client's "user.system.lattice.dyn.p1" would otherwise collide with
 * a region record.
 */
static inline bool dyn_xattr_name_reserved(const char *name)
{
    size_t i;

    if (name == NULL) {
        return false;
    }
    for (i = 0; i < DYN_XATTR_PREFIX_LEN; i++) {
        if (name[i] != DYN_XATTR_PREFIX[i]) {
            return false;
        }
    }
    return true;
}

/** Growth schedule: widths of regions 1, 2, ... until max is reached. */
struct dyn_schedule {
    uint32_t first_width;   /**< width of region 1, 1..max_width */
    uint32_t increment;     /**< width step per region, >= 1 unless first == max */
    uint32_t max_width;     /**< width of the last (unbounded) region */
    uint32_t cycles;        /**< stripe cycles per bounded region, >= 1 */
};

/** Decoded geometry of one file. */
struct dyn_geom {
    uint64_t threshold;     /**< T: length of region 0 */
    uint64_t unit;          /**< U: stripe unit, 4 KiB .. 2^DYN_LOG2U_MAX */
    uint32_t sched_code;    /**< 1..31 */
    uint32_t word;          /**< the flag bits 13..28 (marker included) */
    struct dyn_schedule sched;
};

/* ---- schedule ------------------------------------------------------- */

/** Validate a schedule against the limits above and overflow. */
bool dyn_schedule_valid(const struct dyn_schedule *sched);

/** Name of the cluster-wide schedule definition xattr for @p code. */
bool dyn_schedule_name(uint32_t code, char *buf, size_t cap);

/** Encode / decode a schedule definition (DSS1, 20 bytes). */
#define DYN_SCHEDULE_WIRE_LEN 20U
bool dyn_schedule_encode(const struct dyn_schedule *sched,
                         uint8_t out[DYN_SCHEDULE_WIRE_LEN]);
bool dyn_schedule_decode(const uint8_t *buf, uint32_t len,
                         struct dyn_schedule *out);

/* ---- geometry word --------------------------------------------------- */

/** True when the inode carries the dynamic striping marker. */
static inline bool dyn_flags_marked(uint32_t flags)
{
    return (flags & MDS_IFLAG_DYN_STRIPE) != 0U;
}

/**
 * Build the flag bits for (T, U, code).  T and U must be powers of two
 * within range with U <= T, code 1..31.  @p word_out receives only bits
 * 13..28 (marker set); OR it into the inode flags.
 */
bool dyn_word_encode(uint64_t threshold, uint64_t unit, uint32_t code,
                     uint32_t *word_out);

/**
 * Read (T, U, code) back from inode flags.  False when the marker is
 * absent or the fields are out of range -- a unit code above
 * DYN_LOG2U_MAX included, so a binary built with a lower limit refuses
 * a wider file (the caller fails closed).
 */
bool dyn_word_decode(uint32_t flags, uint64_t *threshold, uint64_t *unit,
                     uint32_t *code);

/**
 * Full geometry from the inode flags and the schedule the code names.
 * False when the word is malformed, the schedule invalid, or the two
 * disagree with the limits (e.g. region lengths overflowing).
 */
bool dyn_geom_init(struct dyn_geom *geom, uint32_t flags,
                   const struct dyn_schedule *sched);

/* ---- regions --------------------------------------------------------- */

/** Number of regions including region 0 (0 for an invalid geometry). */
uint32_t dyn_region_count(const struct dyn_geom *geom);

/**
 * Bounds and width of @p region.  The last region ends at UINT64_MAX.
 * False for an invalid region number.
 */
bool dyn_region_bounds(const struct dyn_geom *geom, uint32_t region,
                       uint64_t *start, uint64_t *end, uint32_t *width);

/** Region holding @p offset. */
uint32_t dyn_region_of(const struct dyn_geom *geom, uint64_t offset);

/** Slot (0..width-1) holding @p offset inside @p region. */
uint32_t dyn_slot_of(const struct dyn_geom *geom, uint32_t region,
                     uint64_t offset);

/**
 * Sparse DS-local length the object of (@p region, @p slot) needs so
 * that every byte of the file below @p size that maps to the slot is
 * inside the object: the end of the slot's last stripe unit that
 * starts below min(size, end).  0 when the slot holds no byte below
 * @p size (do not size the object).
 */
uint64_t dyn_slot_local_len(const struct dyn_geom *geom, uint32_t region,
                            uint32_t slot, uint64_t size);

/**
 * The (region, slot) owning the stripe unit that holds @p offset:
 * dyn_region_of() and dyn_slot_of() in one.
 */
void dyn_unit_owner(const struct dyn_geom *geom, uint64_t offset,
                    uint32_t *owner_region, uint32_t *owner_slot);

/**
 * Sentinel collision test.  The engine keeps the object of (@p region,
 * @p slot) at its sparse length by writing one zero byte at @p need =
 * dyn_slot_local_len(), the first byte of the stripe unit after the
 * object's last unit in the region.  Inside the region that unit is
 * another slot's, and the slots of one region are distinct objects.
 * Past the region's end it is the first unit of a later region, where
 * the same slot index means the same object (slot 0 is the region-0
 * object everywhere; a claim reuses slot s of a published region as its
 * own slot s), so the byte could land on data the client already wrote.
 * True when the unit at @p need is owned by the same slot index, in this
 * region (width 1) or a later one; the engine then decides from the
 * later region's record and writes nothing when it cannot prove the
 * objects differ.  False when the unit belongs to another slot index,
 * which is always another object.
 */
bool dyn_sentinel_collides(const struct dyn_geom *geom, uint32_t region,
                           uint32_t slot, uint64_t need);

/* ---- grants ---------------------------------------------------------- */

enum dyn_range_status {
    DYN_RANGE_OK = 0,
    DYN_RANGE_BADLAYOUT,    /**< minlength does not fit the region */
    DYN_RANGE_INVAL
};

/**
 * Strict region grant for a LAYOUTGET at @p offset needing
 * @p minlength bytes (UINT64_MAX = no requirement):
 *   region 0:        [0, T), or with a hint H (0 < H < T, multiple of U)
 *                    [0, H) below H and [H, T) from H;
 *   bounded region:  exactly [start, end), or with a lead L (multiple of
 *                    U, shorter than the region) [start, end - L) below
 *                    the lead and [end - L, end) inside it -- the whole
 *                    region when minlength crosses the split;
 *   last region:     [start, start + max_grant) saturating at the top.
 * Grants never cross a region boundary and always start at a multiple
 * of U.  DYN_RANGE_BADLAYOUT when minlength does not fit (RFC 8881
 * 18.43.3 NFS4ERR_BADLAYOUT).
 */
enum dyn_range_status dyn_select_grant(const struct dyn_geom *geom,
                                       uint64_t offset, uint64_t minlength,
                                       uint64_t max_grant, uint64_t hint,
                                       uint64_t lead, uint32_t *region,
                                       uint64_t *grant_offset,
                                       uint64_t *grant_length);

/**
 * True when an RW grant [@p grant_offset, + @p grant_length) of bounded
 * @p region reaches into its last @p lead bytes (any grant of the
 * region when @p lead is 0): the signal that queues region + 1.
 * Always false for region 0 and the last region.
 */
bool dyn_grant_is_tail(const struct dyn_geom *geom, uint32_t region,
                       uint64_t lead, uint64_t grant_offset,
                       uint64_t grant_length);

/* ---- region record (DSR1) -------------------------------------------- */

/*
 * Header, little-endian: 0 magic "DSR1", 4 version, 8 geometry word,
 * 12 region, 16 width, 20 stripe unit (low 32 bits), 24 start, 32 end,
 * 40 claim MDS id, 44 stripe unit (high 32 bits; 0 for a unit below
 * 4 GiB, which keeps such records byte-identical to the ones written
 * before the unit was widened, and makes a binary that knows only the
 * low word refuse a wider one), 48 boot epoch, 56 sequence; slots from
 * 64.
 */
struct dyn_claim_id {
    uint32_t mds_id;
    uint64_t boot_epoch;
    uint64_t seq;
};

struct dyn_region_slot {
    uint32_t ds_id;
    uint32_t coord;             /**< DS name coordinate (stripe field) */
    uint32_t fh_len;
    uint8_t  fh[MDS_NFS_FH_MAX];
};

/** One published region.  Heap-allocated with @p width slots. */
struct dyn_region_record {
    uint32_t region;
    uint32_t width;
    uint64_t start;
    uint64_t end;               /**< UINT64_MAX for the last region */
    struct dyn_claim_id claim;
    struct dyn_region_slot slots[];
};

#define DYN_RECORD_HEADER_LEN 64U

/** Allocate a zeroed record for @p region of @p geom (slots sized). */
struct dyn_region_record *dyn_record_alloc(const struct dyn_geom *geom,
                                           uint32_t region);

/** Deep copy (NULL on allocation failure or NULL input). */
struct dyn_region_record *dyn_record_dup(const struct dyn_region_record *rec);

/** Name of the record xattr of @p region ("system.lattice.dyn.p<k>"). */
bool dyn_record_name(uint32_t region, char *buf, size_t cap);

/** Encoded size of a record (0 when it is malformed). */
uint32_t dyn_record_wire_len(const struct dyn_region_record *rec);

/**
 * Encode @p rec for @p geom into @p buf (capacity @p cap).  Returns the
 * byte count, 0 when the record is inconsistent with the geometry
 * (region, width, bounds, slot coordinates, handle lengths) or @p cap
 * is too small.  The encoding is canonical: identical records give
 * identical bytes, which the publish step relies on.
 */
uint32_t dyn_record_encode(const struct dyn_region_record *rec,
                           const struct dyn_geom *geom,
                           uint8_t *buf, uint32_t cap);

/**
 * Decode and validate a stored record against @p geom.  Every header
 * field must match the geometry (fail closed on any mismatch).
 * @return MDS_OK with *@p out allocated (free()), MDS_ERR_IO for a
 *         malformed or foreign record, MDS_ERR_NOMEM, MDS_ERR_INVAL.
 */
enum mds_status dyn_record_decode(const uint8_t *buf, uint32_t len,
                                  const struct dyn_geom *geom,
                                  struct dyn_region_record **out);

/** Byte-equal encodings (the publish idempotence test). */
bool dyn_record_same(const struct dyn_region_record *a,
                     const struct dyn_region_record *b,
                     const struct dyn_geom *geom);

#endif /* DYN_STRIPE_GEOM_H */
