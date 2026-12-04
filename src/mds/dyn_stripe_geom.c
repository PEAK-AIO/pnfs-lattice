/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * dyn_stripe_geom.c -- Dynamic striping geometry, grants and the region
 * record codec.  See dyn_stripe_geom.h for the model.  Everything here
 * is a pure function of its arguments.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "dyn_stripe_geom.h"

/* -----------------------------------------------------------------------
 * Little-endian scalar helpers (explicit byte order: the records are
 * read by every head of the cluster).
 * ----------------------------------------------------------------------- */

static void put_u32(uint8_t *out, uint32_t value)
{
    out[0] = (uint8_t)(value & 0xFFU);
    out[1] = (uint8_t)((value >> 8) & 0xFFU);
    out[2] = (uint8_t)((value >> 16) & 0xFFU);
    out[3] = (uint8_t)((value >> 24) & 0xFFU);
}

static void put_u64(uint8_t *out, uint64_t value)
{
    put_u32(out, (uint32_t)(value & 0xFFFFFFFFU));
    put_u32(out + 4, (uint32_t)(value >> 32));
}

static uint32_t get_u32(const uint8_t *in)
{
    return (uint32_t)in[0] | ((uint32_t)in[1] << 8) |
           ((uint32_t)in[2] << 16) | ((uint32_t)in[3] << 24);
}

static uint64_t get_u64(const uint8_t *in)
{
    return (uint64_t)get_u32(in) | ((uint64_t)get_u32(in + 4) << 32);
}

static bool is_pow2_u64(uint64_t value)
{
    return value != 0U && (value & (value - 1U)) == 0U;
}

static uint32_t log2_u64(uint64_t value)
{
    uint32_t log = 0;

    while (value > 1U) {
        value >>= 1;
        log++;
    }
    return log;
}

/* -----------------------------------------------------------------------
 * Schedule
 * ----------------------------------------------------------------------- */

bool dyn_schedule_valid(const struct dyn_schedule *sched)
{
    if (sched == NULL) {
        return false;
    }
    if (sched->first_width == 0U || sched->max_width == 0U ||
        sched->max_width > DYN_MAX_WIDTH ||
        sched->first_width > sched->max_width) {
        return false;
    }
    if (sched->cycles == 0U || sched->cycles > DYN_MAX_CYCLES) {
        return false;
    }
    if (sched->first_width < sched->max_width && sched->increment == 0U) {
        return false;
    }
    return true;
}

bool dyn_schedule_name(uint32_t code, char *buf, size_t cap)
{
    int n;

    if (buf == NULL || code < DYN_SCHED_CODE_MIN || code > DYN_SCHED_CODE_MAX) {
        return false;
    }
    n = snprintf(buf, cap, DYN_XATTR_PREFIX "sched%u", (unsigned)code);
    return n > 0 && (size_t)n < cap;
}

bool dyn_schedule_encode(const struct dyn_schedule *sched,
                         uint8_t out[DYN_SCHEDULE_WIRE_LEN])
{
    if (out == NULL || !dyn_schedule_valid(sched)) {
        return false;
    }
    out[0] = 'D';
    out[1] = 'S';
    out[2] = 'S';
    out[3] = '1';
    put_u32(out + 4, sched->first_width);
    put_u32(out + 8, sched->increment);
    put_u32(out + 12, sched->max_width);
    put_u32(out + 16, sched->cycles);
    return true;
}

bool dyn_schedule_decode(const uint8_t *buf, uint32_t len,
                         struct dyn_schedule *out)
{
    struct dyn_schedule sched;

    if (buf == NULL || out == NULL || len != DYN_SCHEDULE_WIRE_LEN) {
        return false;
    }
    if (buf[0] != 'D' || buf[1] != 'S' || buf[2] != 'S' || buf[3] != '1') {
        return false;
    }
    sched.first_width = get_u32(buf + 4);
    sched.increment = get_u32(buf + 8);
    sched.max_width = get_u32(buf + 12);
    sched.cycles = get_u32(buf + 16);
    if (!dyn_schedule_valid(&sched)) {
        return false;
    }
    *out = sched;
    return true;
}

/* -----------------------------------------------------------------------
 * Geometry word
 * ----------------------------------------------------------------------- */

bool dyn_word_encode(uint64_t threshold, uint64_t unit, uint32_t code,
                     uint32_t *word_out)
{
    uint32_t log2t;
    uint32_t log2u;

    if (word_out == NULL || !is_pow2_u64(threshold) || !is_pow2_u64(unit) ||
        unit > threshold ||
        code < DYN_SCHED_CODE_MIN || code > DYN_SCHED_CODE_MAX) {
        return false;
    }
    log2t = log2_u64(threshold);
    log2u = log2_u64(unit);
    if (log2t < DYN_LOG2T_BASE || log2t - DYN_LOG2T_BASE > DYN_WORD_FIELD_MASK ||
        log2u < DYN_LOG2U_BASE || log2u > DYN_LOG2U_MAX) {
        return false;
    }
    *word_out = MDS_IFLAG_DYN_STRIPE |
                ((log2t - DYN_LOG2T_BASE) << DYN_WORD_LOG2T_SHIFT) |
                ((log2u - DYN_LOG2U_BASE) << DYN_WORD_LOG2U_SHIFT) |
                (code << DYN_WORD_CODE_SHIFT);
    return true;
}

bool dyn_word_decode(uint32_t flags, uint64_t *threshold, uint64_t *unit,
                     uint32_t *code)
{
    uint32_t log2t;
    uint32_t log2u;
    uint32_t sched_code;

    if (threshold == NULL || unit == NULL || code == NULL ||
        !dyn_flags_marked(flags)) {
        return false;
    }
    log2t = ((flags >> DYN_WORD_LOG2T_SHIFT) & DYN_WORD_FIELD_MASK) +
            DYN_LOG2T_BASE;
    log2u = ((flags >> DYN_WORD_LOG2U_SHIFT) & DYN_WORD_FIELD_MASK) +
            DYN_LOG2U_BASE;
    sched_code = (flags >> DYN_WORD_CODE_SHIFT) & DYN_WORD_FIELD_MASK;
    if (sched_code < DYN_SCHED_CODE_MIN || log2u > log2t ||
        log2u > DYN_LOG2U_MAX) {
        return false;
    }
    *threshold = (uint64_t)1 << log2t;
    *unit = (uint64_t)1 << log2u;
    *code = sched_code;
    return true;
}

/* Width of region @p region (>= 1) under @p sched, before clamping to
 * the region count. */
static uint32_t sched_width(const struct dyn_schedule *sched, uint32_t region)
{
    uint64_t width = (uint64_t)sched->first_width +
                     (uint64_t)(region - 1U) * sched->increment;

    if (width > sched->max_width) {
        width = sched->max_width;
    }
    return (uint32_t)width;
}

/* Number of regions: region 0 plus the schedule's regions up to and
 * including the first one at max width (which is unbounded). */
static uint32_t sched_region_count(const struct dyn_schedule *sched)
{
    uint64_t steps;

    if (sched->first_width >= sched->max_width) {
        return 2U;
    }
    steps = ((uint64_t)sched->max_width - sched->first_width +
             sched->increment - 1U) / sched->increment;
    if (steps + 2U > DYN_MAX_REGIONS) {
        return 0U;
    }
    return (uint32_t)steps + 2U;
}

bool dyn_geom_init(struct dyn_geom *geom, uint32_t flags,
                   const struct dyn_schedule *sched)
{
    struct dyn_geom g;
    uint32_t count;
    uint64_t start;
    uint32_t k;

    if (geom == NULL || !dyn_schedule_valid(sched)) {
        return false;
    }
    memset(&g, 0, sizeof(g));
    if (!dyn_word_decode(flags, &g.threshold, &g.unit, &g.sched_code)) {
        return false;
    }
    g.word = flags & DYN_WORD_MASK;
    g.sched = *sched;
    count = sched_region_count(sched);
    if (count == 0U) {
        return false;
    }
    /* Every bounded region length and every region start must fit. */
    start = g.threshold;
    for (k = 1; k + 1U < count; k++) {
        uint64_t len;

        if (__builtin_mul_overflow((uint64_t)sched_width(sched, k) * g.unit,
                                   (uint64_t)sched->cycles, &len) ||
            __builtin_add_overflow(start, len, &start) ||
            start == UINT64_MAX) {
            return false;
        }
    }
    *geom = g;
    return true;
}

/* -----------------------------------------------------------------------
 * Regions
 * ----------------------------------------------------------------------- */

uint32_t dyn_region_count(const struct dyn_geom *geom)
{
    if (geom == NULL || !dyn_schedule_valid(&geom->sched) || geom->unit == 0U) {
        return 0U;
    }
    return sched_region_count(&geom->sched);
}

bool dyn_region_bounds(const struct dyn_geom *geom, uint32_t region,
                       uint64_t *start, uint64_t *end, uint32_t *width)
{
    uint32_t count = dyn_region_count(geom);
    uint64_t s;
    uint32_t k;

    if (count == 0U || region >= count) {
        return false;
    }
    if (region == 0U) {
        if (start != NULL) { *start = 0U; }
        if (end != NULL) { *end = geom->threshold; }
        if (width != NULL) { *width = 1U; }
        return true;
    }
    s = geom->threshold;
    for (k = 1; k < region; k++) {
        s += (uint64_t)sched_width(&geom->sched, k) * geom->unit *
             geom->sched.cycles;
    }
    if (start != NULL) { *start = s; }
    if (end != NULL) {
        *end = (region + 1U == count)
            ? UINT64_MAX
            : s + (uint64_t)sched_width(&geom->sched, region) * geom->unit *
                  geom->sched.cycles;
    }
    if (width != NULL) { *width = sched_width(&geom->sched, region); }
    return true;
}

uint32_t dyn_region_of(const struct dyn_geom *geom, uint64_t offset)
{
    uint32_t count = dyn_region_count(geom);
    uint32_t k;

    if (count == 0U || offset < geom->threshold) {
        return 0U;
    }
    for (k = 1; k + 1U < count; k++) {
        uint64_t end = UINT64_MAX;

        (void)dyn_region_bounds(geom, k, NULL, &end, NULL);
        if (offset < end) {
            return k;
        }
    }
    return count - 1U;
}

uint32_t dyn_slot_of(const struct dyn_geom *geom, uint32_t region,
                     uint64_t offset)
{
    uint32_t width;

    if (!dyn_region_bounds(geom, region, NULL, NULL, &width) || width <= 1U) {
        return 0U;
    }
    return (uint32_t)((offset / geom->unit) % width);
}

uint64_t dyn_slot_local_len(const struct dyn_geom *geom, uint32_t region,
                            uint32_t slot, uint64_t size)
{
    uint64_t start;
    uint64_t end;
    uint32_t width;
    uint64_t lim;
    uint64_t jmin;
    uint64_t jmax;
    uint64_t j;
    uint64_t rem;

    if (!dyn_region_bounds(geom, region, &start, &end, &width) || slot >= width) {
        return 0U;
    }
    lim = (size < end) ? size : end;
    if (lim <= start) {
        return 0U;
    }
    jmin = start / geom->unit;
    jmax = (lim - 1U) / geom->unit;
    rem = jmax % width;
    if (rem >= slot) {
        j = jmax - (rem - slot);
    } else if (jmax >= width - (slot - rem)) {
        j = jmax - (width - (slot - rem));
    } else {
        return 0U;
    }
    if (j < jmin) {
        return 0U;
    }
    if (j + 1U > UINT64_MAX / geom->unit) {
        return lim;
    }
    return ((j + 1U) * geom->unit < lim) ? (j + 1U) * geom->unit : lim;
}

void dyn_unit_owner(const struct dyn_geom *geom, uint64_t offset,
                    uint32_t *owner_region, uint32_t *owner_slot)
{
    uint32_t region = dyn_region_of(geom, offset);

    if (owner_region != NULL) {
        *owner_region = region;
    }
    if (owner_slot != NULL) {
        *owner_slot = dyn_slot_of(geom, region, offset);
    }
}

bool dyn_sentinel_collides(const struct dyn_geom *geom, uint32_t region,
                           uint32_t slot, uint64_t need)
{
    uint32_t owner_region = 0;
    uint32_t owner_slot = 0;

    if (geom == NULL || dyn_region_count(geom) == 0U) {
        return true;    /* unknown geometry: never write */
    }
    dyn_unit_owner(geom, need, &owner_region, &owner_slot);
    if (owner_region < region) {
        return true;    /* cannot happen for a real sentinel; fail closed */
    }
    return owner_slot == slot;
}

/* -----------------------------------------------------------------------
 * Grants
 * ----------------------------------------------------------------------- */

/* Clamp [offset, +length) to the top of the offset space the way
 * compound_layout.c does (never an UINT64_MAX end). */
static uint64_t saturate_len(uint64_t offset, uint64_t length)
{
    if (offset >= UINT64_MAX - 1U) {
        return 0U;
    }
    if (length > UINT64_MAX - 1U - offset) {
        return UINT64_MAX - 1U - offset;
    }
    return length;
}

static enum dyn_range_status grant_region0(const struct dyn_geom *geom,
                                           uint64_t offset, uint64_t need,
                                           uint64_t hint,
                                           uint64_t *grant_offset,
                                           uint64_t *grant_length)
{
    uint64_t gstart = 0U;
    uint64_t gend = geom->threshold;

    if (hint != 0U && hint < geom->threshold && hint % geom->unit == 0U) {
        if (offset < hint) {
            gend = hint;
        } else {
            gstart = hint;
        }
    }
    if (need > gend - offset) {
        return DYN_RANGE_BADLAYOUT;
    }
    *grant_offset = gstart;
    *grant_length = gend - gstart;
    return DYN_RANGE_OK;
}

static enum dyn_range_status grant_bounded(const struct dyn_geom *geom,
                                           uint64_t offset, uint64_t need,
                                           uint64_t lead, uint64_t start,
                                           uint64_t end,
                                           uint64_t *grant_offset,
                                           uint64_t *grant_length)
{
    uint64_t gstart = start;
    uint64_t gend = end;

    if (need > end - offset) {
        return DYN_RANGE_BADLAYOUT;
    }
    if (lead != 0U && lead < end - start && lead % geom->unit == 0U) {
        uint64_t split = end - lead;

        if (offset >= split) {
            gstart = split;
        } else if (need <= split - offset) {
            gend = split;
        }
        /* else: minlength crosses the split -- whole region */
    }
    *grant_offset = gstart;
    *grant_length = gend - gstart;
    return DYN_RANGE_OK;
}

static enum dyn_range_status grant_last(const struct dyn_geom *geom,
                                        uint64_t offset, uint64_t need,
                                        uint64_t max_grant, uint64_t start,
                                        uint64_t *grant_offset,
                                        uint64_t *grant_length)
{
    uint64_t window = max_grant - (max_grant % geom->unit);
    uint64_t gstart;
    uint64_t glen;

    if (window < geom->unit) {
        window = geom->unit;
    }
    /* Window index of the offset: grants of the open region are
     * contiguous, U-aligned windows of max_grant bytes from its start. */
    gstart = start + ((offset - start) / window) * window;
    glen = saturate_len(gstart, window);
    if (need != 0U && need > glen - (offset - gstart)) {
        /* An oversized request is still honoured: the region is open. */
        glen = saturate_len(gstart, (offset - gstart) + need);
    }
    if (glen == 0U) {
        return DYN_RANGE_INVAL;
    }
    *grant_offset = gstart;
    *grant_length = glen;
    return DYN_RANGE_OK;
}

enum dyn_range_status dyn_select_grant(const struct dyn_geom *geom,
                                       uint64_t offset, uint64_t minlength,
                                       uint64_t max_grant, uint64_t hint,
                                       uint64_t lead, uint32_t *region,
                                       uint64_t *grant_offset,
                                       uint64_t *grant_length)
{
    uint64_t need = (minlength == UINT64_MAX) ? 0U : minlength;
    uint32_t r;
    uint64_t start;
    uint64_t end;
    uint32_t count;

    if (geom == NULL || region == NULL || grant_offset == NULL ||
        grant_length == NULL || offset >= UINT64_MAX - 1U) {
        return DYN_RANGE_INVAL;
    }
    count = dyn_region_count(geom);
    if (count == 0U) {
        return DYN_RANGE_INVAL;
    }
    r = dyn_region_of(geom, offset);
    if (!dyn_region_bounds(geom, r, &start, &end, NULL)) {
        return DYN_RANGE_INVAL;
    }
    *region = r;
    if (r == 0U) {
        return grant_region0(geom, offset, need, hint, grant_offset,
                             grant_length);
    }
    if (end != UINT64_MAX) {
        return grant_bounded(geom, offset, need, lead, start, end,
                             grant_offset, grant_length);
    }
    return grant_last(geom, offset, need, max_grant, start, grant_offset,
                      grant_length);
}

bool dyn_grant_is_tail(const struct dyn_geom *geom, uint32_t region,
                       uint64_t lead, uint64_t grant_offset,
                       uint64_t grant_length)
{
    uint64_t start;
    uint64_t end;
    uint64_t gend;

    if (region == 0U || !dyn_region_bounds(geom, region, &start, &end, NULL) ||
        end == UINT64_MAX || grant_length == 0U) {
        return false;
    }
    if (lead == 0U || lead >= end - start) {
        return true;
    }
    if (grant_offset > UINT64_MAX - grant_length) {
        gend = UINT64_MAX;
    } else {
        gend = grant_offset + grant_length;
    }
    return gend > end - lead;
}

/* -----------------------------------------------------------------------
 * Region record (DSR1)
 *
 *   0  magic "DSR1"      4  version (1)    8  geometry word
 *  12  region           16  width         20  stripe unit
 *  24  start (u64)      32  end (u64)     40  claim mds id
 *  44  reserved (0)     48  claim boot epoch (u64)
 *  56  claim sequence (u64)
 *  64  slots: ds_id u32, coord u32, fh_len u32, fh[fh_len]  (x width)
 * ----------------------------------------------------------------------- */

#define DYN_RECORD_VERSION 1U

struct dyn_region_record *dyn_record_alloc(const struct dyn_geom *geom,
                                           uint32_t region)
{
    struct dyn_region_record *rec;
    uint64_t start;
    uint64_t end;
    uint32_t width;

    if (region == 0U || !dyn_region_bounds(geom, region, &start, &end, &width)) {
        return NULL;
    }
    rec = calloc(1, sizeof(*rec) + (size_t)width * sizeof(rec->slots[0]));
    if (rec == NULL) {
        return NULL;
    }
    rec->region = region;
    rec->width = width;
    rec->start = start;
    rec->end = end;
    return rec;
}

struct dyn_region_record *dyn_record_dup(const struct dyn_region_record *rec)
{
    struct dyn_region_record *copy;
    size_t bytes;

    if (rec == NULL || rec->width == 0U || rec->width > DYN_MAX_WIDTH) {
        return NULL;
    }
    bytes = sizeof(*rec) + (size_t)rec->width * sizeof(rec->slots[0]);
    copy = malloc(bytes);
    if (copy == NULL) {
        return NULL;
    }
    memcpy(copy, rec, bytes);
    return copy;
}

bool dyn_record_name(uint32_t region, char *buf, size_t cap)
{
    int n;

    if (buf == NULL || region == 0U || region >= DYN_MAX_REGIONS) {
        return false;
    }
    n = snprintf(buf, cap, DYN_XATTR_PREFIX "p%u", (unsigned)region);
    return n > 0 && (size_t)n < cap;
}

uint32_t dyn_record_wire_len(const struct dyn_region_record *rec)
{
    uint64_t len = DYN_RECORD_HEADER_LEN;
    uint32_t s;

    if (rec == NULL || rec->width == 0U || rec->width > DYN_MAX_WIDTH) {
        return 0U;
    }
    for (s = 0; s < rec->width; s++) {
        if (rec->slots[s].fh_len > MDS_NFS_FH_MAX) {
            return 0U;
        }
        len += 12U + rec->slots[s].fh_len;
    }
    return (len <= MDS_XATTR_VAL_MAX) ? (uint32_t)len : 0U;
}

/* The record must describe exactly the region the geometry defines. */
static bool record_matches_geom(const struct dyn_region_record *rec,
                                const struct dyn_geom *geom)
{
    uint64_t start;
    uint64_t end;
    uint32_t width;
    uint32_t s;

    if (rec == NULL || geom == NULL || rec->region == 0U ||
        !dyn_region_bounds(geom, rec->region, &start, &end, &width)) {
        return false;
    }
    if (rec->width != width || rec->start != start || rec->end != end) {
        return false;
    }
    for (s = 0; s < width; s++) {
        const struct dyn_region_slot *slot = &rec->slots[s];

        if (slot->fh_len == 0U || slot->fh_len > MDS_NFS_FH_MAX) {
            return false;
        }
        if (s == 0U) {
            if (slot->coord != 0U) {
                return false;
            }
        } else if (slot->coord < DYN_COORD_PRIVATE_MIN ||
                   slot->coord > DYN_COORD_PRIVATE_MAX) {
            return false;
        }
    }
    return true;
}

uint32_t dyn_record_encode(const struct dyn_region_record *rec,
                           const struct dyn_geom *geom,
                           uint8_t *buf, uint32_t cap)
{
    uint32_t len;
    uint32_t pos;
    uint32_t s;

    if (buf == NULL || !record_matches_geom(rec, geom)) {
        return 0U;
    }
    len = dyn_record_wire_len(rec);
    if (len == 0U || len > cap) {
        return 0U;
    }
    memset(buf, 0, len);
    buf[0] = 'D';
    buf[1] = 'S';
    buf[2] = 'R';
    buf[3] = '1';
    put_u32(buf + 4, DYN_RECORD_VERSION);
    put_u32(buf + 8, geom->word);
    put_u32(buf + 12, rec->region);
    put_u32(buf + 16, rec->width);
    put_u32(buf + 20, (uint32_t)(geom->unit & 0xFFFFFFFFU));
    put_u64(buf + 24, rec->start);
    put_u64(buf + 32, rec->end);
    put_u32(buf + 40, rec->claim.mds_id);
    put_u32(buf + 44, (uint32_t)(geom->unit >> 32));
    put_u64(buf + 48, rec->claim.boot_epoch);
    put_u64(buf + 56, rec->claim.seq);
    pos = DYN_RECORD_HEADER_LEN;
    for (s = 0; s < rec->width; s++) {
        const struct dyn_region_slot *slot = &rec->slots[s];

        put_u32(buf + pos, slot->ds_id);
        put_u32(buf + pos + 4, slot->coord);
        put_u32(buf + pos + 8, slot->fh_len);
        memcpy(buf + pos + 12, slot->fh, slot->fh_len);
        pos += 12U + slot->fh_len;
    }
    return len;
}

enum mds_status dyn_record_decode(const uint8_t *buf, uint32_t len,
                                  const struct dyn_geom *geom,
                                  struct dyn_region_record **out)
{
    struct dyn_region_record *rec;
    uint32_t region;
    uint32_t width;
    uint32_t pos;
    uint32_t s;

    if (buf == NULL || geom == NULL || out == NULL) {
        return MDS_ERR_INVAL;
    }
    *out = NULL;
    if (len < DYN_RECORD_HEADER_LEN || buf[0] != 'D' || buf[1] != 'S' ||
        buf[2] != 'R' || buf[3] != '1' ||
        get_u32(buf + 4) != DYN_RECORD_VERSION ||
        get_u32(buf + 8) != geom->word ||
        ((uint64_t)get_u32(buf + 20) |
         ((uint64_t)get_u32(buf + 44) << 32)) != geom->unit) {
        return MDS_ERR_IO;
    }
    region = get_u32(buf + 12);
    width = get_u32(buf + 16);
    if (width == 0U || width > DYN_MAX_WIDTH) {
        return MDS_ERR_IO;
    }
    rec = dyn_record_alloc(geom, region);
    if (rec == NULL) {
        /* A region number outside the geometry is a foreign record. */
        return (region != 0U && region < dyn_region_count(geom))
            ? MDS_ERR_NOMEM : MDS_ERR_IO;
    }
    if (rec->width != width || rec->start != get_u64(buf + 24) ||
        rec->end != get_u64(buf + 32)) {
        free(rec);
        return MDS_ERR_IO;
    }
    rec->claim.mds_id = get_u32(buf + 40);
    rec->claim.boot_epoch = get_u64(buf + 48);
    rec->claim.seq = get_u64(buf + 56);
    pos = DYN_RECORD_HEADER_LEN;
    for (s = 0; s < width; s++) {
        struct dyn_region_slot *slot = &rec->slots[s];

        if (pos + 12U > len) {
            free(rec);
            return MDS_ERR_IO;
        }
        slot->ds_id = get_u32(buf + pos);
        slot->coord = get_u32(buf + pos + 4);
        slot->fh_len = get_u32(buf + pos + 8);
        pos += 12U;
        if (slot->fh_len == 0U || slot->fh_len > MDS_NFS_FH_MAX ||
            pos + slot->fh_len > len) {
            free(rec);
            return MDS_ERR_IO;
        }
        memcpy(slot->fh, buf + pos, slot->fh_len);
        pos += slot->fh_len;
    }
    if (pos != len || !record_matches_geom(rec, geom)) {
        free(rec);
        return MDS_ERR_IO;
    }
    *out = rec;
    return MDS_OK;
}

bool dyn_record_same(const struct dyn_region_record *a,
                     const struct dyn_region_record *b,
                     const struct dyn_geom *geom)
{
    uint8_t *ea;
    uint8_t *eb;
    uint32_t la;
    uint32_t lb;
    bool same;

    la = dyn_record_wire_len(a);
    lb = dyn_record_wire_len(b);
    if (la == 0U || la != lb) {
        return false;
    }
    ea = malloc(la);
    eb = malloc(lb);
    if (ea == NULL || eb == NULL) {
        free(ea);
        free(eb);
        return false;
    }
    same = dyn_record_encode(a, geom, ea, la) == la &&
           dyn_record_encode(b, geom, eb, lb) == lb &&
           memcmp(ea, eb, la) == 0;
    free(ea);
    free(eb);
    return same;
}
