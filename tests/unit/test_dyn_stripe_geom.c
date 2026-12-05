/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * test_dyn_stripe_geom.c -- pure-function tests for the dynamic striping
 * geometry word, schedule, region arithmetic, strict grants and the DSR1
 * record codec.  No catalogue, no daemon.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <stdint.h>

#include "pnfs_mds.h"
#include "dyn_stripe_geom.h"
#include "dyn_stripe.h"

static int passed;
static int failed;

#define ASSERT_TRUE(cond) do {                                          \
    if (!(cond)) {                                                      \
        fprintf(stderr, "  FAIL %s:%d: %s\n",                           \
                __FILE__, __LINE__, #cond);                             \
        failed++;                                                       \
        return;                                                         \
    }                                                                   \
} while (0)

#define ASSERT_EQ(a, b) ASSERT_TRUE((a) == (b))

#define MIB (1024ULL * 1024ULL)

/* The LAB4 QA profile: T 8 MiB, U 1 MiB, widths 4/8/12/16, 8 cycles. */
static const struct dyn_schedule qa_sched = {
    .first_width = 4, .increment = 4, .max_width = 16, .cycles = 8,
};

static bool qa_geom(struct dyn_geom *geom, uint32_t extra_flags)
{
    uint32_t word = 0;

    if (!dyn_word_encode(8 * MIB, (uint32_t)MIB, 7, &word)) {
        return false;
    }
    return dyn_geom_init(geom, word | extra_flags, &qa_sched);
}

/* ---- schedule --------------------------------------------------------- */

static void test_schedule_validation(void)
{
    struct dyn_schedule s = qa_sched;

    fprintf(stdout, "  schedule_validation:              ");
    ASSERT_TRUE(dyn_schedule_valid(&qa_sched));
    ASSERT_TRUE(!dyn_schedule_valid(NULL));
    s.first_width = 0;
    ASSERT_TRUE(!dyn_schedule_valid(&s));
    s = qa_sched;
    s.first_width = 32;              /* > max */
    ASSERT_TRUE(!dyn_schedule_valid(&s));
    s = qa_sched;
    s.increment = 0;                 /* needed when first < max */
    ASSERT_TRUE(!dyn_schedule_valid(&s));
    s.first_width = 16;              /* single transition: no increment */
    ASSERT_TRUE(dyn_schedule_valid(&s));
    s = qa_sched;
    s.cycles = 0;
    ASSERT_TRUE(!dyn_schedule_valid(&s));
    s = qa_sched;
    s.max_width = DYN_MAX_WIDTH + 1;
    ASSERT_TRUE(!dyn_schedule_valid(&s));
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_schedule_codec(void)
{
    uint8_t wire[DYN_SCHEDULE_WIRE_LEN];
    struct dyn_schedule out;
    char name[DYN_XATTR_NAME_MAX];

    fprintf(stdout, "  schedule_codec:                   ");
    ASSERT_TRUE(dyn_schedule_encode(&qa_sched, wire));
    ASSERT_TRUE(dyn_schedule_decode(wire, sizeof(wire), &out));
    ASSERT_EQ(memcmp(&out, &qa_sched, sizeof(out)), 0);
    ASSERT_TRUE(!dyn_schedule_decode(wire, sizeof(wire) - 1, &out));
    wire[3] = '2';
    ASSERT_TRUE(!dyn_schedule_decode(wire, sizeof(wire), &out));
    ASSERT_TRUE(dyn_schedule_name(7, name, sizeof(name)));
    ASSERT_EQ(strcmp(name, "system.lattice.dyn.sched7"), 0);
    ASSERT_TRUE(!dyn_schedule_name(0, name, sizeof(name)));
    ASSERT_TRUE(!dyn_schedule_name(32, name, sizeof(name)));
    ASSERT_TRUE(!dyn_schedule_name(7, name, 8));
    fprintf(stdout, "PASS\n");
    passed++;
}

/* ---- geometry word ---------------------------------------------------- */

static void test_word_round_trip(void)
{
    uint32_t word = 0;
    uint64_t t = 0;
    uint64_t u = 0;
    uint32_t code = 0;

    fprintf(stdout, "  word_round_trip:                  ");
    ASSERT_TRUE(dyn_word_encode(8 * MIB, (uint32_t)MIB, 7, &word));
    ASSERT_TRUE((word & ~MDS_IFLAG_DYN_WORD_MASK) == 0U);
    ASSERT_TRUE(dyn_flags_marked(word));
    /* Other inode flag bits survive next to the word. */
    ASSERT_TRUE(dyn_word_decode(word | MDS_IFLAG_INLINE_STRIPE, &t, &u, &code));
    ASSERT_EQ(t, 8 * MIB);
    ASSERT_EQ(u, (uint32_t)MIB);
    ASSERT_EQ(code, 7U);
    /* Extremes of the fields. */
    ASSERT_TRUE(dyn_word_encode(64 * 1024, 4096, 1, &word));
    ASSERT_TRUE(dyn_word_decode(word, &t, &u, &code));
    ASSERT_EQ(t, 64 * 1024ULL);
    ASSERT_EQ(u, 4096U);
    ASSERT_EQ(code, 1U);
    ASSERT_TRUE(dyn_word_encode(1ULL << 47, 1U << 31, 31, &word));
    ASSERT_TRUE(dyn_word_decode(word, &t, &u, &code));
    ASSERT_EQ(t, 1ULL << 47);
    ASSERT_EQ(u, 1U << 31);
    ASSERT_EQ(code, 31U);
    /* Units above 32 bits: 64 GiB and the build limit, 1 TiB. */
    ASSERT_TRUE(dyn_word_encode(1ULL << 36, 1ULL << 36, 7, &word));
    ASSERT_TRUE(dyn_word_decode(word, &t, &u, &code));
    ASSERT_EQ(t, 1ULL << 36);
    ASSERT_EQ(u, 1ULL << 36);
    ASSERT_TRUE(dyn_word_encode(1ULL << 40, MDS_STRIPE_UNIT_MAX_LIMIT, 7,
                                &word));
    ASSERT_TRUE(dyn_word_decode(word, &t, &u, &code));
    ASSERT_EQ(u, MDS_STRIPE_UNIT_MAX_LIMIT);
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_word_rejects(void)
{
    uint32_t word = 0;
    uint64_t t = 0;
    uint64_t u = 0;
    uint32_t code = 0;

    fprintf(stdout, "  word_rejects:                     ");
    ASSERT_TRUE(!dyn_word_encode(8 * MIB, (uint32_t)MIB, 0, &word));
    ASSERT_TRUE(!dyn_word_encode(8 * MIB, (uint32_t)MIB, 32, &word));
    ASSERT_TRUE(!dyn_word_encode(3 * MIB, (uint32_t)MIB, 7, &word));   /* T not pow2 */
    ASSERT_TRUE(!dyn_word_encode(8 * MIB, 3U << 20, 7, &word));        /* U not pow2 */
    ASSERT_TRUE(!dyn_word_encode(MIB, 2 * (uint32_t)MIB, 7, &word));   /* U > T */
    ASSERT_TRUE(!dyn_word_encode(32 * 1024, 4096, 7, &word));          /* T < 64 KiB */
    ASSERT_TRUE(!dyn_word_encode(8 * MIB, 2048, 7, &word));            /* U < 4 KiB */
    ASSERT_TRUE(!dyn_word_encode(1ULL << 48, (uint32_t)MIB, 7, &word)); /* T too big */
    /* U above the build limit (2 TiB): refused by the encoder, and a
     * word carrying that code is refused by the decoder -- the way a
     * binary with a lower limit refuses a wider file. */
    ASSERT_TRUE(!dyn_word_encode(1ULL << 41, 1ULL << 41, 7, &word));
    ASSERT_TRUE(dyn_word_encode(1ULL << 40, 1ULL << 40, 7, &word));
    word = (word & ~(DYN_WORD_FIELD_MASK << DYN_WORD_LOG2U_SHIFT)) |
           ((41U - DYN_LOG2U_BASE) << DYN_WORD_LOG2U_SHIFT);
    ASSERT_TRUE(!dyn_word_decode(word, &t, &u, &code));
    ASSERT_TRUE(!dyn_word_decode(MDS_IFLAG_INLINE_STRIPE, &t, &u, &code)); /* no marker */
    ASSERT_TRUE(!dyn_word_decode(MDS_IFLAG_DYN_STRIPE, &t, &u, &code));    /* code 0 */
    fprintf(stdout, "PASS\n");
    passed++;
}

/* ---- regions ---------------------------------------------------------- */

static void test_region_table(void)
{
    struct dyn_geom g;
    uint64_t start = 0;
    uint64_t end = 0;
    uint32_t width = 0;

    fprintf(stdout, "  region_table:                     ");
    ASSERT_TRUE(qa_geom(&g, 0));
    ASSERT_EQ(dyn_region_count(&g), 5U);
    ASSERT_TRUE(dyn_region_bounds(&g, 0, &start, &end, &width));
    ASSERT_EQ(start, 0U);
    ASSERT_EQ(end, 8 * MIB);
    ASSERT_EQ(width, 1U);
    ASSERT_TRUE(dyn_region_bounds(&g, 1, &start, &end, &width));
    ASSERT_EQ(start, 8 * MIB);
    ASSERT_EQ(end, 40 * MIB);
    ASSERT_EQ(width, 4U);
    ASSERT_TRUE(dyn_region_bounds(&g, 2, &start, &end, &width));
    ASSERT_EQ(start, 40 * MIB);
    ASSERT_EQ(end, 104 * MIB);
    ASSERT_EQ(width, 8U);
    ASSERT_TRUE(dyn_region_bounds(&g, 3, &start, &end, &width));
    ASSERT_EQ(start, 104 * MIB);
    ASSERT_EQ(end, 200 * MIB);
    ASSERT_EQ(width, 12U);
    ASSERT_TRUE(dyn_region_bounds(&g, 4, &start, &end, &width));
    ASSERT_EQ(start, 200 * MIB);
    ASSERT_EQ(end, UINT64_MAX);
    ASSERT_EQ(width, 16U);
    ASSERT_TRUE(!dyn_region_bounds(&g, 5, &start, &end, &width));
    ASSERT_EQ(dyn_region_of(&g, 0), 0U);
    ASSERT_EQ(dyn_region_of(&g, 8 * MIB - 1), 0U);
    ASSERT_EQ(dyn_region_of(&g, 8 * MIB), 1U);
    ASSERT_EQ(dyn_region_of(&g, 40 * MIB - 1), 1U);
    ASSERT_EQ(dyn_region_of(&g, 40 * MIB), 2U);
    ASSERT_EQ(dyn_region_of(&g, 199 * MIB), 3U);
    ASSERT_EQ(dyn_region_of(&g, 200 * MIB), 4U);
    ASSERT_EQ(dyn_region_of(&g, UINT64_MAX - 2), 4U);
    /* Slot = absolute stripe index modulo the region width. */
    ASSERT_EQ(dyn_slot_of(&g, 1, 9 * MIB), 1U);
    ASSERT_EQ(dyn_slot_of(&g, 1, 11 * MIB + 5), 3U);
    ASSERT_EQ(dyn_slot_of(&g, 2, 40 * MIB), 0U);
    ASSERT_EQ(dyn_slot_of(&g, 3, 104 * MIB), 104U % 12U);
    ASSERT_EQ(dyn_slot_of(&g, 0, 3 * MIB), 0U);
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_single_transition(void)
{
    struct dyn_schedule s = { .first_width = 4, .increment = 0,
                              .max_width = 4, .cycles = 1 };
    struct dyn_geom g;
    uint32_t word = 0;
    uint64_t start = 0;
    uint64_t end = 0;
    uint32_t width = 0;

    fprintf(stdout, "  single_transition:                ");
    ASSERT_TRUE(dyn_word_encode(8 * MIB, 65536, 2, &word));
    ASSERT_TRUE(dyn_geom_init(&g, word, &s));
    ASSERT_EQ(dyn_region_count(&g), 2U);
    ASSERT_TRUE(dyn_region_bounds(&g, 1, &start, &end, &width));
    ASSERT_EQ(start, 8 * MIB);
    ASSERT_EQ(end, UINT64_MAX);
    ASSERT_EQ(width, 4U);
    ASSERT_EQ(dyn_region_of(&g, 1ULL << 50), 1U);
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_geom_rejects(void)
{
    struct dyn_geom g;
    struct dyn_schedule s = qa_sched;
    uint32_t word = 0;

    fprintf(stdout, "  geom_rejects:                     ");
    ASSERT_TRUE(dyn_word_encode(8 * MIB, (uint32_t)MIB, 7, &word));
    ASSERT_TRUE(!dyn_geom_init(&g, word & ~MDS_IFLAG_DYN_STRIPE, &qa_sched));
    s.cycles = 0;
    ASSERT_TRUE(!dyn_geom_init(&g, word, &s));
    /* The largest geometry the limits allow still fits the offset
     * space (so the overflow guard in dyn_geom_init is defensive). */
    s.cycles = DYN_MAX_CYCLES;
    s.max_width = DYN_MAX_WIDTH;
    s.first_width = 1;
    s.increment = 1;
    ASSERT_TRUE(dyn_word_encode(1ULL << 47, 1U << 31, 7, &word));
    ASSERT_TRUE(dyn_geom_init(&g, word, &s));
    ASSERT_EQ(dyn_region_count(&g), DYN_MAX_WIDTH + 1U);
    {
        uint64_t start = 0;
        uint64_t end = 0;

        ASSERT_TRUE(dyn_region_bounds(&g, DYN_MAX_WIDTH, &start, &end, NULL));
        ASSERT_TRUE(start < (1ULL << 62));
        ASSERT_EQ(end, UINT64_MAX);
        ASSERT_EQ(dyn_region_of(&g, start - 1), DYN_MAX_WIDTH - 1U);
    }
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_slot_local_len(void)
{
    struct dyn_geom g;

    fprintf(stdout, "  slot_local_len:                   ");
    ASSERT_TRUE(qa_geom(&g, 0));
    /* Region 1 = [8, 40) MiB, width 4: units 8..39, slot = unit mod 4. */
    ASSERT_EQ(dyn_slot_local_len(&g, 1, 0, 10 * MIB), 9 * MIB);   /* unit 8 */
    ASSERT_EQ(dyn_slot_local_len(&g, 1, 1, 10 * MIB), 10 * MIB);  /* unit 9 */
    ASSERT_EQ(dyn_slot_local_len(&g, 1, 2, 10 * MIB), 0U);        /* unit 6 < 8 */
    ASSERT_EQ(dyn_slot_local_len(&g, 1, 3, 10 * MIB), 0U);
    ASSERT_EQ(dyn_slot_local_len(&g, 1, 1, 9 * MIB + 1), 9 * MIB + 1);
    ASSERT_EQ(dyn_slot_local_len(&g, 1, 0, 8 * MIB), 0U);         /* size at start */
    ASSERT_EQ(dyn_slot_local_len(&g, 1, 0, 300 * MIB), 37 * MIB); /* unit 36 */
    ASSERT_EQ(dyn_slot_local_len(&g, 1, 3, 300 * MIB), 40 * MIB); /* unit 39 */
    ASSERT_EQ(dyn_slot_local_len(&g, 2, 7, 41 * MIB), 0U);        /* unit 40 is slot 0 */
    ASSERT_EQ(dyn_slot_local_len(&g, 2, 0, 41 * MIB), 41 * MIB);
    ASSERT_EQ(dyn_slot_local_len(&g, 4, 15, UINT64_MAX), UINT64_MAX); /* saturates */
    ASSERT_EQ(dyn_slot_local_len(&g, 1, 4, 10 * MIB), 0U);        /* no such slot */
    fprintf(stdout, "PASS\n");
    passed++;
}

/* ---- grants ----------------------------------------------------------- */

static void test_grant_region0(void)
{
    struct dyn_geom g;
    uint32_t r = 99;
    uint64_t off = 0;
    uint64_t len = 0;

    fprintf(stdout, "  grant_region0:                    ");
    ASSERT_TRUE(qa_geom(&g, 0));
    ASSERT_EQ(dyn_select_grant(&g, 0, 4096, 64 * MIB, 0, 0, &r, &off, &len),
              DYN_RANGE_OK);
    ASSERT_EQ(r, 0U);
    ASSERT_EQ(off, 0U);
    ASSERT_EQ(len, 8 * MIB);
    /* A writeback request anywhere in region 0 gets the same window. */
    ASSERT_EQ(dyn_select_grant(&g, 7 * MIB, UINT64_MAX, 64 * MIB, 0, 0, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_EQ(off, 0U);
    ASSERT_EQ(len, 8 * MIB);
    /* Hint split at 1 MiB. */
    ASSERT_EQ(dyn_select_grant(&g, 0, 4096, 64 * MIB, MIB, 0, &r, &off, &len),
              DYN_RANGE_OK);
    ASSERT_EQ(off, 0U);
    ASSERT_EQ(len, MIB);
    ASSERT_EQ(dyn_select_grant(&g, MIB, 4096, 64 * MIB, MIB, 0, &r, &off, &len),
              DYN_RANGE_OK);
    ASSERT_EQ(off, MIB);
    ASSERT_EQ(len, 7 * MIB);
    /* minlength crossing the split is refused; without the hint it fits. */
    ASSERT_EQ(dyn_select_grant(&g, MIB - 2048, 4096, 64 * MIB, MIB, 0, &r, &off,
                               &len), DYN_RANGE_BADLAYOUT);
    ASSERT_EQ(dyn_select_grant(&g, MIB - 2048, 4096, 64 * MIB, 0, 0, &r, &off,
                               &len), DYN_RANGE_OK);
    /* A hint that is not a multiple of U or not below T is ignored. */
    ASSERT_EQ(dyn_select_grant(&g, 0, 4096, 64 * MIB, MIB + 4096, 0, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_EQ(len, 8 * MIB);
    ASSERT_EQ(dyn_select_grant(&g, 0, 4096, 64 * MIB, 8 * MIB, 0, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_EQ(len, 8 * MIB);
    /* minlength beyond the region end. */
    ASSERT_EQ(dyn_select_grant(&g, 7 * MIB, 2 * MIB, 64 * MIB, 0, 0, &r, &off,
                               &len), DYN_RANGE_BADLAYOUT);
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_grant_bounded(void)
{
    struct dyn_geom g;
    uint32_t r = 99;
    uint64_t off = 0;
    uint64_t len = 0;

    fprintf(stdout, "  grant_bounded:                    ");
    ASSERT_TRUE(qa_geom(&g, 0));
    ASSERT_EQ(dyn_select_grant(&g, 20 * MIB, 4096, 64 * MIB, 0, 0, &r, &off, &len),
              DYN_RANGE_OK);
    ASSERT_EQ(r, 1U);
    ASSERT_EQ(off, 8 * MIB);
    ASSERT_EQ(len, 32 * MIB);
    /* Lead 16 MiB: split at 24 MiB. */
    ASSERT_EQ(dyn_select_grant(&g, 20 * MIB, 4096, 64 * MIB, 0, 16 * MIB, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_EQ(off, 8 * MIB);
    ASSERT_EQ(len, 16 * MIB);
    ASSERT_EQ(dyn_select_grant(&g, 24 * MIB, 4096, 64 * MIB, 0, 16 * MIB, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_EQ(off, 24 * MIB);
    ASSERT_EQ(len, 16 * MIB);
    ASSERT_EQ(dyn_select_grant(&g, 24 * MIB - 2048, 4096, 64 * MIB, 0, 16 * MIB,
                               &r, &off, &len), DYN_RANGE_OK);
    ASSERT_EQ(off, 8 * MIB);          /* whole region: minlength crosses */
    ASSERT_EQ(len, 32 * MIB);
    /* A lead as long as the region, or unaligned, is ignored. */
    ASSERT_EQ(dyn_select_grant(&g, 20 * MIB, 4096, 64 * MIB, 0, 32 * MIB, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_EQ(len, 32 * MIB);
    ASSERT_EQ(dyn_select_grant(&g, 20 * MIB, 4096, 64 * MIB, 0, 16 * MIB + 4096,
                               &r, &off, &len), DYN_RANGE_OK);
    ASSERT_EQ(len, 32 * MIB);
    /* No requirement (UINT64_MAX) is fine; a crossing requirement is not. */
    ASSERT_EQ(dyn_select_grant(&g, 39 * MIB, UINT64_MAX, 64 * MIB, 0, 0, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_EQ(dyn_select_grant(&g, 39 * MIB, 2 * MIB, 64 * MIB, 0, 0, &r, &off,
                               &len), DYN_RANGE_BADLAYOUT);
    ASSERT_EQ(dyn_select_grant(&g, 150 * MIB, 4096, 64 * MIB, 0, 0, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_EQ(r, 3U);
    ASSERT_EQ(off, 104 * MIB);
    ASSERT_EQ(len, 96 * MIB);
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_grant_last(void)
{
    struct dyn_geom g;
    uint32_t r = 99;
    uint64_t off = 0;
    uint64_t len = 0;
    const uint64_t cap = 64ULL * 1024 * MIB;      /* 64 GiB */

    fprintf(stdout, "  grant_last:                       ");
    ASSERT_TRUE(qa_geom(&g, 0));
    ASSERT_EQ(dyn_select_grant(&g, 200 * MIB, 4096, cap, 0, 0, &r, &off, &len),
              DYN_RANGE_OK);
    ASSERT_EQ(r, 4U);
    ASSERT_EQ(off, 200 * MIB);
    ASSERT_EQ(len, cap);
    /* The next window starts where the previous one ends. */
    ASSERT_EQ(dyn_select_grant(&g, 200 * MIB + cap + 5, 4096, cap, 0, 0, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_EQ(off, 200 * MIB + cap);
    ASSERT_EQ(len, cap);
    /* max_grant is rounded down to the unit; at least one unit. */
    ASSERT_EQ(dyn_select_grant(&g, 200 * MIB, 4096, cap + 4096, 0, 0, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_EQ(len, cap);
    ASSERT_EQ(dyn_select_grant(&g, 200 * MIB, 4096, 100, 0, 0, &r, &off, &len),
              DYN_RANGE_OK);
    ASSERT_EQ(len, MIB);
    /* An oversized minlength is honoured in the open region. */
    ASSERT_EQ(dyn_select_grant(&g, 200 * MIB, 2 * cap, cap, 0, 0, &r, &off, &len),
              DYN_RANGE_OK);
    ASSERT_EQ(len, 2 * cap);
    /* Near the top of the offset space the grant saturates. */
    ASSERT_EQ(dyn_select_grant(&g, UINT64_MAX - 2, UINT64_MAX, cap, 0, 0, &r, &off,
                               &len), DYN_RANGE_OK);
    ASSERT_TRUE(off <= UINT64_MAX - 2);
    ASSERT_TRUE(off + len == UINT64_MAX - 1);
    ASSERT_EQ(dyn_select_grant(&g, UINT64_MAX - 1, 0, cap, 0, 0, &r, &off, &len),
              DYN_RANGE_INVAL);
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_grant_tail(void)
{
    struct dyn_geom g;

    fprintf(stdout, "  grant_tail:                       ");
    ASSERT_TRUE(qa_geom(&g, 0));
    ASSERT_TRUE(!dyn_grant_is_tail(&g, 1, 16 * MIB, 8 * MIB, 16 * MIB));
    ASSERT_TRUE(dyn_grant_is_tail(&g, 1, 16 * MIB, 24 * MIB, 16 * MIB));
    ASSERT_TRUE(dyn_grant_is_tail(&g, 1, 16 * MIB, 8 * MIB, 32 * MIB));
    ASSERT_TRUE(dyn_grant_is_tail(&g, 1, 0, 8 * MIB, 16 * MIB));
    ASSERT_TRUE(!dyn_grant_is_tail(&g, 0, 0, 0, 8 * MIB));
    ASSERT_TRUE(!dyn_grant_is_tail(&g, 4, 0, 200 * MIB, 64 * MIB));
    ASSERT_TRUE(!dyn_grant_is_tail(&g, 1, 16 * MIB, 24 * MIB, 0));
    fprintf(stdout, "PASS\n");
    passed++;
}

/* ---- record ----------------------------------------------------------- */

static struct dyn_region_record *sample_record(const struct dyn_geom *g)
{
    struct dyn_region_record *rec = dyn_record_alloc(g, 1);
    uint32_t s;

    if (rec == NULL) {
        return NULL;
    }
    rec->claim.mds_id = 2;
    rec->claim.boot_epoch = 0x1122334455667788ULL;
    rec->claim.seq = 9;
    for (s = 0; s < rec->width; s++) {
        rec->slots[s].ds_id = s;
        rec->slots[s].coord = (s == 0U) ? 0U : DYN_COORD_PRIVATE_MIN + s;
        rec->slots[s].fh_len = 16;
        memset(rec->slots[s].fh, (int)(0x10 + s), 16);
    }
    return rec;
}

static void test_record_round_trip(void)
{
    struct dyn_geom g;
    struct dyn_region_record *rec;
    struct dyn_region_record *back = NULL;
    uint8_t buf[1024];
    uint32_t len;
    char name[DYN_XATTR_NAME_MAX];

    fprintf(stdout, "  record_round_trip:                ");
    ASSERT_TRUE(qa_geom(&g, 0));
    rec = sample_record(&g);
    ASSERT_TRUE(rec != NULL);
    ASSERT_EQ(rec->width, 4U);
    ASSERT_EQ(rec->start, 8 * MIB);
    ASSERT_EQ(rec->end, 40 * MIB);
    ASSERT_EQ(dyn_record_wire_len(rec), 64U + 4U * (12U + 16U));
    len = dyn_record_encode(rec, &g, buf, sizeof(buf));
    ASSERT_EQ(len, 176U);
    /* The header bytes a 1 MiB-unit record carried before the unit was
     * widened (little-endian: magic, version 1, word, region 1, width
     * 4, unit 0x100000, start 8 MiB, end 40 MiB, claim mds 2, the
     * formerly reserved word at 44 = high word 0, epoch, seq 9). */
    {
        static const uint8_t header[64] = {
            'D', 'S', 'R', '1',  1, 0, 0, 0,
            0, 0, 0, 0,          1, 0, 0, 0,
            4, 0, 0, 0,          0x00, 0x00, 0x10, 0x00,
            0, 0, 0x80, 0, 0, 0, 0, 0,
            0, 0, 0x80, 0x02, 0, 0, 0, 0,
            2, 0, 0, 0,          0, 0, 0, 0,
            0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11,
            9, 0, 0, 0, 0, 0, 0, 0,
        };
        uint8_t expect[64];

        memcpy(expect, header, sizeof(expect));
        expect[8] = (uint8_t)(g.word & 0xFFU);
        expect[9] = (uint8_t)((g.word >> 8) & 0xFFU);
        expect[10] = (uint8_t)((g.word >> 16) & 0xFFU);
        expect[11] = (uint8_t)((g.word >> 24) & 0xFFU);
        ASSERT_EQ(memcmp(buf, expect, 64), 0);
    }
    ASSERT_EQ(dyn_record_decode(buf, len, &g, &back), MDS_OK);
    ASSERT_TRUE(back != NULL);
    ASSERT_EQ(back->region, 1U);
    ASSERT_EQ(back->claim.mds_id, 2U);
    ASSERT_EQ(back->claim.boot_epoch, 0x1122334455667788ULL);
    ASSERT_EQ(back->claim.seq, 9U);
    ASSERT_EQ(back->slots[3].ds_id, 3U);
    ASSERT_EQ(back->slots[3].coord, DYN_COORD_PRIVATE_MIN + 3U);
    ASSERT_EQ(back->slots[3].fh[0], 0x13);
    ASSERT_TRUE(dyn_record_same(rec, back, &g));
    back->claim.seq = 10;
    ASSERT_TRUE(!dyn_record_same(rec, back, &g));
    ASSERT_TRUE(dyn_record_name(1, name, sizeof(name)));
    ASSERT_EQ(strcmp(name, "system.lattice.dyn.p1"), 0);
    ASSERT_TRUE(!dyn_record_name(0, name, sizeof(name)));
    /* Too small a buffer. */
    ASSERT_EQ(dyn_record_encode(rec, &g, buf, 100), 0U);
    free(back);
    free(rec);
    /* A 64 GiB unit (T = U = 64 GiB, 4/4/16/8): the low word at 20 is
     * 0 and the high word at 44 is 16; a binary that knows only the
     * low word refuses the record (non-zero reserved word), this one
     * decodes it and the region bounds follow the wide unit. */
    {
        struct dyn_geom wide;
        uint32_t word = 0;
        uint64_t start = 0;
        uint64_t end = 0;

        ASSERT_TRUE(dyn_word_encode(1ULL << 36, 1ULL << 36, 7, &word));
        ASSERT_TRUE(dyn_geom_init(&wide, word, &qa_sched));
        ASSERT_EQ(wide.unit, 1ULL << 36);
        ASSERT_TRUE(dyn_region_bounds(&wide, 1, &start, &end, NULL));
        ASSERT_EQ(start, 1ULL << 36);
        ASSERT_EQ(end, (1ULL << 36) + 4ULL * (1ULL << 36) * 8ULL);
        rec = sample_record(&wide);
        ASSERT_TRUE(rec != NULL);
        len = dyn_record_encode(rec, &wide, buf, sizeof(buf));
        ASSERT_EQ(len, 176U);
        ASSERT_EQ(buf[20] | buf[21] | buf[22] | buf[23], 0U);
        ASSERT_EQ(buf[44], 16U);
        ASSERT_EQ(buf[45] | buf[46] | buf[47], 0U);
        back = NULL;
        ASSERT_EQ(dyn_record_decode(buf, len, &wide, &back), MDS_OK);
        ASSERT_TRUE(back != NULL);
        ASSERT_EQ(back->end, end);
        ASSERT_TRUE(dyn_record_same(rec, back, &wide));
        /* The same bytes against the 1 MiB geometry are foreign. */
        free(back);
        back = NULL;
        ASSERT_EQ(dyn_record_decode(buf, len, &g, &back), MDS_ERR_IO);
        free(rec);
    }
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_record_rejects(void)
{
    struct dyn_geom g;
    struct dyn_geom other;
    struct dyn_region_record *rec;
    struct dyn_region_record *back = NULL;
    uint8_t buf[1024];
    uint8_t bad[1024];
    uint32_t len;

    fprintf(stdout, "  record_rejects:                   ");
    ASSERT_TRUE(qa_geom(&g, 0));
    rec = sample_record(&g);
    ASSERT_TRUE(rec != NULL);
    len = dyn_record_encode(rec, &g, buf, sizeof(buf));
    ASSERT_EQ(len, 176U);
    /* Truncated. */
    ASSERT_EQ(dyn_record_decode(buf, len - 1, &g, &back), MDS_ERR_IO);
    ASSERT_TRUE(back == NULL);
    ASSERT_EQ(dyn_record_decode(buf, 63, &g, &back), MDS_ERR_IO);
    /* Trailing garbage. */
    ASSERT_EQ(dyn_record_decode(buf, len + 1, &g, &back), MDS_ERR_IO);
    /* Bad magic / version / word / unit / reserved. */
    memcpy(bad, buf, len); bad[0] = 'X';
    ASSERT_EQ(dyn_record_decode(bad, len, &g, &back), MDS_ERR_IO);
    memcpy(bad, buf, len); bad[4] = 2;
    ASSERT_EQ(dyn_record_decode(bad, len, &g, &back), MDS_ERR_IO);
    memcpy(bad, buf, len); bad[8] ^= 0x40;
    ASSERT_EQ(dyn_record_decode(bad, len, &g, &back), MDS_ERR_IO);
    memcpy(bad, buf, len); bad[44] = 1;
    ASSERT_EQ(dyn_record_decode(bad, len, &g, &back), MDS_ERR_IO);
    /* Wrong width / start / region. */
    memcpy(bad, buf, len); bad[16] = 8;
    ASSERT_EQ(dyn_record_decode(bad, len, &g, &back), MDS_ERR_IO);
    memcpy(bad, buf, len); bad[24] ^= 1;
    ASSERT_EQ(dyn_record_decode(bad, len, &g, &back), MDS_ERR_IO);
    memcpy(bad, buf, len); bad[12] = 9;
    ASSERT_EQ(dyn_record_decode(bad, len, &g, &back), MDS_ERR_IO);
    /* A record of a file with a different geometry is foreign. */
    {
        uint32_t word = 0;

        ASSERT_TRUE(dyn_word_encode(8 * MIB, 65536, 7, &word));
        ASSERT_TRUE(dyn_geom_init(&other, word, &qa_sched));
        ASSERT_EQ(dyn_record_decode(buf, len, &other, &back), MDS_ERR_IO);
    }
    /* Slot rules at encode time: coordinate band and handle length. */
    rec->slots[1].coord = 5;
    ASSERT_EQ(dyn_record_encode(rec, &g, buf, sizeof(buf)), 0U);
    rec->slots[1].coord = DYN_COORD_PRIVATE_MAX + 1;
    ASSERT_EQ(dyn_record_encode(rec, &g, buf, sizeof(buf)), 0U);
    rec->slots[1].coord = DYN_COORD_PRIVATE_MAX;
    rec->slots[0].coord = 1;
    ASSERT_EQ(dyn_record_encode(rec, &g, buf, sizeof(buf)), 0U);
    rec->slots[0].coord = 0;
    rec->slots[2].fh_len = 0;
    ASSERT_EQ(dyn_record_encode(rec, &g, buf, sizeof(buf)), 0U);
    rec->slots[2].fh_len = MDS_NFS_FH_MAX + 1;
    ASSERT_EQ(dyn_record_encode(rec, &g, buf, sizeof(buf)), 0U);
    rec->slots[2].fh_len = 16;
    ASSERT_TRUE(dyn_record_encode(rec, &g, buf, sizeof(buf)) == 176U);
    ASSERT_TRUE(dyn_record_alloc(&g, 0) == NULL);
    ASSERT_TRUE(dyn_record_alloc(&g, 5) == NULL);
    free(rec);
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_record_dup_and_fh_variety(void)
{
    struct dyn_geom g;
    struct dyn_region_record *rec;
    struct dyn_region_record *copy;
    struct dyn_region_record *back = NULL;
    uint8_t buf[2048];
    uint32_t len;

    fprintf(stdout, "  record_dup_and_fh_variety:        ");
    ASSERT_TRUE(qa_geom(&g, 0));
    rec = dyn_record_alloc(&g, 2);       /* width 8 */
    ASSERT_TRUE(rec != NULL);
    ASSERT_EQ(rec->width, 8U);
    for (uint32_t s = 0; s < rec->width; s++) {
        rec->slots[s].ds_id = 100 + s;
        rec->slots[s].coord = (s == 0U) ? 0U : 900U + s;
        rec->slots[s].fh_len = (s % 3U == 0U) ? MDS_NFS_FH_MAX : 20U + s;
        memset(rec->slots[s].fh, (int)s, rec->slots[s].fh_len);
    }
    copy = dyn_record_dup(rec);
    ASSERT_TRUE(copy != NULL);
    ASSERT_TRUE(dyn_record_same(rec, copy, &g));
    len = dyn_record_encode(copy, &g, buf, sizeof(buf));
    ASSERT_TRUE(len > 64U);
    ASSERT_EQ(dyn_record_decode(buf, len, &g, &back), MDS_OK);
    ASSERT_TRUE(dyn_record_same(back, rec, &g));
    ASSERT_EQ(back->slots[7].fh_len, 27U);
    ASSERT_EQ(back->slots[6].fh_len, (uint32_t)MDS_NFS_FH_MAX);
    ASSERT_TRUE(dyn_record_dup(NULL) == NULL);
    free(back);
    free(copy);
    free(rec);
    fprintf(stdout, "PASS\n");
    passed++;
}

/* ---- sentinel collisions ---------------------------------------------- */

/*
 * Repeat the engine's sentinel decision (grow_slot / grow_record_slots:
 * one byte at need = dyn_slot_local_len() when 0 < need < size) for
 * every published-region slot and every size on the unit grid, and
 * collect the distinct offsets where dyn_sentinel_collides() says the
 * unit at `need` is owned by the same slot index.  The expected sets are
 * the ones the PMDS handover established with the same geometry code
 * (sparse_odirect_findings.md section 6.1, evidence 08-lattice-
 * sentinel-offsets.txt): none for 4/4/16/8, 2/2/16/8, 4/1/16/8 and
 * 3/3/12/4; units 64 and 568 for 7/1/16/8; unit 16 for 3/1/8/4 (T 4 MiB)
 * and for 1/1/4/8; units 49 and 70 for 5/1/8/3 (T 16 MiB).
 */
static uint32_t collect_collisions(uint64_t threshold,
                                   const struct dyn_schedule *sched,
                                   uint64_t *units, uint32_t cap)
{
    struct dyn_geom g;
    uint32_t word = 0;
    uint32_t count;
    uint32_t found = 0;
    uint64_t last_start = 0;
    uint64_t size_limit;
    uint32_t region;

    if (!dyn_word_encode(threshold, (uint32_t)MIB, 7, &word) ||
        !dyn_geom_init(&g, word, sched)) {
        return UINT32_MAX;
    }
    count = dyn_region_count(&g);
    (void)dyn_region_bounds(&g, count - 1U, &last_start, NULL, NULL);
    size_limit = last_start + 4ULL * sched->max_width * MIB;
    for (region = 1; region < count; region++) {
        uint32_t width = 0;
        uint32_t slot;

        (void)dyn_region_bounds(&g, region, NULL, NULL, &width);
        for (slot = 0; slot < width; slot++) {
            uint64_t reported = UINT64_MAX;
            uint64_t size;

            for (size = MIB; size <= size_limit; size += MIB) {
                uint64_t need = dyn_slot_local_len(&g, region, slot, size);

                if (need == 0U || need >= size || need == reported) {
                    continue;
                }
                if (!dyn_sentinel_collides(&g, region, slot, need)) {
                    continue;
                }
                reported = need;
                if (found < cap) {
                    units[found] = need / MIB;
                }
                found++;
            }
        }
    }
    return found;
}

static void test_sentinel_collisions(void)
{
    static const struct {
        uint64_t threshold;
        struct dyn_schedule sched;
        uint32_t expected_count;
        uint64_t expected_units[2];
    } cases[] = {
        { 8 * MIB,  { 4, 4, 16, 8 }, 0, { 0, 0 } },
        { 8 * MIB,  { 2, 2, 16, 8 }, 0, { 0, 0 } },
        { 8 * MIB,  { 4, 1, 16, 8 }, 0, { 0, 0 } },
        { 8 * MIB,  { 3, 3, 12, 4 }, 0, { 0, 0 } },
        { 8 * MIB,  { 7, 1, 16, 8 }, 2, { 64, 568 } },
        { 4 * MIB,  { 3, 1, 8, 4 },  1, { 16, 0 } },
        { 8 * MIB,  { 1, 1, 4, 8 },  1, { 16, 0 } },
        { 16 * MIB, { 5, 1, 8, 3 },  2, { 49, 70 } },
    };
    size_t i;

    fprintf(stdout, "  sentinel_collisions:              ");
    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        uint64_t units[2] = { 0, 0 };
        uint32_t found = collect_collisions(cases[i].threshold,
                                            &cases[i].sched, units, 2);

        ASSERT_EQ(found, cases[i].expected_count);
        ASSERT_EQ(units[0], cases[i].expected_units[0]);
        ASSERT_EQ(units[1], cases[i].expected_units[1]);
    }
    /* The owner helper and the predicate on the 7/1/16/8 boundary:
     * unit 63 is slot 0 of region 1, unit 64 slot 0 of region 2; the
     * sentinel of (1, 0) at 64 MiB collides, that of (1, 1) at the
     * same offset (never a real sentinel) does not. */
    {
        struct dyn_geom g;
        struct dyn_schedule s = { 7, 1, 16, 8 };
        uint32_t word = 0;
        uint32_t r = 99;
        uint32_t sl = 99;

        ASSERT_TRUE(dyn_word_encode(8 * MIB, (uint32_t)MIB, 7, &word));
        ASSERT_TRUE(dyn_geom_init(&g, word, &s));
        dyn_unit_owner(&g, 63 * MIB, &r, &sl);
        ASSERT_EQ(r, 1U);
        ASSERT_EQ(sl, 0U);
        dyn_unit_owner(&g, 64 * MIB, &r, &sl);
        ASSERT_EQ(r, 2U);
        ASSERT_EQ(sl, 0U);
        ASSERT_TRUE(dyn_sentinel_collides(&g, 1, 0, 64 * MIB));
        ASSERT_TRUE(!dyn_sentinel_collides(&g, 1, 1, 64 * MIB));
        /* Inside a region the next unit is another slot's. */
        ASSERT_TRUE(!dyn_sentinel_collides(&g, 1, 0, 9 * MIB));
        /* A sentinel below its own region cannot occur: fail closed. */
        ASSERT_TRUE(dyn_sentinel_collides(&g, 2, 3, 20 * MIB));
        ASSERT_TRUE(dyn_sentinel_collides(NULL, 1, 0, 64 * MIB));
    }
    fprintf(stdout, "PASS\n");
    passed++;
}

/* ---- test-only fault specification (dyn_stripe.h) ---------------------- */

static void test_fault_spec(void)
{
    enum dyn_fault_kind kind = DYN_FAULT_PUBLISH_IO;
    uint32_t count = 99;

    fprintf(stdout, "  fault_spec:                       ");
    ASSERT_TRUE(dyn_stripe_fault_parse("lost_reply:1", &kind, &count));
    ASSERT_EQ(kind, DYN_FAULT_LOST_REPLY);
    ASSERT_EQ(count, 1U);
    ASSERT_TRUE(dyn_stripe_fault_parse("before_publish:3", &kind, &count));
    ASSERT_EQ(kind, DYN_FAULT_BEFORE_PUBLISH);
    ASSERT_EQ(count, 3U);
    ASSERT_TRUE(dyn_stripe_fault_parse("publish_io:1000", &kind, &count));
    ASSERT_EQ(kind, DYN_FAULT_PUBLISH_IO);
    ASSERT_EQ(count, 1000U);
    /* Rejected: unknown kind, missing or bad count, zero, too many,
     * trailing text, no colon, NULL. */
    ASSERT_TRUE(!dyn_stripe_fault_parse("bind_fail:1", &kind, &count));
    ASSERT_EQ(kind, DYN_FAULT_NONE);
    ASSERT_EQ(count, 0U);
    ASSERT_TRUE(!dyn_stripe_fault_parse("lost_reply:", &kind, &count));
    ASSERT_TRUE(!dyn_stripe_fault_parse("lost_reply:x", &kind, &count));
    ASSERT_TRUE(!dyn_stripe_fault_parse("lost_reply:0", &kind, &count));
    ASSERT_TRUE(!dyn_stripe_fault_parse("lost_reply:1001", &kind, &count));
    ASSERT_TRUE(!dyn_stripe_fault_parse("lost_reply:1x", &kind, &count));
    ASSERT_TRUE(!dyn_stripe_fault_parse("lost_reply", &kind, &count));
    ASSERT_TRUE(!dyn_stripe_fault_parse(":1", &kind, &count));
    ASSERT_TRUE(!dyn_stripe_fault_parse("lost_replyx:1", &kind, &count));
    ASSERT_TRUE(!dyn_stripe_fault_parse(NULL, &kind, &count));
    ASSERT_TRUE(!dyn_stripe_fault_parse("lost_reply:1", NULL, &count));
    fprintf(stdout, "PASS\n");
    passed++;
}

int main(void)
{
    fprintf(stdout, "test_dyn_stripe_geom:\n");
    test_schedule_validation();
    test_schedule_codec();
    test_word_round_trip();
    test_word_rejects();
    test_region_table();
    test_single_transition();
    test_geom_rejects();
    test_slot_local_len();
    test_grant_region0();
    test_grant_bounded();
    test_grant_last();
    test_grant_tail();
    test_record_round_trip();
    test_record_rejects();
    test_record_dup_and_fh_variety();
    test_sentinel_collisions();
    test_fault_spec();
    fprintf(stdout, "%d passed, %d failed\n", passed, failed);
    return failed == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}
