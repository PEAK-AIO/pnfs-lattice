/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * test_migration.c -- Unit tests for subtree migration.
 *
 * RonDB-native: tests migration chunk serialization (backend-neutral)
 * and migration state enum values.
 */

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "pnfs_mds.h"
#include "mds_catalogue.h"
#include "migration.h"

static int tests_run, tests_passed;
static int test_failed;   /* Set by ASSERT_* so RUN_TEST records it. */

#define ASSERT_EQ(a, b) do { \
    if ((a) != (b)) { \
        fprintf(stderr, "  FAIL %s:%d: %s (%d) != %s (%d)\n", \
                __FILE__, __LINE__, #a, (int)(a), #b, (int)(b)); \
        test_failed = 1; \
        return; \
    } \
} while (0)
#define ASSERT_TRUE(cond) do { \
    if (!(cond)) { \
        fprintf(stderr, "  FAIL %s:%d: !(%s)\n", __FILE__, __LINE__, #cond); \
        test_failed = 1; \
        return; \
    } \
} while (0)
/* A failed assertion must fail the suite: RUN_TEST previously
 * counted every test as passed because the ASSERT_* macros only
 * printed and returned, which let stale assertions rot silently. */
#define RUN_TEST(fn) do { \
    tests_run++; fprintf(stdout, "  %-50s", #fn); fflush(stdout); \
    test_failed = 0; \
    fn(); \
    if (test_failed == 0) { \
        tests_passed++; fprintf(stdout, "PASS\n"); \
    } else { \
        fprintf(stdout, "FAILED\n"); \
    } \
} while (0)

/** Test chunk serialization round-trip (no DB needed). */
static void test_chunk_serialize_roundtrip(void)
{
    struct mig_inode_chunk chunk;
    memset(&chunk, 0, sizeof(chunk));
    chunk.fileid = 42;
    chunk.inode.fileid = 42;
    chunk.inode.type = MDS_FTYPE_REG;
    chunk.inode.mode = 0644;
    chunk.inode.nlink = 1;

    void *buf = NULL;
    size_t len = 0;
    ASSERT_EQ(mig_chunk_serialise(&chunk, &buf, &len), 0);
    ASSERT_TRUE(buf != NULL);
    ASSERT_TRUE(len > 0);

    struct mig_inode_chunk got;
    memset(&got, 0, sizeof(got));
    ASSERT_EQ(mig_chunk_deserialise(buf, len, &got), 0);
    ASSERT_EQ(got.fileid, (uint64_t)42);
    ASSERT_EQ((int)got.inode.type, (int)MDS_FTYPE_REG);

    free(buf);
}

/**
 * The chunk's stripe unit is 64-bit in memory but 4 bytes on the wire:
 * the largest value that fits round-trips exactly, the first value that
 * does not is refused with -ERANGE (nothing allocated, nothing written).
 */
static void test_chunk_stripe_unit_wire_limit(void)
{
    struct mig_inode_chunk chunk;
    struct mig_inode_chunk got;
    struct mds_ds_map_entry entry;
    void *buf = NULL;
    size_t len = 0;

    memset(&entry, 0, sizeof(entry));
    entry.ds_id = 3;
    entry.nfs_fh_len = 4;
    memcpy(entry.nfs_fh, "\xDE\xAD\xBE\xEF", 4);

    memset(&chunk, 0, sizeof(chunk));
    chunk.fileid = 43;
    chunk.inode.fileid = 43;
    chunk.inode.type = MDS_FTYPE_REG;
    chunk.inode.nlink = 1;
    chunk.has_stripe_map = 1;
    chunk.stripe_map.stripe_count = 1;
    chunk.stripe_map.mirror_count = 1;
    chunk.stripe_map.entries = &entry;

    /* Largest unit the 4-byte field can carry. */
    chunk.stripe_map.stripe_unit = (uint64_t)UINT32_MAX;
    ASSERT_EQ(mig_chunk_serialise(&chunk, &buf, &len), 0);
    ASSERT_TRUE(buf != NULL);
    memset(&got, 0, sizeof(got));
    ASSERT_EQ(mig_chunk_deserialise(buf, len, &got), 0);
    ASSERT_TRUE(got.has_stripe_map);
    ASSERT_TRUE(got.stripe_map.stripe_unit == (uint64_t)UINT32_MAX);
    ASSERT_EQ(got.stripe_map.stripe_count, 1);
    ASSERT_TRUE(got.stripe_map.entries != NULL);
    ASSERT_EQ(got.stripe_map.entries[0].ds_id, 3);
    mig_chunk_free(&got);
    free(buf);
    buf = NULL;
    len = 0;

    /* One above: refused, the output stays untouched. */
    chunk.stripe_map.stripe_unit = (uint64_t)UINT32_MAX + 1U;
    ASSERT_EQ(mig_chunk_serialise(&chunk, &buf, &len), -ERANGE);
    ASSERT_TRUE(buf == NULL);
    ASSERT_EQ(len, 0);

    /* A 64 GiB unit (the lab's wide geometry) is refused the same way. */
    chunk.stripe_map.stripe_unit = 64ULL << 30;
    ASSERT_EQ(mig_chunk_serialise(&chunk, &buf, &len), -ERANGE);
    ASSERT_TRUE(buf == NULL);

    /* Without a stripe map the unit field is not on the wire at all. */
    chunk.has_stripe_map = 0;
    ASSERT_EQ(mig_chunk_serialise(&chunk, &buf, &len), 0);
    free(buf);
}

/** Test migration state enum values are distinct. */
static void test_migration_states(void)
{
    ASSERT_TRUE(MIG_IDLE != MIG_FREEZING);
    ASSERT_TRUE(MIG_FREEZING != MIG_STREAMING);
    ASSERT_TRUE(MIG_STREAMING != MIG_COMMITTING);
    ASSERT_TRUE(MIG_DONE != MIG_FAILED);
}

int main(void)
{
    fprintf(stdout, "test_migration (RonDB-native)\n");

    RUN_TEST(test_chunk_serialize_roundtrip);
    RUN_TEST(test_chunk_stripe_unit_wire_limit);
    RUN_TEST(test_migration_states);

    fprintf(stdout, "\n  %d/%d tests passed\n", tests_passed, tests_run);
    return (tests_passed == tests_run) ? 0 : 1;
}
