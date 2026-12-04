/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * test_proxy_io.c -- Unit tests for non-pNFS client proxy I/O.
 *
 * Uses temporary directories as simulated DS mounts so that the
 * proxy_read / proxy_write code exercises the full stripe-aware
 * and mirror-aware path without real NFS.
 */

#include <dirent.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include <inttypes.h>

#include "pnfs_mds.h"
#include "test_helpers.h"
#include "proxy_io.h"

/* ----------------------------------------------------------------------- */
/* Minimal test framework (same as other test files). */
/* ----------------------------------------------------------------------- */

static int tests_run    = 0;
static int tests_passed = 0;

#define RUN_TEST(fn) do {                                           \
    tests_run++;                                                     \
    fprintf(stdout, "  %-40s ", #fn);                                \
    fn();                                                            \
    tests_passed++;                                                  \
    fprintf(stdout, "PASS\n");                                       \
} while (0)

#define ASSERT_EQ(a, b) do {                                        \
    if ((a) != (b)) {                                                \
        fprintf(stderr, "FAIL at %s:%d: %s != %s\n",                \
                __FILE__, __LINE__, #a, #b);                         \
        exit(1);                                                     \
    }                                                                \
} while (0)

#define ASSERT_TRUE(cond) do {                                      \
    if (!(cond)) {                                                   \
        fprintf(stderr, "FAIL at %s:%d: !(%s)\n",                   \
                __FILE__, __LINE__, #cond);                          \
        exit(1);                                                     \
    }                                                                \
} while (0)

/* -----------------------------------------------------------------------
 * DB + temp dir helpers
 * ----------------------------------------------------------------------- */

static struct mds_catalogue *open_test_db(char **path_out)
{
    char *tpl = strdup("/tmp/test_proxy_XXXXXX");
    struct mds_catalogue *db = NULL;
    char db_path[4096];

    ASSERT_TRUE(tpl != NULL);
    ASSERT_TRUE(mkdtemp(tpl) != NULL);

    snprintf(db_path, sizeof(db_path), "%s/metadata.db", tpl);
    db = open_test_catalogue(); ASSERT_TRUE(db != NULL);

    *path_out = tpl;
    return db;
}

static void close_test_db(struct mds_catalogue *db, char *path)
{
    mds_catalogue_close(db);
    test_rm_rf(path);
    free(path);
}

/** Create a temp dir to act as a simulated DS mount. */
static char *make_ds_dir(void)
{
    char *tpl = strdup("/tmp/test_ds_XXXXXX");

    ASSERT_TRUE(tpl != NULL);
    ASSERT_TRUE(mkdtemp(tpl) != NULL);
    return tpl;
}

static void rm_ds_dir(char *path)
{
    test_rm_rf(path);
    free(path);
}

/** Register a DS in the catalogue and create a stripe_map for fileid. */
static void setup_single_stripe(struct mds_catalogue *db,
                                uint32_t ds_id,
                                uint64_t fileid,
                                uint64_t stripe_unit)
{
    struct mds_cat_txn *txn = NULL;
    struct mds_ds_info info;
    struct mds_ds_map_entry entry;

    memset(&info, 0, sizeof(info));
    info.ds_id = ds_id;
    info.state = DS_ONLINE;
    info.port = 2049;
    snprintf(info.addr, sizeof(info.addr), "10.0.0.%u:/ds", ds_id);

    ASSERT_EQ(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn), MDS_OK);
    ASSERT_EQ(mds_cat_ds_put(db, txn, &info), MDS_OK);
    ASSERT_EQ(mds_cat_txn_commit(txn), 0);

    memset(&entry, 0, sizeof(entry));
    entry.ds_id = ds_id;
    entry.nfs_fh_len = 4;
    memcpy(entry.nfs_fh, "fake", 4);

    ASSERT_EQ(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn), MDS_OK);
    ASSERT_EQ(mds_cat_stripe_map_put(db, txn,
              fileid, 1, stripe_unit, 1, &entry), MDS_OK);
    ASSERT_EQ(mds_cat_txn_commit(txn), 0);
}

/** Register a 2-mirror stripe_map. */
static void setup_mirrored_stripe(struct mds_catalogue *db,
                                  uint32_t ds_id_a,
                                  uint32_t ds_id_b,
                                  uint64_t fileid,
                                  uint64_t stripe_unit)
{
    struct mds_cat_txn *txn = NULL;
    struct mds_ds_info info;
    struct mds_ds_map_entry entries[2];

    /* Register both DSs. */
    memset(&info, 0, sizeof(info));
    info.ds_id = ds_id_a;
    info.state = DS_ONLINE;
    info.port = 2049;
    snprintf(info.addr, sizeof(info.addr), "10.0.0.%u:/ds", ds_id_a);

    ASSERT_EQ(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn), MDS_OK);
    ASSERT_EQ(mds_cat_ds_put(db, txn, &info), MDS_OK);
    ASSERT_EQ(mds_cat_txn_commit(txn), 0);

    info.ds_id = ds_id_b;
    snprintf(info.addr, sizeof(info.addr), "10.0.0.%u:/ds", ds_id_b);

    ASSERT_EQ(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn), MDS_OK);
    ASSERT_EQ(mds_cat_ds_put(db, txn, &info), MDS_OK);
    ASSERT_EQ(mds_cat_txn_commit(txn), 0);

    /* 1 stripe, 2 mirrors. */
    memset(entries, 0, sizeof(entries));
    entries[0].ds_id = ds_id_a;
    entries[0].nfs_fh_len = 4;
    memcpy(entries[0].nfs_fh, "fk_a", 4);
    entries[1].ds_id = ds_id_b;
    entries[1].nfs_fh_len = 4;
    memcpy(entries[1].nfs_fh, "fk_b", 4);

    ASSERT_EQ(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn), MDS_OK);
    ASSERT_EQ(mds_cat_stripe_map_put(db, txn,
              fileid, 1, stripe_unit, 2, entries), MDS_OK);
    ASSERT_EQ(mds_cat_txn_commit(txn), 0);
}

/** Register a 2-stripe (1 mirror each) map on two DS mounts. */
static void setup_wide_stripe(struct mds_catalogue *db,
                              uint32_t ds0, uint32_t ds1,
                              uint64_t fileid,
                              uint64_t stripe_unit)
{
    struct mds_cat_txn *txn = NULL;
    struct mds_ds_info info;
    struct mds_ds_map_entry entries[2];

    memset(&info, 0, sizeof(info));
    info.ds_id = ds0;
    info.state = DS_ONLINE;
    info.port = 2049;
    snprintf(info.addr, sizeof(info.addr), "10.0.0.%u:/ds", ds0);
    ASSERT_EQ(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn), MDS_OK);
    ASSERT_EQ(mds_cat_ds_put(db, txn, &info), MDS_OK);
    ASSERT_EQ(mds_cat_txn_commit(txn), 0);

    memset(&info, 0, sizeof(info));
    info.ds_id = ds1;
    info.state = DS_ONLINE;
    info.port = 2049;
    snprintf(info.addr, sizeof(info.addr), "10.0.0.%u:/ds", ds1);
    ASSERT_EQ(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn), MDS_OK);
    ASSERT_EQ(mds_cat_ds_put(db, txn, &info), MDS_OK);
    ASSERT_EQ(mds_cat_txn_commit(txn), 0);

    memset(entries, 0, sizeof(entries));
    entries[0].ds_id = ds0;
    entries[1].ds_id = ds1;

    ASSERT_EQ(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn), MDS_OK);
    ASSERT_EQ(mds_cat_stripe_map_put(db, txn,
              fileid, 2, stripe_unit, 1, entries), MDS_OK);
    ASSERT_EQ(mds_cat_txn_commit(txn), 0);
}

/* -----------------------------------------------------------------------
 * test_proxy_read_write -- basic write then read round-trip
 * ----------------------------------------------------------------------- */

static void test_proxy_read_write(void)
{
    struct mds_catalogue *db;
    struct mds_proxy_ctx *proxy;
    char *db_path, *ds_path;
    uint64_t fileid = 100;
    uint32_t stripe_unit = 65536;
    const char *test_data = "hello proxy I/O!";
    uint32_t data_len = (uint32_t)strlen(test_data);
    uint8_t buf[256];
    uint32_t bytes;
    bool eof;

    db = open_test_db(&db_path);
    ds_path = make_ds_dir();

    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);

    setup_single_stripe(db, 1, fileid, stripe_unit);

    /* Ensure DS data file exists. */
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 1, fileid, 0, 0), MDS_OK);

    /* Write. */
    ASSERT_EQ(mds_proxy_write(proxy, (struct mds_catalogue *)db, fileid, 0,
              test_data, data_len, &bytes), MDS_OK);
    ASSERT_EQ(bytes, data_len);

    /* Read back. */
    memset(buf, 0, sizeof(buf));
    ASSERT_EQ(mds_proxy_read(proxy, (struct mds_catalogue *)db, fileid,
              data_len, 0, data_len, buf, &bytes, &eof), MDS_OK);
    ASSERT_EQ(bytes, data_len);
    ASSERT_EQ(memcmp(buf, test_data, data_len), 0);

    mds_proxy_ctx_destroy(proxy);
    close_test_db(db, db_path);
    rm_ds_dir(ds_path);
}

/* -----------------------------------------------------------------------
 * test_proxy_read_eof -- read past end of file
 * ----------------------------------------------------------------------- */

static void test_proxy_read_eof(void)
{
    struct mds_catalogue *db;
    struct mds_proxy_ctx *proxy;
    char *db_path, *ds_path;
    uint64_t fileid = 200;
    uint32_t stripe_unit = 65536;
    const char *test_data = "short";
    uint32_t data_len = (uint32_t)strlen(test_data);
    uint8_t buf[256];
    uint32_t bytes;
    bool eof;

    db = open_test_db(&db_path);
    ds_path = make_ds_dir();

    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);

    setup_single_stripe(db, 1, fileid, stripe_unit);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 1, fileid, 0, 0), MDS_OK);

    /* Write 5 bytes. */
    ASSERT_EQ(mds_proxy_write(proxy, (struct mds_catalogue *)db, fileid, 0,
              test_data, data_len, &bytes), MDS_OK);

    /* Read 256 bytes -- should get 5 + eof. */
    memset(buf, 0, sizeof(buf));
    ASSERT_EQ(mds_proxy_read(proxy, (struct mds_catalogue *)db, fileid,
              data_len, 0, 256, buf, &bytes, &eof), MDS_OK);
    ASSERT_EQ(bytes, data_len);
    ASSERT_TRUE(eof);
    ASSERT_EQ(memcmp(buf, test_data, data_len), 0);

    /* Read at offset past end -- 0 bytes + eof. */
    ASSERT_EQ(mds_proxy_read(proxy, (struct mds_catalogue *)db, fileid,
              data_len, 1000, 64, buf, &bytes, &eof), MDS_OK);
    ASSERT_EQ(bytes, (uint32_t)0);
    ASSERT_TRUE(eof);

    mds_proxy_ctx_destroy(proxy);
    close_test_db(db, db_path);
    rm_ds_dir(ds_path);
}

/* -----------------------------------------------------------------------
 * test_proxy_mirror_write -- 2-mirror write, both files get data
 * ----------------------------------------------------------------------- */

static void test_proxy_mirror_write(void)
{
    struct mds_catalogue *db;
    struct mds_proxy_ctx *proxy;
    char *db_path, *ds_a_path, *ds_b_path;
    uint64_t fileid = 300;
    uint32_t stripe_unit = 65536;
    const char *test_data = "mirrored data 42";
    uint32_t data_len = (uint32_t)strlen(test_data);
    uint32_t bytes;
    char file_a[4200], file_b[4200];
    uint8_t buf_a[256], buf_b[256];
    FILE *f;

    db = open_test_db(&db_path);
    ds_a_path = make_ds_dir();
    ds_b_path = make_ds_dir();

    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 10, ds_a_path), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 20, ds_b_path), MDS_OK);

    setup_mirrored_stripe(db, 10, 20, fileid, stripe_unit);

    /* Ensure both mirror data files exist. */
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 10, fileid, 0, 0), MDS_OK);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 20, fileid, 0, 1), MDS_OK);

    /* Write -- should go to both mirrors. */
    ASSERT_EQ(mds_proxy_write(proxy, (struct mds_catalogue *)db, fileid, 0,
              test_data, data_len, &bytes), MDS_OK);
    ASSERT_EQ(bytes, data_len);

    /* Verify mirror 0 (DS A) directly via file I/O. */
    snprintf(file_a, sizeof(file_a),
             "%s/data/%" PRIu64 "_0_0", ds_a_path, fileid);
    f = fopen(file_a, "rb");
    ASSERT_TRUE(f != NULL);
    memset(buf_a, 0, sizeof(buf_a));
    ASSERT_EQ(fread(buf_a, 1, data_len, f), (size_t)data_len);
    fclose(f);
    ASSERT_EQ(memcmp(buf_a, test_data, data_len), 0);

    /* Verify mirror 1 (DS B). */
    snprintf(file_b, sizeof(file_b),
             "%s/data/%" PRIu64 "_0_1", ds_b_path, fileid);
    f = fopen(file_b, "rb");
    ASSERT_TRUE(f != NULL);
    memset(buf_b, 0, sizeof(buf_b));
    ASSERT_EQ(fread(buf_b, 1, data_len, f), (size_t)data_len);
    fclose(f);
    ASSERT_EQ(memcmp(buf_b, test_data, data_len), 0);

    mds_proxy_ctx_destroy(proxy);
    close_test_db(db, db_path);
    rm_ds_dir(ds_a_path);
    rm_ds_dir(ds_b_path);
}

/* -----------------------------------------------------------------------
 * test_proxy_sparse_stripe_addr -- wide-stripe proxy write lands at the
 * LOGICAL offset in the stripe DS file (not densely packed at 0).
 * ----------------------------------------------------------------------- */

static void test_proxy_sparse_stripe_addr(void)
{
    struct mds_catalogue *db;
    struct mds_proxy_ctx *proxy;
    char *db_path, *ds0_path, *ds1_path;
    uint64_t fileid = 400;
    uint32_t stripe_unit = 4096;
    const char *payload = "sparse-stripe";
    uint32_t data_len = (uint32_t)strlen(payload);
    uint64_t off = (uint64_t)stripe_unit; /* stripe 1 of 2 */
    uint32_t bytes;
    char path[4200];
    uint8_t at_logical[32], at_dense[32];
    FILE *f;
    size_t n;

    db = open_test_db(&db_path);
    ds0_path = make_ds_dir();
    ds1_path = make_ds_dir();

    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds0_path), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 2, ds1_path), MDS_OK);

    setup_wide_stripe(db, 1, 2, fileid, stripe_unit);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 1, fileid, 0, 0), MDS_OK);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 2, fileid, 1, 0), MDS_OK);

    ASSERT_EQ(mds_proxy_write(proxy, (struct mds_catalogue *)db, fileid, off,
              payload, data_len, &bytes), MDS_OK);
    ASSERT_EQ(bytes, data_len);

    /* Stripe 1 lives on DS 2 as {fileid}_1_0. */
    snprintf(path, sizeof(path), "%s/data/%" PRIu64 "_1_0", ds1_path, fileid);
    f = fopen(path, "rb");
    ASSERT_TRUE(f != NULL);

    /* Sparse: data at logical offset. */
    ASSERT_EQ(fseek(f, (long)off, SEEK_SET), 0);
    memset(at_logical, 0, sizeof(at_logical));
    n = fread(at_logical, 1, data_len, f);
    ASSERT_EQ(n, (size_t)data_len);
    ASSERT_EQ(memcmp(at_logical, payload, data_len), 0);

    /* Dense packing would have put the first stripe-1 unit at local 0. */
    ASSERT_EQ(fseek(f, 0, SEEK_SET), 0);
    memset(at_dense, 0xFF, sizeof(at_dense));
    n = fread(at_dense, 1, data_len, f);
    ASSERT_TRUE(n == 0 || memcmp(at_dense, payload, data_len) != 0);
    fclose(f);

    mds_proxy_ctx_destroy(proxy);
    close_test_db(db, db_path);
    rm_ds_dir(ds0_path);
    rm_ds_dir(ds1_path);
}

/* ----------------------------------------------------------------------- */
/* test_proxy_read_sparse_holes -- short DS reads are in-range holes that
 * do not hide data stored in a later stripe unit. */
/* ----------------------------------------------------------------------- */

static void test_proxy_read_sparse_holes(void)
{
    struct mds_catalogue *db;
    struct mds_proxy_ctx *proxy;
    char *db_path, *ds0_path, *ds1_path;
    const uint64_t fileid = 450;
    const uint32_t stripe_unit = 16;
    const uint64_t read_offset = 8;
    const uint64_t data_offset = (uint64_t)stripe_unit * 3;
    const char *payload = "later";
    const uint32_t payload_len = (uint32_t)strlen(payload);
    const uint64_t logical_size = data_offset + payload_len;
    uint8_t buf[64];
    uint32_t bytes;
    uint64_t index;
    bool eof;

    db = open_test_db(&db_path);
    ds0_path = make_ds_dir();
    ds1_path = make_ds_dir();

    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds0_path), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 2, ds1_path), MDS_OK);
    setup_wide_stripe(db, 1, 2, fileid, stripe_unit);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 1, fileid, 0, 0), MDS_OK);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 2, fileid, 1, 0), MDS_OK);
    ASSERT_EQ(mds_proxy_write(proxy, db, fileid, data_offset,
              payload, payload_len, &bytes), MDS_OK);

    memset(buf, 0xFF, sizeof(buf));
    ASSERT_EQ(mds_proxy_read(proxy, db, fileid, logical_size, read_offset,
              (uint32_t)(logical_size - read_offset), buf, &bytes, &eof),
              MDS_OK);
    ASSERT_EQ(bytes, (uint32_t)(logical_size - read_offset));
    ASSERT_TRUE(eof);
    for (index = 0; index < data_offset - read_offset; index++) {
        ASSERT_EQ(buf[index], (uint8_t)0);
    }
    ASSERT_EQ(memcmp(buf + data_offset - read_offset, payload, payload_len), 0);

    mds_proxy_ctx_destroy(proxy);
    close_test_db(db, db_path);
    rm_ds_dir(ds0_path);
    rm_ds_dir(ds1_path);
}

/* ----------------------------------------------------------------------- */
/* test_proxy_read_mirror_failover -- an unreadable primary mirror does not
 * prevent a logical-size-bounded read from a healthy mirror. */
/* ----------------------------------------------------------------------- */

static void test_proxy_read_mirror_failover(void)
{
    struct mds_catalogue *db;
    struct mds_proxy_ctx *proxy;
    char *db_path, *ds_a_path, *ds_b_path;
    const uint64_t fileid = 460;
    const uint32_t stripe_unit = 4096;
    const char *payload = "healthy mirror";
    const uint32_t payload_len = (uint32_t)strlen(payload);
    uint8_t buf[32];
    uint32_t bytes;
    bool eof;

    db = open_test_db(&db_path);
    ds_a_path = make_ds_dir();
    ds_b_path = make_ds_dir();

    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 10, ds_a_path), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 20, ds_b_path), MDS_OK);
    setup_mirrored_stripe(db, 10, 20, fileid, stripe_unit);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 20, fileid, 0, 1), MDS_OK);
    ASSERT_EQ(mds_proxy_write_direct(proxy, 20, fileid, 0, 1, 0,
              payload, payload_len), MDS_OK);

    memset(buf, 0, sizeof(buf));
    ASSERT_EQ(mds_proxy_read(proxy, db, fileid, payload_len, 0, payload_len,
              buf, &bytes, &eof), MDS_OK);
    ASSERT_EQ(bytes, payload_len);
    ASSERT_TRUE(eof);
    ASSERT_EQ(memcmp(buf, payload, payload_len), 0);

    mds_proxy_ctx_destroy(proxy);
    close_test_db(db, db_path);
    rm_ds_dir(ds_a_path);
    rm_ds_dir(ds_b_path);
}

/* ----------------------------------------------------------------------- */
/* test_proxy_wide_unit_boundary -- a two-stripe file with a 64 GiB unit.
 *
 * Writes straddling the 64 GiB and 128 GiB boundaries land in both
 * objects at their logical (sparse) offsets and read back byte for
 * byte; a hole between them reads as zeros in range.  The second half
 * of each write starts exactly at a boundary, where the rest of the
 * unit is a whole 64 GiB: the former 32-bit clamp of that remainder
 * made the chunk 0 and the loop endless, so the test is bounded by an
 * alarm.  Only the written pages are allocated (sparse objects). */
/* ----------------------------------------------------------------------- */

static void verify_object_bytes(const char *ds_path, uint64_t fileid,
                                uint32_t stripe, uint64_t local_off,
                                const uint8_t *expect, size_t len)
{
    char path[4200];
    uint8_t got[4096];
    FILE *rfp;

    ASSERT_TRUE(len <= sizeof(got));
    snprintf(path, sizeof(path), "%s/data/%" PRIu64 "_%u_0",
             ds_path, fileid, stripe);
    rfp = fopen(path, "rb");
    ASSERT_TRUE(rfp != NULL);
    ASSERT_EQ(fseeko(rfp, (off_t)local_off, SEEK_SET), 0);
    ASSERT_EQ(fread(got, 1, len, rfp), len);
    fclose(rfp);
    ASSERT_EQ(memcmp(got, expect, len), 0);
}

static void test_proxy_wide_unit_boundary(void)
{
    struct mds_catalogue *db;
    struct mds_proxy_ctx *proxy;
    char *db_path, *ds0_path, *ds1_path;
    const uint64_t fileid = 470;
    const uint64_t stripe_unit = 64ULL << 30;
    const uint64_t first = stripe_unit;          /* stripe 0 -> stripe 1 */
    const uint64_t second = 2U * stripe_unit;    /* stripe 1 -> stripe 0 */
    const uint32_t half = 4096;
    const uint64_t logical_size = second + half;
    uint8_t payload[2 * 4096];
    uint8_t buf[2 * 4096];
    uint32_t bytes;
    uint64_t index;
    bool eof;

    /* A regression of the chunk clamp loops forever: fail instead. */
    alarm(120);

    for (index = 0; index < sizeof(payload); index++) {
        payload[index] = (uint8_t)(index * 7U + 3U);
    }

    db = open_test_db(&db_path);
    ds0_path = make_ds_dir();
    ds1_path = make_ds_dir();

    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds0_path), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 2, ds1_path), MDS_OK);
    setup_wide_stripe(db, 1, 2, fileid, stripe_unit);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 1, fileid, 0, 0), MDS_OK);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 2, fileid, 1, 0), MDS_OK);

    /* Across 64 GiB: the first half ends stripe 0, the second half
     * starts stripe 1 at its boundary. */
    ASSERT_EQ(mds_proxy_write(proxy, db, fileid, first - half,
              payload, sizeof(payload), &bytes), MDS_OK);
    ASSERT_EQ(bytes, (uint32_t)sizeof(payload));
    /* Across 128 GiB: back from stripe 1 into stripe 0. */
    ASSERT_EQ(mds_proxy_write(proxy, db, fileid, second - half,
              payload, sizeof(payload), &bytes), MDS_OK);
    ASSERT_EQ(bytes, (uint32_t)sizeof(payload));

    /* Each half sits in its own object at the logical offset. */
    verify_object_bytes(ds0_path, fileid, 0, first - half, payload, half);
    verify_object_bytes(ds1_path, fileid, 1, first, payload + half, half);
    verify_object_bytes(ds1_path, fileid, 1, second - half, payload, half);
    verify_object_bytes(ds0_path, fileid, 0, second, payload + half, half);

    /* Both writes read back through the proxy byte for byte. */
    memset(buf, 0xFF, sizeof(buf));
    ASSERT_EQ(mds_proxy_read(proxy, db, fileid, logical_size, first - half,
              (uint32_t)sizeof(buf), buf, &bytes, &eof), MDS_OK);
    ASSERT_EQ(bytes, (uint32_t)sizeof(buf));
    ASSERT_TRUE(!eof);
    ASSERT_EQ(memcmp(buf, payload, sizeof(payload)), 0);
    memset(buf, 0xFF, sizeof(buf));
    ASSERT_EQ(mds_proxy_read(proxy, db, fileid, logical_size, second - half,
              (uint32_t)sizeof(buf), buf, &bytes, &eof), MDS_OK);
    ASSERT_EQ(bytes, (uint32_t)sizeof(buf));
    ASSERT_TRUE(eof);
    ASSERT_EQ(memcmp(buf, payload, sizeof(payload)), 0);

    /* A hole inside stripe 1 (96 GiB) is an in-range zero read. */
    memset(buf, 0xFF, sizeof(buf));
    ASSERT_EQ(mds_proxy_read(proxy, db, fileid, logical_size, 96ULL << 30,
              half, buf, &bytes, &eof), MDS_OK);
    ASSERT_EQ(bytes, half);
    ASSERT_TRUE(!eof);
    for (index = 0; index < half; index++) {
        ASSERT_EQ(buf[index], (uint8_t)0);
    }

    alarm(0);
    mds_proxy_ctx_destroy(proxy);
    close_test_db(db, db_path);
    rm_ds_dir(ds0_path);
    rm_ds_dir(ds1_path);
}

/* -----------------------------------------------------------------------
 * File-handle extraction.  The payload of name_to_handle_at() on an NFS
 * mount is the Linux NFS client's export handle (fs/nfs/export.c,
 * nfs_encode_fh()): fileid hi/lo, i_mode & S_IFMT, struct nfs_fh
 * { u16 size; u8 data[]; } and zero padding to 4 bytes, all in host byte
 * order, with a handle type equal to the length in 32-bit words.
 * ----------------------------------------------------------------------- */

/** Build a handle exactly as nfs_encode_fh() does.  Returns its length;
 *  *type_out receives the type the kernel reports (length in words). */
static uint32_t mk_vfs_fh(uint8_t *buf, uint32_t cap,
                          const uint8_t *server_fh, uint16_t fh_size,
                          uint32_t inode_type, int *type_out)
{
    const uint32_t fileid_hi = 0;
    const uint32_t fileid_lo = 0x00da1b2cU;
    uint32_t words = 3U + (2U + (uint32_t)fh_size + 3U) / 4U;
    uint32_t len = words * 4U;

    ASSERT_TRUE(len <= cap);
    memset(buf, 0, len);
    memcpy(buf, &fileid_hi, sizeof(fileid_hi));
    memcpy(buf + 4, &fileid_lo, sizeof(fileid_lo));
    memcpy(buf + 8, &inode_type, sizeof(inode_type));
    memcpy(buf + 12, &fh_size, sizeof(fh_size));
    memcpy(buf + 14, server_fh, fh_size);
    *type_out = (int)words;
    return len;
}

/** Fill a server FH with a recognisable pattern and a given first byte. */
static void mk_server_fh(uint8_t *fh, uint16_t size, uint8_t first)
{
    for (uint16_t idx = 0; idx < size; idx++) {
        fh[idx] = (uint8_t)(0x40U + idx);
    }
    fh[0] = first;
}

/* test_extract_server_fh_sizes -- every DS FH size seen in practice is
 * accepted: ext4/XFS export roots (28, 32), sub-directory exports (36,
 * 40), NetApp ONTAP (44) and larger opaque handles up to the NFSv3
 * maximum (64).  Strict knfsd mode still pins the 0x01 first byte. */
static void test_extract_server_fh_sizes(void)
{
    static const uint16_t sizes[] = { 28, 32, 36, 40, 44, 48, 56, 60, 64 };
    uint8_t vfs[160];
    uint8_t server_fh[64];
    uint8_t out[128];
    uint32_t vlen;
    uint32_t olen;
    int type;

    for (size_t idx = 0; idx < sizeof(sizes) / sizeof(sizes[0]); idx++) {
        /* knfsd handle: version byte 0x01 first. */
        mk_server_fh(server_fh, sizes[idx], 0x01);
        vlen = mk_vfs_fh(vfs, sizeof(vfs), server_fh, sizes[idx],
                         (uint32_t)S_IFREG, &type);
        olen = 0;
        ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, type, false,
                                              out, sizeof(out), &olen), 0);
        ASSERT_EQ(olen, (uint32_t)sizes[idx]);
        ASSERT_EQ(memcmp(out, server_fh, sizes[idx]), 0);
        ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, type, true,
                                              out, sizeof(out), &olen), 0);

        /* Opaque third-party handle (NetApp n3_utility byte 0x22):
         * accepted by default, rejected only by strict knfsd mode. */
        mk_server_fh(server_fh, sizes[idx], 0x22);
        vlen = mk_vfs_fh(vfs, sizeof(vfs), server_fh, sizes[idx],
                         (uint32_t)S_IFREG, &type);
        olen = 0;
        ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, type, false,
                                              out, sizeof(out), &olen), 0);
        ASSERT_EQ(olen, (uint32_t)sizes[idx]);
        ASSERT_EQ(memcmp(out, server_fh, sizes[idx]), 0);
        ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, type, true,
                                              out, sizeof(out), &olen), -1);
    }
}

/* test_extract_server_fh_rejects -- each structural rule rejects on its
 * own, and a rejected call leaves the outputs untouched. */
static void test_extract_server_fh_rejects(void)
{
    uint8_t vfs[160];
    uint8_t server_fh[64];
    uint8_t out[128];
    const uint32_t sentinel = 0xdeadbeefU;
    uint32_t vlen;
    uint32_t olen = sentinel;
    uint32_t dir_type = (uint32_t)S_IFDIR;
    uint16_t size_field;
    int type;

    mk_server_fh(server_fh, 40, 0x01);
    vlen = mk_vfs_fh(vfs, sizeof(vfs), server_fh, 40, (uint32_t)S_IFREG, &type);
    ASSERT_EQ(vlen, 56U);
    ASSERT_EQ(type, 14);

    /* Type must equal the length in words: the old 12/13 allow-list and
     * local-filesystem types (e.g. 1 = FILEID_INO32_GEN) are refused. */
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, 13, false,
                                          out, sizeof(out), &olen), -1);
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, 15, false,
                                          out, sizeof(out), &olen), -1);
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, 1, false,
                                          out, sizeof(out), &olen), -1);
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, -1, false,
                                          out, sizeof(out), &olen), -1);

    /* Length: not a whole number of words, too short, too long. */
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen - 2, type, false,
                                          out, sizeof(out), &olen), -1);
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, 12, 3, false,
                                          out, sizeof(out), &olen), -1);
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, 132, 33, false,
                                          out, sizeof(out), &olen), -1);

    /* Embedded size must account for the whole length. */
    size_field = 36;
    memcpy(vfs + 12, &size_field, sizeof(size_field));
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, type, false,
                                          out, sizeof(out), &olen), -1);
    size_field = 0;
    memcpy(vfs + 12, &size_field, sizeof(size_field));
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, type, false,
                                          out, sizeof(out), &olen), -1);
    size_field = 40;
    memcpy(vfs + 12, &size_field, sizeof(size_field));

    /* Capacity smaller than the server FH. */
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, type, false,
                                          out, 32, &olen), -1);

    /* Only regular files are DS data files. */
    memcpy(vfs + 8, &dir_type, sizeof(dir_type));
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, type, false,
                                          out, sizeof(out), &olen), -1);

    /* NULL arguments. */
    ASSERT_EQ(mds_proxy_extract_server_fh(NULL, vlen, type, false,
                                          out, sizeof(out), &olen), -1);
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, type, false,
                                          NULL, sizeof(out), &olen), -1);
    ASSERT_EQ(mds_proxy_extract_server_fh(vfs, vlen, type, false,
                                          out, sizeof(out), NULL), -1);

    ASSERT_EQ(olen, sentinel);
}

/* test_ds_file_fh_lookup -- the lookup never creates a file, reports a
 * missing file or unregistered DS as NOTFOUND, and does not accept a
 * handle from a local (non-NFS) filesystem. */
static void test_ds_file_fh_lookup(void)
{
    struct mds_proxy_ctx *proxy;
    char *ds_path = make_ds_dir();
    char probe[4200];
    uint8_t fh[MDS_NFS_FH_MAX];
    uint32_t fh_len;
    enum mds_status st;

    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 7, ds_path), MDS_OK);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 7, 100, 0, 0), MDS_OK);

    fh_len = sizeof(fh);
    st = mds_proxy_ds_file_fh_lookup(proxy, 7, 100, 0, 0, fh, &fh_len);
    ASSERT_TRUE(st == MDS_ERR_NOSUPPORT || st == MDS_ERR_IO);

    fh_len = sizeof(fh);
    ASSERT_EQ(mds_proxy_ds_file_fh_lookup(proxy, 7, 101, 0, 0, fh, &fh_len),
              MDS_ERR_NOTFOUND);
    snprintf(probe, sizeof(probe), "%s/data/101_0_0", ds_path);
    ASSERT_TRUE(access(probe, F_OK) != 0);

    fh_len = sizeof(fh);
    ASSERT_EQ(mds_proxy_ds_file_fh_lookup(proxy, 8, 100, 0, 0, fh, &fh_len),
              MDS_ERR_NOTFOUND);
    fh_len = 0;
    ASSERT_EQ(mds_proxy_ds_file_fh_lookup(proxy, 7, 100, 0, 0, fh, &fh_len),
              MDS_ERR_INVAL);
    ASSERT_EQ(mds_proxy_ds_file_fh_lookup(NULL, 7, 100, 0, 0, fh, &fh_len),
              MDS_ERR_INVAL);

    mds_proxy_ctx_destroy(proxy);
    rm_ds_dir(ds_path);
}

/* -----------------------------------------------------------------------
 * main
 * ----------------------------------------------------------------------- */

/* -----------------------------------------------------------------------
 * Dynamic striping helpers: exclusive create, hard link, truncate-to.
 * A local directory stands in for the DS mount, so name_to_handle_at
 * yields a non-NFS handle: the exclusive create then cannot capture a
 * handle and must clean up after itself (the RPC fallback has no host).
 * ----------------------------------------------------------------------- */

static void test_proxy_dyn_helpers(void)
{
    struct mds_proxy_ctx *proxy = NULL;
    char *ds_path = make_ds_dir();
    char path[4096];
    struct stat st_a;
    struct stat st_b;
    uint8_t fh[MDS_NFS_FH_MAX];
    uint32_t fh_len = sizeof(fh);
    const uint64_t fileid = 9001;

    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 3, ds_path), MDS_OK);

    /* Unmounted DS ids are NOTFOUND for every helper. */
    ASSERT_EQ(mds_proxy_create_ds_file_excl_fh(proxy, 7, fileid, 64, 0, fh, &fh_len),
              MDS_ERR_NOTFOUND);
    ASSERT_EQ(mds_proxy_link_ds_file(proxy, 7, fileid, 0, 0, fileid, 64, 0),
              MDS_ERR_NOTFOUND);
    ASSERT_EQ(mds_proxy_truncate_ds_file_to(proxy, 7, fileid, 0, 0, 10), MDS_ERR_NOTFOUND);

    /* Exclusive create on a local directory: the object is created,
     * no handle can be captured, so the name is removed again. */
    fh_len = sizeof(fh);
    ASSERT_EQ(mds_proxy_create_ds_file_excl_fh(proxy, 3, fileid, 64, 0, fh, &fh_len),
              MDS_ERR_IO);
    snprintf(path, sizeof(path), "%s/data/%" PRIu64 "_64_0", ds_path, fileid);
    ASSERT_TRUE(stat(path, &st_a) != 0);

    /* An existing name is EXISTS and is left untouched. */
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 3, fileid, 64, 0), MDS_OK);
    ASSERT_EQ(stat(path, &st_a), 0);
    fh_len = sizeof(fh);
    ASSERT_EQ(mds_proxy_create_ds_file_excl_fh(proxy, 3, fileid, 64, 0, fh, &fh_len),
              MDS_ERR_EXISTS);
    ASSERT_EQ(stat(path, &st_b), 0);
    ASSERT_EQ(st_a.st_ino, st_b.st_ino);

    /* Hard link: same inode under the new name; a taken name is EXISTS;
     * a missing source is NOTFOUND. */
    ASSERT_EQ(mds_proxy_link_ds_file(proxy, 3, fileid, 64, 0, fileid + 1, 65, 0), MDS_OK);
    snprintf(path, sizeof(path), "%s/data/%" PRIu64 "_65_0", ds_path, fileid + 1);
    ASSERT_EQ(stat(path, &st_b), 0);
    ASSERT_EQ(st_a.st_ino, st_b.st_ino);
    ASSERT_EQ(st_b.st_nlink, 2U);
    ASSERT_EQ(mds_proxy_link_ds_file(proxy, 3, fileid, 64, 0, fileid + 1, 65, 0),
              MDS_ERR_EXISTS);
    ASSERT_EQ(mds_proxy_link_ds_file(proxy, 3, fileid + 2, 64, 0, fileid + 1, 66, 0),
              MDS_ERR_NOTFOUND);

    /* Truncate-to grows (sparse) and shrinks exactly. */
    ASSERT_EQ(mds_proxy_truncate_ds_file_to(proxy, 3, fileid, 64, 0, 3U << 20), MDS_OK);
    ASSERT_EQ(stat(path, &st_b), 0);
    ASSERT_EQ((uint64_t)st_b.st_size, 3ULL << 20);
    ASSERT_EQ(mds_proxy_truncate_ds_file_to(proxy, 3, fileid, 64, 0, 4096), MDS_OK);
    ASSERT_EQ(stat(path, &st_b), 0);
    ASSERT_EQ((uint64_t)st_b.st_size, 4096ULL);
    ASSERT_EQ(mds_proxy_truncate_ds_file_to(proxy, 3, fileid + 5, 64, 0, 1), MDS_ERR_NOTFOUND);
    ASSERT_EQ(mds_proxy_truncate_ds_file_to(proxy, 3, fileid, 64, 0, UINT64_MAX),
              MDS_ERR_INVAL);

    /* Extend-without-writing (fallocate): the object grows to the
     * length, bytes already there are untouched, a longer object keeps
     * its length, and the usual NOTFOUND / INVAL answers.  (A local
     * directory allocates; an NFSv3 mount would answer NOSUPPORT.) */
    {
        char payload[4096];
        uint8_t byte = 0xFF;
        int wfd;
        int rfd;

        memset(payload, 'x', sizeof(payload));
        wfd = open(path, O_WRONLY | O_TRUNC);
        ASSERT_TRUE(wfd >= 0);
        ASSERT_EQ(write(wfd, payload, sizeof(payload)), (ssize_t)sizeof(payload));
        close(wfd);
        ASSERT_EQ(mds_proxy_extend_ds_file(proxy, 3, fileid, 64, 0, 8192), MDS_OK);
        ASSERT_EQ(stat(path, &st_b), 0);
        ASSERT_EQ((uint64_t)st_b.st_size, 8192ULL);
        rfd = open(path, O_RDONLY);
        ASSERT_TRUE(rfd >= 0);
        ASSERT_EQ(pread(rfd, &byte, 1, 4095), (ssize_t)1);
        ASSERT_EQ(byte, (uint8_t)'x');
        ASSERT_EQ(pread(rfd, &byte, 1, 6000), (ssize_t)1);
        ASSERT_EQ(byte, (uint8_t)0);
        close(rfd);
        ASSERT_EQ(mds_proxy_extend_ds_file(proxy, 3, fileid, 64, 0, 2048), MDS_OK);
        ASSERT_EQ(stat(path, &st_b), 0);
        ASSERT_EQ((uint64_t)st_b.st_size, 8192ULL);
        ASSERT_EQ(mds_proxy_extend_ds_file(proxy, 3, fileid, 64, 0, 0), MDS_OK);
        ASSERT_EQ(mds_proxy_extend_ds_file(proxy, 3, fileid + 5, 64, 0, 1),
                  MDS_ERR_NOTFOUND);
        ASSERT_EQ(mds_proxy_extend_ds_file(proxy, 7, fileid, 64, 0, 1),
                  MDS_ERR_NOTFOUND);
        ASSERT_EQ(mds_proxy_extend_ds_file(proxy, 3, fileid, 64, 0, UINT64_MAX),
                  MDS_ERR_INVAL);
        ASSERT_EQ(mds_proxy_extend_ds_file(NULL, 3, fileid, 64, 0, 1),
                  MDS_ERR_INVAL);
    }

    mds_proxy_ctx_destroy(proxy);
    rm_ds_dir(ds_path);
}

/* -----------------------------------------------------------------------
 * Per-file flush and fd drop: a write leaves its DS fd cached; the
 * flush fsyncs it in place (the fd stays cached), the drop closes it
 * (observable as the process's open fd count), and I/O after a drop
 * reopens the object.  Unknown files and NULL contexts are harmless.
 * ----------------------------------------------------------------------- */

/** Number of open fds of this process (Linux /proc). */
static long count_open_fds(void)
{
    DIR *dir = opendir("/proc/self/fd");
    long n = 0;

    ASSERT_TRUE(dir != NULL);
    while (readdir(dir) != NULL) {
        n++;
    }
    closedir(dir);
    return n;    /* includes the directory's own fd: a constant offset */
}

static void test_proxy_flush_and_drop(void)
{
    struct mds_catalogue *db;
    struct mds_proxy_ctx *proxy;
    char *db_path, *ds_path;
    const uint64_t fileid = 300;
    const char *first = "first";
    const char *second = "second";
    uint8_t buf[64];
    uint32_t bytes;
    bool eof;
    long fds_idle;

    db = open_test_db(&db_path);
    ds_path = make_ds_dir();
    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);
    setup_single_stripe(db, 1, fileid, 65536);
    ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 1, fileid, 0, 0), MDS_OK);
    fds_idle = count_open_fds();

    /* Nothing cached: a flush and a drop are no-ops that succeed. */
    ASSERT_EQ(mds_proxy_flush_fileid(proxy, fileid), MDS_OK);
    mds_proxy_fd_cache_drop_file(proxy, fileid, MDS_PROXY_DROP_ALL_FDS);
    ASSERT_EQ(count_open_fds(), fds_idle);
    ASSERT_EQ(mds_proxy_flush_fileid(NULL, fileid), MDS_ERR_INVAL);
    mds_proxy_fd_cache_drop_file(NULL, fileid, MDS_PROXY_DROP_ALL_FDS);

    /* A write caches its fd; the flush keeps it cached. */
    ASSERT_EQ(mds_proxy_write(proxy, db, fileid, 0, first, 5, &bytes), MDS_OK);
    ASSERT_EQ(bytes, 5U);
    ASSERT_EQ(count_open_fds(), fds_idle + 1);
    ASSERT_EQ(mds_proxy_flush_fileid(proxy, fileid), MDS_OK);
    ASSERT_EQ(count_open_fds(), fds_idle + 1);
    /* Another file's drop leaves it alone. */
    mds_proxy_fd_cache_drop_file(proxy, fileid + 1, MDS_PROXY_DROP_ALL_FDS);
    ASSERT_EQ(count_open_fds(), fds_idle + 1);

    /* A read caches a second fd; dropping the read fds closes only it. */
    memset(buf, 0, sizeof(buf));
    ASSERT_EQ(mds_proxy_read(proxy, db, fileid, 5, 0, 5, buf, &bytes, &eof),
              MDS_OK);
    ASSERT_EQ(bytes, 5U);
    ASSERT_EQ(memcmp(buf, first, 5), 0);
    ASSERT_EQ(count_open_fds(), fds_idle + 2);
    mds_proxy_fd_cache_drop_file(proxy, fileid, MDS_PROXY_DROP_READ_FDS);
    ASSERT_EQ(count_open_fds(), fds_idle + 1);

    /* Dropping everything closes the write fd too; I/O afterwards
     * reopens the object and sees the data. */
    mds_proxy_fd_cache_drop_file(proxy, fileid, MDS_PROXY_DROP_ALL_FDS);
    ASSERT_EQ(count_open_fds(), fds_idle);
    ASSERT_EQ(mds_proxy_write(proxy, db, fileid, 5, second, 6, &bytes), MDS_OK);
    ASSERT_EQ(bytes, 6U);
    ASSERT_EQ(mds_proxy_flush_fileid(proxy, fileid), MDS_OK);
    memset(buf, 0, sizeof(buf));
    ASSERT_EQ(mds_proxy_read(proxy, db, fileid, 11, 0, 11, buf, &bytes, &eof),
              MDS_OK);
    ASSERT_EQ(bytes, 11U);
    ASSERT_EQ(memcmp(buf, "firstsecond", 11), 0);
    ASSERT_TRUE(eof);
    ASSERT_EQ(count_open_fds(), fds_idle + 2);

    mds_proxy_ctx_destroy(proxy);
    ASSERT_EQ(count_open_fds(), fds_idle);
    close_test_db(db, db_path);
    rm_ds_dir(ds_path);
}

int main(void)
{
    fprintf(stdout, "Running proxy I/O tests:\n");

    RUN_TEST(test_extract_server_fh_sizes);
    RUN_TEST(test_extract_server_fh_rejects);
    RUN_TEST(test_ds_file_fh_lookup);
    RUN_TEST(test_proxy_read_write);
    RUN_TEST(test_proxy_read_eof);
    RUN_TEST(test_proxy_mirror_write);
    RUN_TEST(test_proxy_sparse_stripe_addr);
    RUN_TEST(test_proxy_read_sparse_holes);
    RUN_TEST(test_proxy_read_mirror_failover);
    RUN_TEST(test_proxy_wide_unit_boundary);
    RUN_TEST(test_proxy_dyn_helpers);
    RUN_TEST(test_proxy_flush_and_drop);

    fprintf(stdout, "\n%d/%d tests passed.\n", tests_passed, tests_run);
    return (tests_passed == tests_run) ? 0 : 1;
}
