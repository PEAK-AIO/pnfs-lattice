/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * test_ds_prealloc.c -- Unit tests for the DS pre-allocation pool.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <unistd.h>
#include <pthread.h>
#include <stdatomic.h>

#include "ds_prealloc.h"
#include "mds_catalogue.h"
#include "mds_metrics.h"
#include "catalogue_internal.h"   /* auth_ops, for the fault-injection wrapper */
#include "test_helpers.h"
#include "placement.h"

/* -------------------------------------------------------------------
 * Helpers
 * ------------------------------------------------------------------- */

static int pass_count;
static int fail_count;

#define ASSERT_EQ(a, b) do { \
    long long _a = (long long)(a), _b = (long long)(b); \
    if (_a != _b) { \
        fprintf(stdout, "FAIL %s:%d: %s == %lld, expected %lld\n", \
                __FILE__, __LINE__, #a, _a, _b); \
        fail_count++; return; \
    } pass_count++; \
} while (0)

#define ASSERT_NE(a, b) do { \
    long long _a = (long long)(a), _b = (long long)(b); \
    if (_a == _b) { \
        fprintf(stdout, "FAIL %s:%d: %s == %lld (expected !=)\n", \
                __FILE__, __LINE__, #a, _a); \
        fail_count++; return; \
    } pass_count++; \
} while (0)

/* Like ASSERT_*, but keeps going so the test still releases its pool
 * (a leaked pool keeps its workers running into the next test). */
#define CHECK(cond) do { \
    if (!(cond)) { \
        fprintf(stdout, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        fail_count++; \
    } else { \
        pass_count++; \
    } \
} while (0)

static void seed_ds(struct mds_catalogue *db, uint32_t ds_id)
{
    struct mds_ds_info info;
    struct mds_cat_txn *txn = NULL;

    memset(&info, 0, sizeof(info));
    info.ds_id = ds_id;
    info.state = DS_ONLINE;
    info.port = 2049;
    info.tcp_port = 2049;
    info.transport = DS_TRANSPORT_TCP;
    info.mode = DS_MODE_GENERIC;  /* Phase 5B: prealloc requires patched DSes. */
    info.capabilities = 0; /* Synth cred + writeverf. */
    snprintf(info.addr, sizeof(info.addr), "10.0.0.%u:/data", ds_id);
    snprintf(info.host, sizeof(info.host), "10.0.0.%u", ds_id);
    snprintf(info.export_path, sizeof(info.export_path), "/data");

    if (mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) != MDS_OK) { return; }
    if (mds_cat_ds_put(db, txn, &info) != MDS_OK) { mds_cat_txn_abort(txn); return; }
    mds_cat_txn_commit(txn);
}

/* -------------------------------------------------------------------
 * Test 1: init + destroy
 * ------------------------------------------------------------------- */

static void test_init_destroy(void)
{
    struct mds_catalogue *db = NULL;
	struct mds_catalogue *cat = NULL;
    struct ds_prealloc_ctx *ctx = NULL;

    db = open_test_catalogue(); assert(db != NULL);
	cat = db;
    seed_ds(db, 0);

    ASSERT_EQ(ds_prealloc_init(cat, NULL, 16, &ctx), 0);
    ASSERT_NE((long long)(uintptr_t)ctx, 0);

    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 2: init rejects NULL db
 * ------------------------------------------------------------------- */

static void test_init_null_db(void)
{
    struct ds_prealloc_ctx *ctx = NULL;

    ASSERT_EQ(ds_prealloc_init(NULL, NULL, 16, &ctx), -1);
}

/* -------------------------------------------------------------------
 * Test 3: pop returns valid placement
 * ------------------------------------------------------------------- */

static void test_pop_valid(void)
{
    struct mds_catalogue *db = NULL;
	struct mds_catalogue *cat = NULL;
    struct ds_prealloc_ctx *ctx = NULL;
    struct mds_ds_map_entry entry;
    uint32_t stripe_unit = 0;
    uint64_t fileid = 0;

    db = open_test_catalogue(); assert(db != NULL);
	cat = db;
    seed_ds(db, 0);
    seed_ds(db, 1);

    if (ds_prealloc_init(cat, NULL, 16, &ctx) != 0) { mds_catalogue_close(db); return; }

    /* Give background thread time to fill. */
    usleep(200000);

    ASSERT_EQ(ds_prealloc_pop(ctx, &entry, &stripe_unit, &fileid), 0);
    ASSERT_NE(stripe_unit, 0);
    /* ds_id should be 0 or 1. */
    ASSERT_EQ(entry.ds_id == 0 || entry.ds_id == 1, 1);

    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 4: pop with empty pool falls back to synchronous
 * ------------------------------------------------------------------- */

static void test_pop_empty_pool(void)
{
    struct mds_catalogue *db = NULL;
	struct mds_catalogue *cat = NULL;
    struct ds_prealloc_ctx *ctx = NULL;
    struct mds_ds_map_entry entry;
    uint32_t stripe_unit = 0;
    uint64_t fileid = 0;

    db = open_test_catalogue(); assert(db != NULL);
	cat = db;
    seed_ds(db, 0);

    if (ds_prealloc_init(cat, NULL, 4, &ctx) != 0) { mds_catalogue_close(db); return; }

    /* Don't sleep -- pop immediately before background fills. */
    /* Even with empty ring, pop should succeed via sync fallback. */
    int rc = ds_prealloc_pop(ctx, &entry, &stripe_unit, &fileid);
    /* May succeed (sync fallback) or ring already has entries. */
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(entry.ds_id, 0);

    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 5: concurrent pop (thread safety)
 * ------------------------------------------------------------------- */

struct pop_thread_ctx {
    struct ds_prealloc_ctx *pool;
    int success;
    int fail;
};

static void *pop_thread_fn(void *arg)
{
    struct pop_thread_ctx *tc = arg;
    struct mds_ds_map_entry entry;
    uint32_t su;
    uint64_t fid;

    for (int i = 0; i < 50; i++) {
        if (ds_prealloc_pop(tc->pool, &entry, &su, &fid) == 0) {
            tc->success++;
        } else {
            tc->fail++;
        }
    }
    return NULL;
}

static void test_concurrent_pop(void)
{
    struct mds_catalogue *db = NULL;
	struct mds_catalogue *cat = NULL;
    struct ds_prealloc_ctx *ctx = NULL;

    db = open_test_catalogue(); assert(db != NULL);
	cat = db;
    seed_ds(db, 0);
    seed_ds(db, 1);

    if (ds_prealloc_init(cat, NULL, 128, &ctx) != 0) { mds_catalogue_close(db); return; }
    usleep(300000); /* Let pool fill. */

    /* Launch 4 threads, each popping 50 entries. */
    pthread_t threads[4];
    struct pop_thread_ctx tctx[4];
    memset(tctx, 0, sizeof(tctx));

    for (int i = 0; i < 4; i++) {
        tctx[i].pool = ctx;
        pthread_create(&threads[i], NULL, pop_thread_fn, &tctx[i]);
    }
    for (int i = 0; i < 4; i++) {
        pthread_join(threads[i], NULL);
    }

    int total_ok = 0, total_fail = 0;
    for (int i = 0; i < 4; i++) {
        total_ok += tctx[i].success;
        total_fail += tctx[i].fail;
    }

    /* All 200 pops should succeed (sync fallback if pool runs dry). */
    ASSERT_EQ(total_ok, 200);
    ASSERT_EQ(total_fail, 0);

    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 6: pop fails with no DSes registered
 * ------------------------------------------------------------------- */

static void test_pop_no_ds(void)
{
    struct mds_catalogue *db = NULL;
	struct mds_catalogue *cat = NULL;
    struct ds_prealloc_ctx *ctx = NULL;
    struct mds_ds_map_entry entry;
    uint32_t stripe_unit = 0;
    uint64_t fileid = 0;

    db = open_test_catalogue(); assert(db != NULL);
	cat = db;
    /* No DSes seeded. */

    if (ds_prealloc_init(cat, NULL, 4, &ctx) != 0) { mds_catalogue_close(db); return; }

    /* Pop should fail -- no DSes available. */
    ASSERT_EQ(ds_prealloc_pop(ctx, &entry, &stripe_unit, &fileid), -1);

    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 7: multi-MDS DS-group partition.  MDS 1 of a 2-MDS cluster owns
 * ONLINE-DS list positions where p % cluster_size == 0 -> ds_id 0 and 2;
 * fast-path pops must never return a DS owned by the other MDS.
 * ------------------------------------------------------------------- */

static void test_ds_group_partition(void)
{
    struct mds_catalogue *db = NULL;
    struct ds_prealloc_ctx *ctx = NULL;
    struct mds_ds_map_entry entry;
    uint32_t stripe_unit = 0;
    uint64_t fileid = 0;

    db = open_test_catalogue(); assert(db != NULL);
    seed_ds(db, 0);
    seed_ds(db, 1);
    seed_ds(db, 2);
    seed_ds(db, 3);

    /* self_mds_id=1, cluster_size=2, ring_count=2. */
    if (ds_prealloc_init_ex2(db, NULL, PLACEMENT_RR, 16,
                             1, 2, 2, &ctx) != 0) {
        mds_catalogue_close(db); return;
    }
    usleep(300000);  /* let the refill rings fill (fast path). */

    for (int i = 0; i < 4; i++) {
        if (ds_prealloc_pop(ctx, &entry, &stripe_unit, &fileid) == 0) {
            ASSERT_EQ(entry.ds_id == 0 || entry.ds_id == 2, 1);
        }
    }

    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Helpers for the pool-engine tests below.  Each test opens its own
 * memdb catalogue; seeded pool rows use fileids far above the ones the
 * catalogue allocates, so the two never collide.
 * ------------------------------------------------------------------- */

#define WAIT_MS        5000
#define SEED_FILEID    900001U

static struct mds_branch_metrics *const bm = &g_branch_metrics;

static uint64_t metric(_Atomic uint64_t *value)
{
    return atomic_load(value);
}

/* Poll @value until it equals @want; false after WAIT_MS. */
static bool wait_eq(_Atomic uint64_t *value, uint64_t want)
{
    for (int waited = 0; waited < WAIT_MS; waited += 5) {
        if (atomic_load(value) == want) {
            return true;
        }
        usleep(5000);
    }
    return atomic_load(value) == want;
}

/* Register (or update) a DS; @octet picks its address. */
static void put_ds(struct mds_catalogue *db, uint32_t ds_id, uint32_t state,
                   uint32_t octet)
{
    struct mds_ds_info info;
    struct mds_cat_txn *txn = NULL;

    memset(&info, 0, sizeof(info));
    info.ds_id = ds_id;
    info.state = state;
    info.port = 2049;
    info.tcp_port = 2049;
    info.transport = DS_TRANSPORT_TCP;
    info.mode = DS_MODE_GENERIC;
    snprintf(info.addr, sizeof(info.addr), "10.0.0.%u:/data", octet);
    snprintf(info.host, sizeof(info.host), "10.0.0.%u", octet);
    snprintf(info.export_path, sizeof(info.export_path), "/data");
    if (mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) != MDS_OK) {
        return;
    }
    if (mds_cat_ds_put(db, txn, &info) != MDS_OK) {
        mds_cat_txn_abort(txn);
        return;
    }
    mds_cat_txn_commit(txn);
}

static void del_ds(struct mds_catalogue *db, uint32_t ds_id)
{
    struct mds_cat_txn *txn = NULL;

    if (mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) != MDS_OK) {
        return;
    }
    if (mds_cat_ds_del(db, txn, ds_id) != MDS_OK) {
        mds_cat_txn_abort(txn);
        return;
    }
    mds_cat_txn_commit(txn);
}

/* A live regular-file inode with @fileid. */
static void put_inode(struct mds_catalogue *db, uint64_t fileid)
{
    struct mds_inode ino;
    struct mds_cat_txn *txn = NULL;

    memset(&ino, 0, sizeof(ino));
    ino.fileid = fileid;
    ino.type = MDS_FTYPE_REG;
    ino.mode = 0644;
    ino.nlink = 1;
    ino.parent_fileid = MDS_FILEID_ROOT;
    if (mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) != MDS_OK) {
        return;
    }
    if (mds_cat_inode_put(db, txn, &ino) != MDS_OK) {
        mds_cat_txn_abort(txn);
        return;
    }
    mds_cat_txn_commit(txn);
}

/* A pool row as a previous run would have left it (FH: @fh_len bytes
 * of @fh_byte, at most 16). */
static void insert_row(struct mds_catalogue *db, uint64_t fileid,
                       uint32_t ds_id, uint8_t fh_byte, uint32_t fh_len)
{
    uint8_t fh[16];

    memset(fh, fh_byte, sizeof(fh));
    (void)mds_cat_prealloc_pool_insert(db, fileid, ds_id, fh, fh_len, 0,
                                       65536);
}

/* Number of pool rows; *found tells whether @fileid is one of them. */
static uint32_t pool_rows(struct mds_catalogue *db, uint64_t fileid,
                          bool *found)
{
    struct mds_prealloc_pool_row *rows = NULL;
    uint32_t n = 0;

    if (found != NULL) {
        *found = false;
    }
    if (mds_cat_prealloc_pool_scan(db, 0, &rows, &n) != MDS_OK) {
        return UINT32_MAX;
    }
    for (uint32_t i = 0; found != NULL && i < n; i++) {
        if (rows[i].fileid == fileid) {
            *found = true;
        }
    }
    free(rows);
    return n;
}

/* Fileids of the pool rows on @ds_id, at most @cap; returns the count. */
static uint32_t pool_fileids_on(struct mds_catalogue *db, uint32_t ds_id,
                                uint64_t *out, uint32_t cap)
{
    struct mds_prealloc_pool_row *rows = NULL;
    uint32_t n = 0;
    uint32_t got = 0;

    if (mds_cat_prealloc_pool_scan(db, 0, &rows, &n) != MDS_OK) {
        return 0;
    }
    for (uint32_t i = 0; i < n && got < cap; i++) {
        if (rows[i].ds_id == ds_id) {
            out[got++] = rows[i].fileid;
        }
    }
    free(rows);
    return got;
}

static uint32_t gc_rows(struct mds_catalogue *db)
{
    uint32_t n = 0;

    if (mds_cat_gc_count(db, &n) != MDS_OK) {
        return UINT32_MAX;
    }
    return n;
}

/* Is there a GC record for @fileid?  (memdb holds at most 256.) */
static bool gc_has(struct mds_catalogue *db, uint64_t fileid)
{
    static struct mds_gc_entry entries[256];    /* test thread only */
    uint32_t n = 0;

    if (mds_cat_gc_peek_batch(db, entries, 256, &n) != MDS_OK) {
        return false;
    }
    for (uint32_t i = 0; i < n; i++) {
        if (entries[i].fileid == fileid) {
            return true;
        }
    }
    return false;
}

static uint32_t count_of(const uint64_t *values, uint32_t n, uint64_t v)
{
    uint32_t hits = 0;

    for (uint32_t i = 0; i < n; i++) {
        if (values[i] == v) {
            hits++;
        }
    }
    return hits;
}

/* Pop @n slots, recording fileids and DS ids; false if a pop failed. */
static bool pop_n(struct ds_prealloc_ctx *ctx, uint32_t n,
                  uint64_t *fileids, uint32_t *ds_ids)
{
    for (uint32_t i = 0; i < n; i++) {
        struct mds_ds_map_entry entry;
        uint32_t su = 0;

        if (ds_prealloc_pop(ctx, &entry, &su, &fileids[i]) != 0) {
            return false;
        }
        ds_ids[i] = entry.ds_id;
    }
    return true;
}

/* Poll until none of @fileids has a pool row; false after WAIT_MS. */
static bool wait_rows_gone(struct mds_catalogue *db, const uint64_t *fileids,
                           uint32_t n)
{
    for (int waited = 0; waited <= WAIT_MS; waited += 5) {
        uint32_t left = 0;

        for (uint32_t i = 0; i < n; i++) {
            bool found = false;

            (void)pool_rows(db, fileids[i], &found);
            left += found ? 1U : 0U;
        }
        if (left == 0U) {
            return true;
        }
        usleep(5000);
    }
    return false;
}

/* Poll @flag until it is set; false after WAIT_MS. */
static bool wait_flag(_Atomic bool *flag)
{
    for (int waited = 0; waited < WAIT_MS; waited += 5) {
        if (atomic_load(flag)) {
            return true;
        }
        usleep(5000);
    }
    return atomic_load(flag);
}

/* Poll @value until it exceeds @floor; false after WAIT_MS. */
static bool wait_above(_Atomic uint64_t *value, uint64_t floor)
{
    for (int waited = 0; waited < WAIT_MS; waited += 5) {
        if (atomic_load(value) > floor) {
            return true;
        }
        usleep(5000);
    }
    return atomic_load(value) > floor;
}

/*
 * Fault injection around memdb's pool ops: duplicate every scanned row,
 * fail the next N row deletes (recording the last failed fileid), fail
 * every reclaim while asked to, or hold the refill worker that inserts a
 * DS 0 pool row (standing in for a DS whose file system hangs).  The
 * workers reach these ops too, so the knobs are atomics.
 */
static struct mds_authority_ops wrap_ops;
static const struct mds_authority_ops *wrap_base;
static _Atomic bool wrap_dup_scan;
static _Atomic uint32_t wrap_fail_deletes;
static _Atomic uint64_t wrap_failed_fileid;
static _Atomic bool wrap_fail_reclaim;
static _Atomic bool wrap_block_ds0;   /* hold DS 0 pool-row inserts */
static _Atomic bool wrap_blocked;     /* a worker is held there */

static enum mds_status wrap_pool_scan(struct mds_catalogue *cat,
                                      uint32_t owner,
                                      struct mds_prealloc_pool_row **rows,
                                      uint32_t *n_out)
{
    struct mds_prealloc_pool_row *twice;
    enum mds_status st = wrap_base->prealloc_pool_scan(cat, owner, rows,
                                                       n_out);

    if (st != MDS_OK || !wrap_dup_scan || *n_out == 0) {
        return st;
    }
    twice = realloc(*rows, 2U * (size_t)*n_out * sizeof(*twice));
    if (twice == NULL) {
        return MDS_ERR_NOMEM;
    }
    memcpy(&twice[*n_out], twice, (size_t)*n_out * sizeof(*twice));
    *rows = twice;
    *n_out *= 2U;
    return MDS_OK;
}

static enum mds_status wrap_pool_delete(struct mds_catalogue *cat,
                                        uint64_t fileid)
{
    uint32_t left = atomic_load(&wrap_fail_deletes);

    if (left > 0U &&
        atomic_compare_exchange_strong(&wrap_fail_deletes, &left,
                                       left - 1U)) {
        atomic_store(&wrap_failed_fileid, fileid);
        return MDS_ERR_IO;
    }
    return wrap_base->prealloc_pool_delete(cat, fileid);
}

static enum mds_status wrap_pool_insert(struct mds_catalogue *cat,
                                        uint64_t fileid, uint32_t ds_id,
                                        const uint8_t *nfs_fh,
                                        uint32_t fh_len, uint32_t owner,
                                        uint32_t stripe_unit)
{
    while (ds_id == 0U && atomic_load(&wrap_block_ds0)) {
        atomic_store(&wrap_blocked, true);
        usleep(1000);
    }
    return wrap_base->prealloc_pool_insert(cat, fileid, ds_id, nfs_fh,
                                           fh_len, owner, stripe_unit);
}

static enum mds_status wrap_pool_reclaim(struct mds_catalogue *cat,
                                         uint64_t fileid, uint32_t ds_id,
                                         const uint8_t *nfs_fh,
                                         uint32_t fh_len, uint32_t hint)
{
    if (atomic_load(&wrap_fail_reclaim)) {
        return MDS_ERR_IO;
    }
    return wrap_base->prealloc_pool_reclaim(cat, fileid, ds_id, nfs_fh,
                                            fh_len, hint);
}

static void wrap_install(struct mds_catalogue *db)
{
    wrap_base = db->auth_ops;
    wrap_ops = *db->auth_ops;
    wrap_ops.prealloc_pool_scan = wrap_pool_scan;
    wrap_ops.prealloc_pool_delete = wrap_pool_delete;
    wrap_ops.prealloc_pool_insert = wrap_pool_insert;
    wrap_ops.prealloc_pool_reclaim = wrap_pool_reclaim;
    atomic_store(&wrap_dup_scan, false);
    atomic_store(&wrap_fail_deletes, 0U);
    atomic_store(&wrap_failed_fileid, 0U);
    atomic_store(&wrap_fail_reclaim, false);
    atomic_store(&wrap_block_ds0, false);
    atomic_store(&wrap_blocked, false);
    db->auth_ops = &wrap_ops;
}

static void wrap_remove(struct mds_catalogue *db)
{
    db->auth_ops = wrap_base;
}

/* -------------------------------------------------------------------
 * Test 8: one DS fills the whole pool.  Four rings of 16; the old
 * mapping gave the only DS to ring 0 and left 48 of 64 slots unused.
 * ------------------------------------------------------------------- */

static void test_full_capacity_one_ds(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t cap0 = metric(&bm->prealloc_pool_capacity);
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);

    assert(db != NULL);
    seed_ds(db, 0);
    CHECK(ds_prealloc_init(db, NULL, 64, &ctx) == 0);
    if (ctx != NULL) {
        CHECK(metric(&bm->prealloc_pool_capacity) == cap0 + 64U);
        CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 64U));
        CHECK(pool_rows(db, 0, NULL) == 64U);
        ds_prealloc_destroy(ctx);
    }
    CHECK(metric(&bm->prealloc_pool_capacity) == cap0);
    CHECK(metric(&bm->prealloc_pool_occupancy) == occ0);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 9: more MDS heads than DSes.  MDS 3 of 4 with DSes 5 and 9
 * shares DS (3 - 1) % 2 = registry position 0 (ds 5) and fills its pool
 * from it; the old mapping gave it no DS at all.
 * ------------------------------------------------------------------- */

static void test_more_mds_than_ds(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t fileids[16];
    uint32_t ds_ids[16];
    uint64_t ok0;

    assert(db != NULL);
    seed_ds(db, 5);
    seed_ds(db, 9);
    CHECK(ds_prealloc_init_ex2(db, NULL, PLACEMENT_RR, 32, 3, 4, 2,
                               &ctx) == 0);
    if (ctx != NULL) {
        CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
        ok0 = metric(&bm->prealloc_pops_ok);
        CHECK(pop_n(ctx, 16, fileids, ds_ids));
        CHECK(metric(&bm->prealloc_pops_ok) == ok0 + 16U);
        for (uint32_t i = 0; i < 16; i++) {
            CHECK(ds_ids[i] == 5U);
        }
        ds_prealloc_destroy(ctx);
    }
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 10: a ring count above four gives that many productive rings:
 * eight rings of 8 slots, one DS, all 64 slots filled.
 * ------------------------------------------------------------------- */

static void test_ring_count_above_four(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t made0 = metric(&bm->prealloc_refill_entries);

    assert(db != NULL);
    seed_ds(db, 0);
    CHECK(ds_prealloc_init_ex2(db, NULL, PLACEMENT_RR, 64, 0, 1, 8,
                               &ctx) == 0);
    if (ctx != NULL) {
        CHECK(metric(&bm->prealloc_pool_capacity) >= 64U);
        CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 64U));
        CHECK(metric(&bm->prealloc_refill_entries) == made0 + 64U);
        ds_prealloc_destroy(ctx);
    }
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 11: DS ownership follows ds_id order, not registry order.  The
 * DSes are registered as 3, 0, 2, 1; MDS 1 of 2 must own {0, 2} and
 * MDS 2 of 2 must own {1, 3}.
 * ------------------------------------------------------------------- */

static void test_ownership_ignores_registry_order(void)
{
    struct mds_catalogue *db = open_test_catalogue();

    assert(db != NULL);
    seed_ds(db, 3);
    seed_ds(db, 0);
    seed_ds(db, 2);
    seed_ds(db, 1);
    for (uint32_t self = 1; self <= 2; self++) {
        struct ds_prealloc_ctx *ctx = NULL;
        uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
        uint64_t fileids[16];
        uint32_t ds_ids[16];

        CHECK(ds_prealloc_init_ex2(db, NULL, PLACEMENT_RR, 32, self, 2, 2,
                                   &ctx) == 0);
        if (ctx == NULL) {
            continue;
        }
        CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
        CHECK(pop_n(ctx, 16, fileids, ds_ids));
        for (uint32_t i = 0; i < 16; i++) {
            CHECK(ds_ids[i] % 2U == self - 1U);
        }
        ds_prealloc_destroy(ctx);
    }
    mds_catalogue_close(db);
}

/*
 * Shared body of tests 12 and 13: two DSes, two rings of 16 (ring 0 on
 * DS 0, ring 1 on DS 1).  @take_away makes DS 0 unavailable and
 * @bring_back restores it.  While DS 0 is unavailable no pop may return
 * it and its 16 slots are parked.  Once it is back and verified:
 *   - @split_kept (DS 0 stayed registered, so ring 0 still serves only
 *     DS 0 and stayed empty): all 16 go back into ring 0 and the next
 *     DS 0 slot handed out is one of them;
 *   - otherwise (DS 0 left the registry, so ring 0 served DS 1 in the
 *     meantime and may be full): those that do not fit are reclaimed.
 *     Either way no slot is lost or handed out twice: each of the 16 is
 *     handed out once, reclaimed, or still pooled.
 */
static void check_held_back_and_returned(
    void (*take_away)(struct mds_catalogue *),
    void (*bring_back)(struct mds_catalogue *), bool split_kept)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t parked0 = metric(&bm->prealloc_parked_entries);
    uint64_t dropped0 = metric(&bm->prealloc_discarded_entries);
    uint64_t held[32];
    uint64_t fileids[64];
    uint32_t ds_ids[64];
    uint32_t n_held;
    uint32_t handed = 0;
    uint32_t pooled = 0;
    bool returned = false;

    assert(db != NULL);
    seed_ds(db, 0);
    seed_ds(db, 1);
    CHECK(ds_prealloc_init_ex2(db, NULL, PLACEMENT_RR, 32, 0, 1, 2,
                               &ctx) == 0);
    if (ctx == NULL) {
        mds_catalogue_close(db);
        return;
    }
    CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
    n_held = pool_fileids_on(db, 0, held, 32);
    CHECK(n_held == 16U);

    take_away(db);
    CHECK(ds_prealloc_refresh_ds_state(ctx) == 0);
    CHECK(pop_n(ctx, 24, fileids, ds_ids));
    for (uint32_t i = 0; i < 24; i++) {
        CHECK(ds_ids[i] != 0U);
    }
    CHECK(wait_eq(&bm->prealloc_parked_entries, parked0 + 16U));

    bring_back(db);
    CHECK(ds_prealloc_refresh_ds_state(ctx) == 0);
    CHECK(wait_eq(&bm->prealloc_parked_entries, parked0));
    if (split_kept) {
        /* Full again: the 16 are back in ring 0 and ring 1 refilled, so
         * no pop below falls back to a synchronous placement. */
        CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
        CHECK(metric(&bm->prealloc_discarded_entries) == dropped0);
        for (uint32_t i = 0; i < 8 && !returned; i++) {
            struct mds_ds_map_entry entry;
            uint32_t su = 0;
            uint64_t fileid = 0;

            CHECK(ds_prealloc_pop(ctx, &entry, &su, &fileid) == 0);
            if (entry.ds_id == 0U) {
                returned = true;
                CHECK(count_of(held, n_held, fileid) == 1U);
            }
        }
        CHECK(returned);
    } else {
        uint32_t reclaimed = 0;

        CHECK(pop_n(ctx, 64, fileids, ds_ids));
        for (uint32_t i = 0; i < n_held; i++) {
            uint32_t hits = count_of(fileids, 64, held[i]);

            CHECK(hits <= 1U);
            handed += hits;
        }
        /* Each held slot is handed out (pop deleted its row), reclaimed
         * (its row swapped for a GC record in one step) or still pooled.
         * Overflow reclaims run right after the return: let them finish,
         * then take two identical counts in a row. */
        usleep(200000);
        for (int waited = 0; waited < WAIT_MS; waited += 5) {
            uint32_t pooled_again = 0;
            uint32_t reclaimed_again = 0;

            pooled = 0;
            reclaimed = 0;
            for (int pass = 0; pass < 2; pass++) {
                uint32_t *p = (pass == 0) ? &pooled : &pooled_again;
                uint32_t *r = (pass == 0) ? &reclaimed : &reclaimed_again;

                for (uint32_t i = 0; i < n_held; i++) {
                    bool found = false;

                    (void)pool_rows(db, held[i], &found);
                    *p += found ? 1U : 0U;
                    *r += gc_has(db, held[i]) ? 1U : 0U;
                }
            }
            if (pooled == pooled_again && reclaimed == reclaimed_again) {
                break;
            }
            usleep(5000);
        }
        CHECK(handed + pooled + reclaimed == n_held);
    }
    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

static void ds0_offline(struct mds_catalogue *db)
{
    put_ds(db, 0, DS_OFFLINE, 0);
}

static void ds0_online(struct mds_catalogue *db)
{
    put_ds(db, 0, DS_ONLINE, 0);
}

static void ds0_remove(struct mds_catalogue *db)
{
    del_ds(db, 0);
}

/* -------------------------------------------------------------------
 * Test 12: an offline DS is never popped; its slots are held back and
 * returned once it is online again.
 * ------------------------------------------------------------------- */

static void test_offline_ds_held_back(void)
{
    check_held_back_and_returned(ds0_offline, ds0_online, true);
}

/* -------------------------------------------------------------------
 * Test 13: the same for a DS removed from the registry and re-added.
 * ------------------------------------------------------------------- */

static void test_removed_ds_held_back(void)
{
    check_held_back_and_returned(ds0_remove, ds0_online, false);
}

/* -------------------------------------------------------------------
 * Test 13b: a DS marked offline in the registry is noticed within a tick
 * without anyone calling ds_prealloc_refresh_ds_state() -- the pool
 * re-reads the registry on its own (in the daemon, ds_health only
 * writes the registry).
 * ------------------------------------------------------------------- */

static void test_offline_seen_without_refresh(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t parked0 = metric(&bm->prealloc_parked_entries);
    uint64_t fileids[24];
    uint32_t ds_ids[24];

    assert(db != NULL);
    seed_ds(db, 0);
    seed_ds(db, 1);
    CHECK(ds_prealloc_init_ex2(db, NULL, PLACEMENT_RR, 32, 0, 1, 2,
                               &ctx) == 0);
    if (ctx == NULL) {
        mds_catalogue_close(db);
        return;
    }
    CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
    put_ds(db, 0, DS_OFFLINE, 0);
    CHECK(wait_eq(&bm->prealloc_parked_entries, parked0 + 16U));
    CHECK(pop_n(ctx, 24, fileids, ds_ids));
    for (uint32_t i = 0; i < 24; i++) {
        CHECK(ds_ids[i] != 0U);
    }
    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 14: a DS whose address changes is re-verified before its slots
 * are used again.  Its slots were made without an FH; with synthetic
 * FHs switched on, verification expects one and fails.  The 16 slots
 * are dropped: their pool rows are deleted but no GC record is written
 * (their files are not known to be on the DS's new storage, which may
 * hold an unrelated file under the same name), and none is handed out.
 * ------------------------------------------------------------------- */

static void test_readdressed_ds_reverified(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t dropped0 = metric(&bm->prealloc_discarded_entries);
    uint64_t held[32];
    uint64_t fileids[64];
    uint32_t ds_ids[64];
    uint32_t n_held;
    uint32_t gc0;

    assert(db != NULL);
    seed_ds(db, 0);
    seed_ds(db, 1);
    CHECK(ds_prealloc_init_ex2(db, NULL, PLACEMENT_RR, 32, 0, 1, 2,
                               &ctx) == 0);
    if (ctx == NULL) {
        mds_catalogue_close(db);
        return;
    }
    CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
    n_held = pool_fileids_on(db, 0, held, 32);
    CHECK(n_held == 16U);
    gc0 = gc_rows(db);

    /* Both rings are full and nothing is parked, so no worker reads the
     * flag while it changes; the refresh below wakes them afterwards. */
    ds_prealloc_test_enable_synthetic_fh(ctx, true);
    put_ds(db, 0, DS_ONLINE, 100);
    CHECK(ds_prealloc_refresh_ds_state(ctx) == 0);

    CHECK(wait_rows_gone(db, held, n_held));
    CHECK(gc_rows(db) == gc0);
    CHECK(metric(&bm->prealloc_discarded_entries) == dropped0);
    CHECK(pop_n(ctx, 64, fileids, ds_ids));
    for (uint32_t i = 0; i < 64; i++) {
        CHECK(count_of(held, n_held, fileids[i]) == 0U);
    }
    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 15: reclaim writes the GC record only when it deletes the row.
 * ------------------------------------------------------------------- */

static void test_reclaim_contract(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    const uint32_t hint = MDS_GC_SWEEP_GEOM(1, 1);
    uint8_t fh[8] = {1, 2, 3, 4, 5, 6, 7, 8};
    bool found = true;
    uint32_t gc0;

    assert(db != NULL);
    CHECK(mds_cat_prealloc_pool_insert(db, SEED_FILEID, 0, fh, sizeof(fh),
                                       1, 65536) == MDS_OK);
    gc0 = gc_rows(db);
    CHECK(mds_cat_prealloc_pool_reclaim(db, SEED_FILEID, 0, fh, sizeof(fh),
                                        hint) == MDS_OK);
    CHECK(gc_rows(db) == gc0 + 1U);
    CHECK(pool_rows(db, SEED_FILEID, &found) == 0U);
    CHECK(!found);
    CHECK(mds_cat_prealloc_pool_reclaim(db, SEED_FILEID, 0, fh, sizeof(fh),
                                        hint) == MDS_ERR_NOTFOUND);
    CHECK(gc_rows(db) == gc0 + 1U);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 16: recovery.  Four rows of a previous run come back and are
 * each handed out once; a row whose fileid is already an inode
 * (consumed) is deleted without a GC record and never handed out; a
 * row naming an impossible ds_id is deleted.
 * ------------------------------------------------------------------- */

static void test_recovery_restores_and_skips_consumed(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t parked0 = metric(&bm->prealloc_parked_entries);
    uint64_t rec0 = metric(&bm->prealloc_recovered_entries);
    uint64_t stale0 = metric(&bm->prealloc_stale_rows);
    const uint64_t consumed = SEED_FILEID + 100U;
    const uint64_t invalid = SEED_FILEID + 200U;
    uint64_t fileids[64];
    uint32_t ds_ids[64];
    bool found = true;
    uint32_t gc0;

    assert(db != NULL);
    seed_ds(db, 0);
    for (uint32_t i = 0; i < 4; i++) {
        insert_row(db, SEED_FILEID + i, 0, 0, 0);
    }
    insert_row(db, consumed, 0, 0, 0);
    put_inode(db, consumed);
    insert_row(db, invalid, 70000, 0, 0);
    gc0 = gc_rows(db);

    CHECK(ds_prealloc_init(db, NULL, 16, &ctx) == 0);    /* 4 rings x 8 */
    if (ctx == NULL) {
        mds_catalogue_close(db);
        return;
    }
    CHECK(metric(&bm->prealloc_recovered_entries) == rec0 + 4U);
    CHECK(metric(&bm->prealloc_stale_rows) == stale0 + 1U);
    (void)pool_rows(db, consumed, &found);
    CHECK(!found);
    (void)pool_rows(db, invalid, &found);
    CHECK(!found);
    CHECK(gc_rows(db) == gc0);

    CHECK(wait_eq(&bm->prealloc_parked_entries, parked0));
    CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
    CHECK(pop_n(ctx, 64, fileids, ds_ids));
    for (uint32_t i = 0; i < 4; i++) {
        CHECK(count_of(fileids, 64, SEED_FILEID + i) == 1U);
    }
    CHECK(count_of(fileids, 64, consumed) == 0U);
    CHECK(count_of(fileids, 64, invalid) == 0U);
    CHECK(gc_rows(db) == gc0);
    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 17: recovered slots whose DS fails verification are dropped.
 * DS 0 starts offline, so nothing is checked until it comes online;
 * the rows' FHs do not match the synthetic ones, so all four rows are
 * deleted without a GC record and none is handed out.
 * ------------------------------------------------------------------- */

static void test_recovery_failed_verification_drops(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t parked0 = metric(&bm->prealloc_parked_entries);
    uint64_t dropped0 = metric(&bm->prealloc_discarded_entries);
    uint64_t recovered[4];
    uint64_t fileids[64];
    uint32_t ds_ids[64];
    uint32_t gc0;

    assert(db != NULL);
    put_ds(db, 0, DS_OFFLINE, 0);
    for (uint32_t i = 0; i < 4; i++) {
        recovered[i] = SEED_FILEID + i;
        insert_row(db, recovered[i], 0, 0xAA, 16);
    }
    gc0 = gc_rows(db);

    CHECK(ds_prealloc_init(db, NULL, 16, &ctx) == 0);
    if (ctx == NULL) {
        mds_catalogue_close(db);
        return;
    }
    CHECK(metric(&bm->prealloc_parked_entries) == parked0 + 4U);
    /* DS 0 is offline: no ring can produce and nothing is verified, so
     * no worker reads the flag while it changes. */
    ds_prealloc_test_enable_synthetic_fh(ctx, true);
    put_ds(db, 0, DS_ONLINE, 0);
    CHECK(ds_prealloc_refresh_ds_state(ctx) == 0);

    CHECK(wait_rows_gone(db, recovered, 4));
    CHECK(wait_eq(&bm->prealloc_parked_entries, parked0));
    CHECK(gc_rows(db) == gc0);
    CHECK(metric(&bm->prealloc_discarded_entries) == dropped0);
    CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
    CHECK(pop_n(ctx, 64, fileids, ds_ids));
    for (uint32_t i = 0; i < 4; i++) {
        CHECK(count_of(fileids, 64, SEED_FILEID + i) == 0U);
    }
    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 18: a restart takes back the previous run's full pool and hands
 * out every slot exactly once.
 * ------------------------------------------------------------------- */

static void test_restart_hands_out_once(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t parked0 = metric(&bm->prealloc_parked_entries);
    uint64_t rec0 = metric(&bm->prealloc_recovered_entries);
    uint64_t made0;
    uint64_t first[32];
    uint64_t fileids[96];
    uint32_t ds_ids[96];
    uint32_t n_first;

    assert(db != NULL);
    seed_ds(db, 0);
    CHECK(ds_prealloc_init(db, NULL, 32, &ctx) == 0);    /* 4 rings x 8 */
    if (ctx == NULL) {
        mds_catalogue_close(db);
        return;
    }
    CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
    ds_prealloc_destroy(ctx);
    ctx = NULL;
    n_first = pool_fileids_on(db, 0, first, 32);
    CHECK(n_first == 32U);

    made0 = metric(&bm->prealloc_refill_entries);
    CHECK(ds_prealloc_init(db, NULL, 32, &ctx) == 0);
    if (ctx == NULL) {
        mds_catalogue_close(db);
        return;
    }
    CHECK(metric(&bm->prealloc_recovered_entries) == rec0 + 32U);
    CHECK(wait_eq(&bm->prealloc_parked_entries, parked0));
    CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
    /* The restored slots filled the pool: nothing new was made. */
    CHECK(metric(&bm->prealloc_refill_entries) == made0);
    CHECK(pop_n(ctx, 96, fileids, ds_ids));
    for (uint32_t i = 0; i < n_first; i++) {
        CHECK(count_of(fileids, 96, first[i]) == 1U);
    }
    for (uint32_t i = 0; i < 96; i++) {
        CHECK(count_of(fileids, 96, fileids[i]) == 1U);
    }
    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 19: a row reported twice by the scan is restored once.
 * ------------------------------------------------------------------- */

static void test_duplicate_rows_restore_once(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t parked0 = metric(&bm->prealloc_parked_entries);
    uint64_t rec0 = metric(&bm->prealloc_recovered_entries);
    uint64_t fileids[64];
    uint32_t ds_ids[64];

    assert(db != NULL);
    seed_ds(db, 0);
    for (uint32_t i = 0; i < 4; i++) {
        insert_row(db, SEED_FILEID + i, 0, 0, 0);
    }
    wrap_install(db);
    wrap_dup_scan = true;
    CHECK(ds_prealloc_init(db, NULL, 16, &ctx) == 0);
    wrap_dup_scan = false;
    if (ctx != NULL) {
        CHECK(metric(&bm->prealloc_recovered_entries) == rec0 + 4U);
        CHECK(wait_eq(&bm->prealloc_parked_entries, parked0));
        CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
        CHECK(pop_n(ctx, 64, fileids, ds_ids));
        for (uint32_t i = 0; i < 4; i++) {
            CHECK(count_of(fileids, 64, SEED_FILEID + i) == 1U);
        }
        ds_prealloc_destroy(ctx);
    }
    wrap_remove(db);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 20: a slot whose pool-row delete fails is not handed out (its
 * row could survive a restart and hand the fileid out again); it is
 * reclaimed instead and the pop returns another slot.
 * ------------------------------------------------------------------- */

static void test_pop_row_delete_failure(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    struct mds_ds_map_entry entry;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t dropped0 = metric(&bm->prealloc_discarded_entries);
    uint64_t fileids[64];
    uint32_t ds_ids[64];
    uint64_t handed = 0;
    uint32_t su = 0;
    bool found = true;
    uint32_t gc0;

    assert(db != NULL);
    seed_ds(db, 0);
    wrap_install(db);
    CHECK(ds_prealloc_init(db, NULL, 16, &ctx) == 0);
    if (ctx != NULL) {
        CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
        gc0 = gc_rows(db);
        wrap_fail_deletes = 1;
        CHECK(ds_prealloc_pop(ctx, &entry, &su, &handed) == 0);
        CHECK(wrap_failed_fileid != 0U);
        CHECK(handed != wrap_failed_fileid);
        CHECK(wait_eq(&bm->prealloc_discarded_entries, dropped0 + 1U));
        CHECK(gc_rows(db) == gc0 + 1U);
        (void)pool_rows(db, wrap_failed_fileid, &found);
        CHECK(!found);
        CHECK(pop_n(ctx, 64, fileids, ds_ids));
        CHECK(count_of(fileids, 64, wrap_failed_fileid) == 0U);
        ds_prealloc_destroy(ctx);
    }
    wrap_remove(db);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 20b: a slot queued for reclaim whose DS changes before the
 * reclaim runs gets no GC record -- the DS id may by then point at other
 * storage -- only its pool row is deleted.  The reclaim is held back by
 * failing it until the DS has changed.
 * ------------------------------------------------------------------- */

static void test_queued_reclaim_after_ds_change(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    struct mds_ds_map_entry entry;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t dropped0 = metric(&bm->prealloc_discarded_entries);
    uint64_t handed = 0;
    uint64_t queued = 0;
    uint32_t su = 0;
    uint32_t gc0;

    assert(db != NULL);
    seed_ds(db, 0);
    wrap_install(db);
    CHECK(ds_prealloc_init(db, NULL, 16, &ctx) == 0);
    if (ctx != NULL) {
        CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
        gc0 = gc_rows(db);
        atomic_store(&wrap_fail_reclaim, true);
        atomic_store(&wrap_fail_deletes, 1U);
        CHECK(ds_prealloc_pop(ctx, &entry, &su, &handed) == 0);
        queued = atomic_load(&wrap_failed_fileid);
        CHECK(queued != 0U && queued != handed);

        /* The DS changes while the slot waits in the reclaim queue. */
        put_ds(db, 0, DS_OFFLINE, 0);
        CHECK(ds_prealloc_refresh_ds_state(ctx) == 0);
        atomic_store(&wrap_fail_reclaim, false);

        CHECK(wait_rows_gone(db, &queued, 1));
        CHECK(!gc_has(db, queued));
        CHECK(gc_rows(db) == gc0);
        CHECK(metric(&bm->prealloc_discarded_entries) == dropped0);
        ds_prealloc_destroy(ctx);
    }
    wrap_remove(db);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 20c: a refill worker stuck inside one DS (its file system hangs
 * behind a hard mount) does not keep another DS that went away and came
 * back from being verified and used again.  Two rings, one per DS; the
 * worker of DS 0 is held inside a pool-row insert, already marked busy in
 * DS 0, while DS 1 goes offline and comes back.
 * ------------------------------------------------------------------- */

static void test_blocked_worker_does_not_hold_other_ds(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t parked0 = metric(&bm->prealloc_parked_entries);
    uint64_t fileids[8];
    uint32_t ds_ids[8];
    bool got_ds1 = false;

    assert(db != NULL);
    seed_ds(db, 0);
    seed_ds(db, 1);
    wrap_install(db);
    CHECK(ds_prealloc_init_ex2(db, NULL, PLACEMENT_RR, 32, 0, 1, 2,
                               &ctx) == 0);
    if (ctx == NULL) {
        wrap_remove(db);
        mds_catalogue_close(db);
        return;
    }
    CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));

    /* Pop until DS 0's worker refills and gets stuck in an insert. */
    atomic_store(&wrap_block_ds0, true);
    CHECK(pop_n(ctx, 8, fileids, ds_ids));
    CHECK(wait_flag(&wrap_blocked));

    /* DS 1 goes away and comes back while DS 0's worker is stuck. */
    put_ds(db, 1, DS_OFFLINE, 1);
    CHECK(ds_prealloc_refresh_ds_state(ctx) == 0);
    CHECK(wait_above(&bm->prealloc_parked_entries, parked0));
    put_ds(db, 1, DS_ONLINE, 1);
    CHECK(ds_prealloc_refresh_ds_state(ctx) == 0);
    CHECK(wait_eq(&bm->prealloc_parked_entries, parked0));
    for (uint32_t i = 0; i < 8 && !got_ds1; i++) {
        struct mds_ds_map_entry entry;
        uint32_t su = 0;
        uint64_t fileid = 0;

        CHECK(ds_prealloc_pop(ctx, &entry, &su, &fileid) == 0);
        got_ds1 = (entry.ds_id == 1U);
    }
    CHECK(got_ds1);
    CHECK(atomic_load(&wrap_block_ds0));    /* DS 0 was stuck throughout */

    atomic_store(&wrap_block_ds0, false);
    ds_prealloc_destroy(ctx);
    wrap_remove(db);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 21: no refill attempts while no DS is usable (the old workers
 * retried every 20 ms per ring).
 * ------------------------------------------------------------------- */

static void test_no_refill_polling_without_ds(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t fail0 = metric(&bm->prealloc_refill_failures);

    assert(db != NULL);
    CHECK(ds_prealloc_init(db, NULL, 16, &ctx) == 0);
    if (ctx != NULL) {
        usleep(500000);
        CHECK(metric(&bm->prealloc_refill_failures) == fail0);
        put_ds(db, 0, DS_OFFLINE, 0);
        CHECK(ds_prealloc_refresh_ds_state(ctx) == 0);
        usleep(300000);
        CHECK(metric(&bm->prealloc_refill_failures) == fail0);
        ds_prealloc_destroy(ctx);
    }
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * Test 22: metric accuracy -- refill counts only new slots, pops count
 * once, and the pool table holds exactly the slots in the rings.
 * ------------------------------------------------------------------- */

static void test_metrics_accuracy(void)
{
    struct mds_catalogue *db = open_test_catalogue();
    struct ds_prealloc_ctx *ctx = NULL;
    uint64_t occ0 = metric(&bm->prealloc_pool_occupancy);
    uint64_t made0 = metric(&bm->prealloc_refill_entries);
    uint64_t rounds0 = metric(&bm->prealloc_refill_batches);
    uint64_t fail0 = metric(&bm->prealloc_refill_failures);
    uint64_t ok0 = metric(&bm->prealloc_pops_ok);
    uint64_t rec0 = metric(&bm->prealloc_recovered_entries);
    uint64_t dropped0 = metric(&bm->prealloc_discarded_entries);
    uint64_t fileids[10];
    uint32_t ds_ids[10];
    uint64_t rounds;

    assert(db != NULL);
    seed_ds(db, 0);
    CHECK(ds_prealloc_init(db, NULL, 32, &ctx) == 0);    /* 4 rings x 8 */
    if (ctx == NULL) {
        mds_catalogue_close(db);
        return;
    }
    CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
    rounds = metric(&bm->prealloc_refill_batches) - rounds0;
    CHECK(metric(&bm->prealloc_refill_entries) == made0 + 32U);
    CHECK(rounds >= 4U && rounds <= 32U);
    CHECK(metric(&bm->prealloc_refill_failures) == fail0);
    CHECK(pool_rows(db, 0, NULL) == 32U);

    CHECK(pop_n(ctx, 10, fileids, ds_ids));
    CHECK(metric(&bm->prealloc_pops_ok) == ok0 + 10U);
    CHECK(wait_eq(&bm->prealloc_pool_occupancy, occ0 + 32U));
    CHECK(metric(&bm->prealloc_refill_entries) == made0 + 42U);
    CHECK(pool_rows(db, 0, NULL) == 32U);
    CHECK(metric(&bm->prealloc_recovered_entries) == rec0);
    CHECK(metric(&bm->prealloc_discarded_entries) == dropped0);
    ds_prealloc_destroy(ctx);
    mds_catalogue_close(db);
}

/* -------------------------------------------------------------------
 * main
 * ------------------------------------------------------------------- */

static void run_test(const char *name, void (*fn)(void))
{
    int failed_before = fail_count;

    fn();
    printf("  %-44s%s\n", name, (fail_count == failed_before) ? "PASS"
                                                               : "FAIL");
}

int main(void)
{
    printf("test_ds_prealloc:\n");

    run_test("test_init_destroy", test_init_destroy);
    run_test("test_init_null_db", test_init_null_db);
    run_test("test_pop_valid", test_pop_valid);
    run_test("test_pop_empty_pool", test_pop_empty_pool);
    run_test("test_concurrent_pop", test_concurrent_pop);
    run_test("test_pop_no_ds", test_pop_no_ds);
    run_test("test_ds_group_partition", test_ds_group_partition);
    run_test("test_full_capacity_one_ds", test_full_capacity_one_ds);
    run_test("test_more_mds_than_ds", test_more_mds_than_ds);
    run_test("test_ring_count_above_four", test_ring_count_above_four);
    run_test("test_ownership_ignores_registry_order",
             test_ownership_ignores_registry_order);
    run_test("test_offline_ds_held_back", test_offline_ds_held_back);
    run_test("test_removed_ds_held_back", test_removed_ds_held_back);
    run_test("test_offline_seen_without_refresh",
             test_offline_seen_without_refresh);
    run_test("test_readdressed_ds_reverified",
             test_readdressed_ds_reverified);
    run_test("test_reclaim_contract", test_reclaim_contract);
    run_test("test_recovery_restores_and_skips_consumed",
             test_recovery_restores_and_skips_consumed);
    run_test("test_recovery_failed_verification_drops",
             test_recovery_failed_verification_drops);
    run_test("test_restart_hands_out_once", test_restart_hands_out_once);
    run_test("test_duplicate_rows_restore_once",
             test_duplicate_rows_restore_once);
    run_test("test_pop_row_delete_failure", test_pop_row_delete_failure);
    run_test("test_queued_reclaim_after_ds_change",
             test_queued_reclaim_after_ds_change);
    run_test("test_blocked_worker_does_not_hold_other_ds",
             test_blocked_worker_does_not_hold_other_ds);
    run_test("test_no_refill_polling_without_ds",
             test_no_refill_polling_without_ds);
    run_test("test_metrics_accuracy", test_metrics_accuracy);

    printf("\n  %d assertions passed, %d failed\n", pass_count, fail_count);
    return fail_count > 0 ? 1 : 0;
}
