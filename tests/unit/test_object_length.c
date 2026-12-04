/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * test_object_length.c -- object lengths of HPC-Shared files
 * (object_length.h): the pure geometry, the gating, and the growth and
 * SETATTR operations over real sparse objects in temporary directories
 * that stand in for the DS mounts (the same arrangement as
 * test_proxy_io.c), with the memdb catalogue holding the stripe map.
 */

#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "pnfs_mds.h"
#include "mds_catalogue.h"
#include "object_length.h"
#include "proxy_io.h"
#include "test_helpers.h"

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
#define GIB (1024ULL * MIB)

/* ---- pure geometry ---------------------------------------------------- */

static void test_needed(void)
{
    fprintf(stdout, "  needed:                           ");
    /* Two stripes, 1 MiB units. */
    ASSERT_EQ(object_length_needed(0, MIB, 2, 0), 0U);
    ASSERT_EQ(object_length_needed(1, MIB, 2, 0), 1U);
    ASSERT_EQ(object_length_needed(1, MIB, 2, 1), 0U);
    ASSERT_EQ(object_length_needed(MIB, MIB, 2, 0), MIB);
    ASSERT_EQ(object_length_needed(MIB, MIB, 2, 1), 0U);
    ASSERT_EQ(object_length_needed(MIB + 1, MIB, 2, 0), MIB);
    ASSERT_EQ(object_length_needed(MIB + 1, MIB, 2, 1), MIB + 1);
    ASSERT_EQ(object_length_needed(3 * MIB, MIB, 2, 0), 3 * MIB);
    ASSERT_EQ(object_length_needed(3 * MIB, MIB, 2, 1), 2 * MIB);
    /* The handover's fixed-width file: data at 0 and at 301 MiB, size
     * 302 MiB.  Stripe 1 holds the last byte (unit 301); stripe 0's
     * last unit is 300, so its object must reach 301 MiB. */
    ASSERT_EQ(object_length_needed(302 * MIB, MIB, 2, 0), 301 * MIB);
    ASSERT_EQ(object_length_needed(302 * MIB, MIB, 2, 1), 302 * MIB);
    /* Four stripes, 64 KiB units, size inside unit 9 (stripe 1). */
    ASSERT_EQ(object_length_needed(9 * 65536 + 100, 65536, 4, 0), 9 * 65536);
    ASSERT_EQ(object_length_needed(9 * 65536 + 100, 65536, 4, 1),
              9 * 65536 + 100);
    ASSERT_EQ(object_length_needed(9 * 65536 + 100, 65536, 4, 2), 7 * 65536);
    ASSERT_EQ(object_length_needed(9 * 65536 + 100, 65536, 4, 3), 8 * 65536);
    /* A 64 GiB unit, three stripes, 200 GiB file: units 0..2 are one
     * cycle, unit 3 (stripe 0) starts at 192 GiB and holds the end. */
    ASSERT_EQ(object_length_needed(200 * GIB, 64 * GIB, 3, 0), 200 * GIB);
    ASSERT_EQ(object_length_needed(200 * GIB, 64 * GIB, 3, 1), 128 * GIB);
    ASSERT_EQ(object_length_needed(200 * GIB, 64 * GIB, 3, 2), 192 * GIB);
    /* Impossible geometry. */
    ASSERT_EQ(object_length_needed(MIB, 0, 2, 0), 0U);
    ASSERT_EQ(object_length_needed(MIB, MIB, 0, 0), 0U);
    ASSERT_EQ(object_length_needed(MIB, MIB, 2, 2), 0U);
    /* Top of the offset space: the unit end does not fit, the needed
     * length is the size itself. */
    ASSERT_EQ(object_length_needed(UINT64_MAX, 1ULL << 40, 2, 1),
              UINT64_MAX);
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_grow_offset(void)
{
    fprintf(stdout, "  grow_offset:                      ");
    /* The handover's case: 1 MiB -> 302 MiB.  Stripe 0 gets its byte at
     * 301 MiB (the first byte of unit 301, stripe 1's); stripe 1 holds
     * the last byte and gets nothing. */
    ASSERT_EQ(object_length_grow_offset(MIB, 302 * MIB, MIB, 2, 0),
              301 * MIB);
    ASSERT_EQ(object_length_grow_offset(MIB, 302 * MIB, MIB, 2, 1), 0U);
    /* No growth, or a shrink: nothing. */
    ASSERT_EQ(object_length_grow_offset(302 * MIB, 302 * MIB, MIB, 2, 0), 0U);
    ASSERT_EQ(object_length_grow_offset(302 * MIB, 2 * MIB, MIB, 2, 0), 0U);
    /* Growth inside one unit of the other stripe: stripe 0's need is
     * unchanged, stripe 1 holds the last byte. */
    ASSERT_EQ(object_length_grow_offset(MIB + 1, MIB + 2, MIB, 2, 0), 0U);
    ASSERT_EQ(object_length_grow_offset(MIB + 1, MIB + 2, MIB, 2, 1), 0U);
    /* From a 0-byte file to 2 MiB + 1: stripe 0 (unit 0) needs 1 MiB,
     * stripe 1 (unit 1) needs 2 MiB, stripe 0 (unit 2) holds the end. */
    ASSERT_EQ(object_length_grow_offset(0, 2 * MIB + 1, MIB, 2, 0), 0U);
    ASSERT_EQ(object_length_grow_offset(0, 2 * MIB + 1, MIB, 2, 1), 2 * MIB);
    /* Sequential growth: the object whose unit the old size ended
     * inside gets the byte at that unit's end once the size has moved
     * on; one that ended exactly at its unit's end already had its
     * needed length and gets nothing. */
    ASSERT_EQ(object_length_grow_offset(MIB - 1, 2 * MIB, MIB, 4, 0), MIB);
    ASSERT_EQ(object_length_grow_offset(MIB - 1, 2 * MIB, MIB, 4, 1), 0U);
    ASSERT_EQ(object_length_grow_offset(MIB, 2 * MIB, MIB, 4, 0), 0U);
    ASSERT_EQ(object_length_grow_offset(2 * MIB - 1, 3 * MIB, MIB, 4, 1),
              2 * MIB);
    ASSERT_EQ(object_length_grow_offset(2 * MIB - 1, 3 * MIB, MIB, 4, 0), 0U);
    fprintf(stdout, "PASS\n");
    passed++;
}

/* ---- the engine over temporary DS directories ------------------------- */

static char *make_dir(void)
{
    char *tpl = strdup("/tmp/test_olen_XXXXXX");

    if (tpl == NULL || mkdtemp(tpl) == NULL) {
        free(tpl);
        return NULL;
    }
    return tpl;
}

/* Create the object {fileid}_{stripe}_0 under @p ds_dir/data with
 * @p len bytes of 'x' at @p offset (a sparse file when offset > 0). */
static bool put_object(const char *ds_dir, uint64_t fileid, uint32_t stripe,
                       uint64_t offset, size_t len)
{
    char path[512];
    int wfd;
    bool ok = true;

    (void)snprintf(path, sizeof(path), "%s/data/%llu_%u_0", ds_dir,
                   (unsigned long long)fileid, (unsigned)stripe);
    wfd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (wfd < 0) {
        return false;
    }
    if (len > 0) {
        char *buf = malloc(len);

        if (buf == NULL) {
            close(wfd);
            return false;
        }
        memset(buf, 'x', len);
        ok = pwrite(wfd, buf, len, (off_t)offset) == (ssize_t)len;
        free(buf);
    }
    close(wfd);
    return ok;
}

static int64_t object_len(const char *ds_dir, uint64_t fileid,
                          uint32_t stripe)
{
    char path[512];
    struct stat sb;

    (void)snprintf(path, sizeof(path), "%s/data/%llu_%u_0", ds_dir,
                   (unsigned long long)fileid, (unsigned)stripe);
    if (stat(path, &sb) != 0) {
        return -1;
    }
    return (int64_t)sb.st_size;
}

static uint8_t object_byte(const char *ds_dir, uint64_t fileid,
                           uint32_t stripe, uint64_t offset)
{
    char path[512];
    uint8_t byte = 0xFF;
    int rfd;

    (void)snprintf(path, sizeof(path), "%s/data/%llu_%u_0", ds_dir,
                   (unsigned long long)fileid, (unsigned)stripe);
    rfd = open(path, O_RDONLY);
    if (rfd < 0) {
        return byte;
    }
    if (pread(rfd, &byte, 1, (off_t)offset) != 1) {
        byte = 0xFE;
    }
    close(rfd);
    return byte;
}

/* Register two DSes and the two-stripe map of @p fileid. */
static bool put_map(struct mds_catalogue *cat, uint64_t fileid,
                    uint32_t stripe_unit, uint32_t stripe_count,
                    uint32_t mirror_count)
{
    struct mds_cat_txn *txn = NULL;
    struct mds_ds_map_entry entries[4];
    struct mds_ds_info info;
    uint32_t i;

    for (i = 1; i <= 2; i++) {
        memset(&info, 0, sizeof(info));
        info.ds_id = i;
        info.state = DS_ONLINE;
        info.port = 2049;
        (void)snprintf(info.addr, sizeof(info.addr), "10.0.0.%u:/ds", i);
        if (mds_cat_txn_begin(cat, MDS_CAT_TXN_WRITE, &txn) != MDS_OK ||
            mds_cat_ds_put(cat, txn, &info) != MDS_OK ||
            mds_cat_txn_commit(txn) != 0) {
            return false;
        }
    }
    memset(entries, 0, sizeof(entries));
    for (i = 0; i < stripe_count * mirror_count && i < 4; i++) {
        entries[i].ds_id = (i % 2U) + 1U;
    }
    return mds_cat_txn_begin(cat, MDS_CAT_TXN_WRITE, &txn) == MDS_OK &&
           mds_cat_stripe_map_put(cat, txn, fileid, stripe_count,
                                  stripe_unit, mirror_count,
                                  entries) == MDS_OK &&
           mds_cat_txn_commit(txn) == 0;
}

/* A one-stripe map of @p fileid on @p ds_id (registered, online). */
static bool put_map_on_ds(struct mds_catalogue *cat, uint64_t fileid,
                          uint32_t stripe_unit, uint32_t ds_id)
{
    struct mds_cat_txn *txn = NULL;
    struct mds_ds_map_entry entry;
    struct mds_ds_info info;

    memset(&info, 0, sizeof(info));
    info.ds_id = ds_id;
    info.state = DS_ONLINE;
    info.port = 2049;
    (void)snprintf(info.addr, sizeof(info.addr), "10.0.0.%u:/ds", ds_id);
    if (mds_cat_txn_begin(cat, MDS_CAT_TXN_WRITE, &txn) != MDS_OK ||
        mds_cat_ds_put(cat, txn, &info) != MDS_OK ||
        mds_cat_txn_commit(txn) != 0) {
        return false;
    }
    memset(&entry, 0, sizeof(entry));
    entry.ds_id = ds_id;
    return mds_cat_txn_begin(cat, MDS_CAT_TXN_WRITE, &txn) == MDS_OK &&
           mds_cat_stripe_map_put(cat, txn, fileid, 1, stripe_unit, 1,
                                  &entry) == MDS_OK &&
           mds_cat_txn_commit(txn) == 0;
}

/* An inline single-stripe inode row (no map row): its one DS entry is
 * on the inode, as the inline fast path creates files. */
static bool put_inline_stripe_inode(struct mds_catalogue *cat,
                                    const char *name, uint32_t ds_id,
                                    uint32_t stripe_unit, uint64_t size,
                                    struct mds_inode *out)
{
    struct mds_cat_txn *txn = NULL;

    if (test_create_file(cat, MDS_FILEID_ROOT, name, 0644, out) != MDS_OK) {
        return false;
    }
    out->flags = MDS_IFLAG_INLINE_STRIPE;
    out->size = size;
    out->stripe_unit = stripe_unit;
    out->inline_ds_id = ds_id;
    out->inline_fh_len = 4;
    memcpy(out->inline_fh, "fake", 4);
    return mds_cat_txn_begin(cat, MDS_CAT_TXN_WRITE, &txn) == MDS_OK &&
           mds_cat_inode_put(cat, txn, out) == MDS_OK &&
           mds_cat_txn_commit(txn) == 0;
}

static struct mds_inode hpc_inode(uint64_t fileid, uint64_t size)
{
    struct mds_inode inode;

    memset(&inode, 0, sizeof(inode));
    inode.fileid = fileid;
    inode.type = MDS_FTYPE_REG;
    inode.size = size;
    inode.flags = MDS_IFLAG_HPC_SHARED;
    return inode;
}

static void test_applies(void)
{
    struct mds_config cfg;
    struct mds_catalogue *cat;
    struct mds_proxy_ctx *proxy = NULL;
    struct object_length_ctx *ctx = NULL;
    struct object_length_ctx *off = NULL;
    struct object_length_ctx *legacy = NULL;
    struct object_length_ctx *noproxy = NULL;
    struct mds_inode inode = hpc_inode(7, 0);

    fprintf(stdout, "  applies:                          ");
    cat = open_test_catalogue();
    ASSERT_TRUE(cat != NULL);
    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    memset(&cfg, 0, sizeof(cfg));
    cfg.object_length_sync = true;
    cfg.hpc_xdr_form = MDS_HPC_XDR_FORM_AUTO;
    ASSERT_EQ(object_length_create(&cfg, cat, proxy, &ctx), MDS_OK);
    ASSERT_TRUE(object_length_enabled(ctx));
    ASSERT_TRUE(object_length_applies(ctx, &inode));
    inode.flags |= MDS_IFLAG_DYN_STRIPE;
    ASSERT_TRUE(!object_length_applies(ctx, &inode));
    /* Single-object files, HPC-Shared or not, are managed: their
     * object is cut and extended by SETATTR(size). */
    inode.flags = MDS_IFLAG_HPC_SHARED | MDS_IFLAG_INLINE_STRIPE;
    ASSERT_TRUE(object_length_applies(ctx, &inode));
    inode.flags = MDS_IFLAG_INLINE_STRIPE;
    ASSERT_TRUE(object_length_applies(ctx, &inode));
    inode.flags = MDS_IFLAG_INLINE_STRIPE | MDS_IFLAG_DYN_STRIPE;
    ASSERT_TRUE(!object_length_applies(ctx, &inode));
    /* Data in the catalogue: no object. */
    inode.flags = MDS_IFLAG_HPC_SHARED | MDS_IFLAG_INLINE;
    ASSERT_TRUE(!object_length_applies(ctx, &inode));
    inode.flags = 0;
    ASSERT_TRUE(!object_length_applies(ctx, &inode));
    inode.flags = MDS_IFLAG_HPC_SHARED;
    inode.type = MDS_FTYPE_DIR;
    ASSERT_TRUE(!object_length_applies(ctx, &inode));
    inode.type = MDS_FTYPE_REG;
    ASSERT_TRUE(!object_length_applies(ctx, NULL));
    ASSERT_TRUE(!object_length_applies(NULL, &inode));
    /* Off by configuration, off with the legacy form, off without
     * proxy I/O: a context exists, nothing applies. */
    cfg.object_length_sync = false;
    ASSERT_EQ(object_length_create(&cfg, cat, proxy, &off), MDS_OK);
    ASSERT_TRUE(!object_length_enabled(off));
    ASSERT_TRUE(!object_length_applies(off, &inode));
    cfg.object_length_sync = true;
    cfg.hpc_xdr_form = MDS_HPC_XDR_FORM_LEGACY;
    ASSERT_EQ(object_length_create(&cfg, cat, proxy, &legacy), MDS_OK);
    ASSERT_TRUE(!object_length_enabled(legacy));
    cfg.hpc_xdr_form = MDS_HPC_XDR_FORM_STRIPED;
    ASSERT_EQ(object_length_create(&cfg, cat, NULL, &noproxy), MDS_OK);
    ASSERT_TRUE(!object_length_enabled(noproxy));
    ASSERT_EQ(object_length_create(NULL, cat, proxy, &noproxy), MDS_ERR_INVAL);
    ASSERT_EQ(object_length_create(&cfg, NULL, proxy, &noproxy),
              MDS_ERR_INVAL);
    object_length_destroy(ctx);
    object_length_destroy(off);
    object_length_destroy(legacy);
    object_length_destroy(noproxy);
    object_length_destroy(NULL);
    mds_proxy_ctx_destroy(proxy);
    mds_catalogue_close(cat);
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_grow_and_set(void)
{
    struct mds_config cfg;
    struct mds_catalogue *cat;
    struct mds_proxy_ctx *proxy = NULL;
    struct object_length_ctx *ctx = NULL;
    char *ds1 = make_dir();
    char *ds2 = make_dir();
    const uint64_t fileid = 4242;
    struct mds_inode inode = hpc_inode(fileid, 302 * MIB);
    char metrics[2048];

    fprintf(stdout, "  grow_and_set:                     ");
    ASSERT_TRUE(ds1 != NULL && ds2 != NULL);
    cat = open_test_catalogue();
    ASSERT_TRUE(cat != NULL);
    ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds1), MDS_OK);
    ASSERT_EQ(mds_proxy_mount_set(proxy, 2, ds2), MDS_OK);
    memset(&cfg, 0, sizeof(cfg));
    cfg.object_length_sync = true;
    ASSERT_EQ(object_length_create(&cfg, cat, proxy, &ctx), MDS_OK);
    ASSERT_TRUE(put_map(cat, fileid, (uint32_t)MIB, 2, 1));

    /* The handover's file: 1 MiB of data at 0 (stripe 0 on ds 1) and
     * 1 MiB at 301 MiB (stripe 1 on ds 2); the objects end where the
     * client's data ends. */
    ASSERT_TRUE(put_object(ds1, fileid, 0, 0, (size_t)MIB));
    ASSERT_TRUE(put_object(ds2, fileid, 1, 301 * MIB, (size_t)MIB));
    ASSERT_EQ(object_len(ds1, fileid, 0), (int64_t)MIB);
    ASSERT_EQ(object_len(ds2, fileid, 1), (int64_t)(302 * MIB));

    /* The size grew from 1 MiB to 302 MiB: stripe 0 gets its byte at
     * 301 MiB, stripe 1 holds the last byte and is left alone. */
    ASSERT_EQ(object_length_size_grew(ctx, &inode, MIB, 302 * MIB), MDS_OK);
    ASSERT_EQ(object_len(ds1, fileid, 0), (int64_t)(301 * MIB + 1));
    ASSERT_EQ(object_len(ds2, fileid, 1), (int64_t)(302 * MIB));
    ASSERT_EQ(object_byte(ds1, fileid, 0, 301 * MIB), 0U);
    ASSERT_EQ(object_byte(ds1, fileid, 0, 0), (uint8_t)'x');
    ASSERT_EQ(object_byte(ds1, fileid, 0, 200 * MIB), 0U);   /* hole */
    /* Again: both objects are long enough, nothing is written. */
    ASSERT_EQ(object_length_size_grew(ctx, &inode, MIB, 302 * MIB), MDS_OK);
    ASSERT_EQ(object_len(ds1, fileid, 0), (int64_t)(301 * MIB + 1));
    /* A shrink or no growth is a no-op. */
    ASSERT_EQ(object_length_size_grew(ctx, &inode, 302 * MIB, 302 * MIB),
              MDS_OK);
    ASSERT_EQ(object_length_size_grew(ctx, &inode, 302 * MIB, 2 * MIB),
              MDS_OK);

    /* SETATTR(size) to 150 MiB: stripe 0's last unit is 148 (ends at
     * 149 MiB), stripe 1's is 149 (ends at 150 MiB): exact lengths. */
    inode.size = 150 * MIB;
    ASSERT_EQ(object_length_set(ctx, &inode, 150 * MIB), MDS_OK);
    ASSERT_EQ(object_len(ds1, fileid, 0), (int64_t)(149 * MIB));
    ASSERT_EQ(object_len(ds2, fileid, 1), (int64_t)(150 * MIB));
    /* Back up to 302 MiB by SETATTR: sparse tails, no data. */
    inode.size = 302 * MIB;
    ASSERT_EQ(object_length_set(ctx, &inode, 302 * MIB), MDS_OK);
    ASSERT_EQ(object_len(ds1, fileid, 0), (int64_t)(301 * MIB));
    ASSERT_EQ(object_len(ds2, fileid, 1), (int64_t)(302 * MIB));
    ASSERT_EQ(object_byte(ds2, fileid, 1, 301 * MIB), 0U);   /* discarded */
    /* To 0: both objects empty. */
    inode.size = 0;
    ASSERT_EQ(object_length_set(ctx, &inode, 0), MDS_OK);
    ASSERT_EQ(object_len(ds1, fileid, 0), 0);
    ASSERT_EQ(object_len(ds2, fileid, 1), 0);

    /* Growth from 0 to 3 MiB + 1 on empty objects: units 0 and 2 are
     * stripe 0's, units 1 and 3 stripe 1's; the size ends in unit 3,
     * so stripe 1 holds the last byte and stripe 0 needs 3 MiB. */
    inode.size = 3 * MIB + 1;
    ASSERT_EQ(object_length_size_grew(ctx, &inode, 0, 3 * MIB + 1), MDS_OK);
    ASSERT_EQ(object_len(ds1, fileid, 0), (int64_t)(3 * MIB + 1));
    ASSERT_EQ(object_len(ds2, fileid, 1), 0);

    /* A missing object cannot be grown (reported and counted); the
     * other stripe is still handled.  To 6 MiB: stripe 1 holds the
     * last byte (unit 5) and stripe 0's object, now gone, would need
     * 5 MiB.  SETATTR skips the absent object (it holds nothing) and
     * sizes the other. */
    {
        char path[512];

        (void)snprintf(path, sizeof(path), "%s/data/%llu_0_0", ds1,
                       (unsigned long long)fileid);
        ASSERT_EQ(unlink(path), 0);
    }
    inode.size = 6 * MIB;
    ASSERT_EQ(object_length_size_grew(ctx, &inode, 3 * MIB + 1, 6 * MIB),
              MDS_ERR_NOTFOUND);
    ASSERT_EQ(object_len(ds2, fileid, 1), 0);
    ASSERT_EQ(object_length_set(ctx, &inode, 6 * MIB), MDS_OK);
    ASSERT_EQ(object_len(ds2, fileid, 1), (int64_t)(6 * MIB));
    ASSERT_EQ(object_len(ds1, fileid, 0), -1);

    /* A mirrored map is skipped, counted, no error. */
    ASSERT_TRUE(put_map(cat, 4343, (uint32_t)MIB, 2, 2));
    inode = hpc_inode(4343, 10 * MIB);
    ASSERT_EQ(object_length_size_grew(ctx, &inode, 0, 10 * MIB), MDS_OK);
    ASSERT_EQ(object_length_set(ctx, &inode, 10 * MIB), MDS_OK);
    /* A single-stripe map: growth has nothing to do (the one object
     * holds the last byte), SETATTR sizes the object -- absent at
     * first, then present. */
    ASSERT_TRUE(put_map(cat, 4444, (uint32_t)MIB, 1, 1));
    inode = hpc_inode(4444, 10 * MIB);
    ASSERT_EQ(object_length_size_grew(ctx, &inode, 0, 10 * MIB), MDS_OK);
    ASSERT_EQ(object_len(ds1, 4444, 0), -1);
    ASSERT_EQ(object_length_set(ctx, &inode, 10 * MIB), MDS_OK);
    ASSERT_EQ(object_len(ds1, 4444, 0), -1);
    ASSERT_TRUE(put_object(ds1, 4444, 0, 0, (size_t)(3 * MIB)));
    ASSERT_EQ(object_length_set(ctx, &inode, MIB), MDS_OK);
    ASSERT_EQ(object_len(ds1, 4444, 0), (int64_t)MIB);
    /* No map at all: growth reports the catalogue error, SETATTR has
     * no object to size; nothing touched. */
    inode = hpc_inode(4545, 10 * MIB);
    ASSERT_EQ(object_length_size_grew(ctx, &inode, 0, 10 * MIB),
              MDS_ERR_NOTFOUND);
    ASSERT_EQ(object_length_set(ctx, &inode, MIB), MDS_OK);
    /* An object on a DS this head has not mounted cannot be sized:
     * the failure is reported (the caller fails the shrink). */
    ASSERT_TRUE(put_map_on_ds(cat, 4646, (uint32_t)MIB, 3));
    inode = hpc_inode(4646, 10 * MIB);
    ASSERT_EQ(object_length_set(ctx, &inode, MIB), MDS_ERR_NOTFOUND);
    ASSERT_EQ(object_length_size_grew(ctx, &inode, 0, 10 * MIB), MDS_OK);

    /* An inline single-stripe file of an ordinary directory: its map
     * is synthesised from the inode; SETATTR cuts and extends its one
     * object, growth leaves it to the writer. */
    {
        struct mds_inode inl;

        ASSERT_TRUE(put_inline_stripe_inode(cat, "inl", 1, (uint32_t)MIB,
                                            4 * MIB, &inl));
        ASSERT_TRUE(put_object(ds1, inl.fileid, 0, 0, (size_t)(4 * MIB)));
        ASSERT_EQ(object_length_set(ctx, &inl, 2 * MIB), MDS_OK);
        ASSERT_EQ(object_len(ds1, inl.fileid, 0), (int64_t)(2 * MIB));
        ASSERT_EQ(object_length_set(ctx, &inl, 5 * MIB), MDS_OK);
        ASSERT_EQ(object_len(ds1, inl.fileid, 0), (int64_t)(5 * MIB));
        ASSERT_EQ(object_byte(ds1, inl.fileid, 0, 3 * MIB), 0U);
        ASSERT_EQ(object_length_size_grew(ctx, &inl, 0, 9 * MIB), MDS_OK);
        ASSERT_EQ(object_len(ds1, inl.fileid, 0), (int64_t)(5 * MIB));
    }

    ASSERT_TRUE(object_length_metrics_render(ctx, metrics,
                                             sizeof(metrics)) > 0);
    ASSERT_TRUE(strstr(metrics, "pnfs_mds_object_length_sync_enabled 1\n")
                != NULL);
    ASSERT_TRUE(strstr(metrics,
                       "pnfs_mds_object_length_total{outcome=\"grown\"} 2\n")
                != NULL);
    ASSERT_TRUE(strstr(metrics,
                       "pnfs_mds_object_length_total{outcome=\"already\"} 1\n")
                != NULL);
    ASSERT_TRUE(strstr(metrics,
                       "pnfs_mds_object_length_total{outcome=\"grow_failed\"} 1\n")
                != NULL);
    ASSERT_TRUE(strstr(metrics,
                       "pnfs_mds_object_length_total{outcome=\"set\"} 10\n")
                != NULL);
    ASSERT_TRUE(strstr(metrics,
                       "pnfs_mds_object_length_total{outcome=\"set_absent\"} 2\n")
                != NULL);
    ASSERT_TRUE(strstr(metrics,
                       "pnfs_mds_object_length_total{outcome=\"set_failed\"} 1\n")
                != NULL);
    ASSERT_TRUE(strstr(metrics,
                       "pnfs_mds_object_length_total{outcome=\"file_skipped\"} 2\n")
                != NULL);
    ASSERT_EQ(object_length_metrics_render(ctx, metrics, 8), -1);
    ASSERT_EQ(object_length_metrics_render(NULL, metrics, sizeof(metrics)), 0);

    object_length_destroy(ctx);
    mds_proxy_ctx_destroy(proxy);
    mds_catalogue_close(cat);
    test_rm_rf(ds1);
    test_rm_rf(ds2);
    free(ds1);
    free(ds2);
    fprintf(stdout, "PASS\n");
    passed++;
}

int main(void)
{
    fprintf(stdout, "test_object_length:\n");
    test_needed();
    test_grow_offset();
    test_applies();
    test_grow_and_set();
    fprintf(stdout, "%d passed, %d failed\n", passed, failed);
    return failed == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}
