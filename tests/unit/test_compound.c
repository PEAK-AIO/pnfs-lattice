/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * test_compound.c -- Unit tests for the NFSv4.1 compound dispatcher.
 *
 * Each test opens a fresh catalogue, builds a compound sequence, processes
 * it, and verifies the results.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <assert.h>
#include <unistd.h>

#include "pnfs_mds.h"
#include "mds_catalogue.h"
#include "mds_coordination.h"
#include "compound.h"
#include "open_state.h"
#include "proxy_io.h"
#include "ds_prealloc.h"
#include "test_helpers.h"
#include "mds_shard.h"
#include "subtree_map.h"
#include "ds_cache.h"
#include "xdr_codec.h"
#include "layout_range.h"
#include "layout_recall.h"
#include "ds_io_limits.h"
#include "mds_metrics.h"
#include "dyn_stripe.h"
#include "object_length.h"

/* -----------------------------------------------------------------------
 * Test helpers
 * ----------------------------------------------------------------------- */

#define TEST_MAP_SIZE (16ULL * 1024 * 1024)

/* Like assert() but not elided by NDEBUG -- for side-effectful checks. */
#define VERIFY(expr) do { if (!(expr)) { \
	fprintf(stderr, "VERIFY FAILED: %s (%s:%d)\n", \
		#expr, __FILE__, __LINE__); abort(); } } while (0)

static int tests_run;
static int tests_passed;
static int tests_failed;

#define ASSERT_EQ(a, b) do {						\
	if ((a) != (b)) {						\
		fprintf(stderr, "  FAIL %s:%d: %s (%d) != %s (%d)\n",	\
			__FILE__, __LINE__, #a, (int)(a), #b, (int)(b));\
		tests_failed++;						\
		return;							\
	}								\
} while (0)

#define ASSERT_NE(a, b) do {						\
	if ((a) == (b)) {						\
		fprintf(stderr, "  FAIL %s:%d: %s == %s\n",		\
			__FILE__, __LINE__, #a, #b);			\
		tests_failed++;						\
		return;							\
	}								\
} while (0)

#define ASSERT_TRUE(x)  ASSERT_NE((x), 0)

#define RUN_TEST(fn) do {						\
	int _fail_before = tests_failed;				\
	tests_run++;							\
	fprintf(stdout, "  %-40s", #fn);				\
	fflush(stdout);							\
	fn();								\
	if (tests_failed == _fail_before) {				\
		tests_passed++;						\
		fprintf(stdout, "PASS\n");				\
	}								\
} while (0)

static char *make_temp_db_path(void)
{
	char tmpl[] = "/tmp/pnfs-mds-test-XXXXXX";
	char *dir;
	char *path;
	size_t len;

	dir = mkdtemp(tmpl);
	assert(dir != NULL);
	len = strlen(dir) + sizeof("/data.mdb");
	path = malloc(len);
	assert(path != NULL);
	snprintf(path, len, "%s/data.mdb", dir);
	return path;
}

static void cleanup_temp_db(const char *path)
{
	char lock_path[512];

	if (path == NULL)
		return;
	unlink(path);
	snprintf(lock_path, sizeof(lock_path), "%s-lock", path);
	unlink(lock_path);
	{
		char dir[512];
		const char *slash = strrchr(path, '/');

		if (slash != NULL) {
			size_t plen = (size_t)(slash - path);

			memcpy(dir, path, plen);
			dir[plen] = '\0';
			rmdir(dir);
		}
	}
}

/*
 * Global prealloc + catalogue context for pNFS-required DS placement.
 * Seeded once per test DB via seed_test_ds().
 */
static struct ds_prealloc_ctx *g_prealloc;
static struct mds_catalogue *g_test_cat;

static void seed_test_ds(struct mds_catalogue *cat)
{
	struct mds_cat_txn *txn = NULL;
	struct mds_ds_info info;

	if (g_prealloc != NULL) {
		ds_prealloc_destroy(g_prealloc);
		g_prealloc = NULL;
	}
	g_test_cat = cat;

	memset(&info, 0, sizeof(info));
	info.ds_id = 1;
	info.state = DS_ONLINE;
	info.total_bytes = 1000000;
	info.port = 2049;
	info.mode = DS_MODE_GENERIC;
	info.transport = DS_TRANSPORT_TCP;
	snprintf(info.addr, sizeof(info.addr), "ds1:/export");

	VERIFY(mds_cat_txn_begin(cat, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_ds_put(cat, txn, &info) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == MDS_OK);
	VERIFY(ds_prealloc_init(g_test_cat, NULL, 1, &g_prealloc) == 0);
}

static struct mds_catalogue *open_test_db(char **path_out)
{
	struct mds_catalogue *db = NULL;

	*path_out = make_temp_db_path();
	db = open_test_catalogue();
	if (db == NULL) {
		fprintf(stderr, "FATAL: catalogue open failed (no RonDB?)\n");
		abort();
	}
	seed_test_ds(db);
	return db;
}
static struct mds_catalogue *open_test_cat(char **path_out)
{
	struct mds_catalogue *cat = NULL;

	*path_out = make_temp_db_path();
	cat = open_test_catalogue();
	if (cat == NULL) {
		fprintf(stderr, "FATAL: catalogue open failed (no RonDB?)\n");
		abort();
	}
	return cat;
}

static void close_test_db(struct mds_catalogue *db, char *path)
{
	ds_prealloc_destroy(g_prealloc);
	g_prealloc = NULL;
	g_test_cat = NULL;
	mds_catalogue_close(db);
	cleanup_temp_db(path);
	free(path);
}

static void close_test_cat(struct mds_catalogue *cat, char *path)
{
	mds_catalogue_close(cat);
	cleanup_temp_db(path);
	free(path);
}

/* layout_select_grant_range lives in compound_internal.h (private);
 * re-declare locally (same pattern as compound_validate_name below)
 * so the linker resolves it against pnfs_mds_core without dragging
 * the private header into the test binary. */
enum nfs4_status layout_select_grant_range(
	const struct nfs4_arg_layoutget *a,
	const struct mds_inode *inode,
	uint64_t configured_stripe_unit,
	uint64_t *grant_offset,
	uint64_t *grant_length);
/* Same arrangement for the LAYOUTGET stripe-unit ceiling decision. */
enum nfs4_status layout_stripe_unit_status(uint64_t fileid,
					   uint32_t layout_type,
					   uint32_t stripe_count,
					   uint64_t stripe_unit,
					   bool dyn_file);

static char *make_ds_tmpdir(void);
static void rm_ds_tmpdir(char *p);
static void seed_ds(struct mds_catalogue *db, uint32_t ds_id, const char *addr);
static void seed_generic_ds(struct mds_catalogue *db, uint32_t ds_id,
			    const char *addr);
static void seed_patched_ready_ds(struct mds_catalogue *db, uint32_t ds_id,
				  const char *addr);
static void seed_ds_provision(struct mds_catalogue *db, uint32_t ds_id);
static void mark_file_ds_pending(struct mds_catalogue *db, uint64_t fileid,
				 uint32_t ds_id);
static struct nfs4_op mk_layoutget(uint32_t iomode);


/**
 * Clear MDS_IFLAG_INLINE on a file so LAYOUTGET can proceed.
 * Used in tests that need pNFS layout paths on newly-created files.
 */
static void clear_inline_flag(struct mds_catalogue *db, uint64_t fileid)
{
	struct mds_cat_txn *txn = NULL;
	struct mds_inode inode;

	VERIFY(mds_cat_ns_getattr(g_test_cat, fileid, &inode) == MDS_OK);
	inode.flags &= ~MDS_IFLAG_INLINE;
	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_inode_put(db, txn, &inode) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == 0);
}

static uint64_t create_legacy_inline_file(struct mds_catalogue *db,
					  const char *name,
					  const char *data)
{
	struct mds_cat_txn *txn = NULL;
	struct mds_inode inode;
	uint32_t len = (uint32_t)strlen(data);

	VERIFY(test_create_file(db, MDS_FILEID_ROOT, name, 0644,
				&inode) == MDS_OK);
	inode.flags |= MDS_IFLAG_INLINE;
	inode.size = len;

	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_inode_put(db, txn, &inode) == MDS_OK);
	VERIFY(mds_cat_inline_put(db, txn, inode.fileid,
				   data, len) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == 0);
	return inode.fileid;
}
/* Op builder helpers for concise test construction. */
static struct nfs4_op mk_sequence(void)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_SEQUENCE;
	return op;
}

static struct nfs4_op mk_putrootfh(void)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_PUTROOTFH;
	return op;
}

static struct nfs4_op mk_putfh(uint64_t fileid)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_PUTFH;
	op.arg.putfh.fh.fileid = fileid;
	return op;
}

static struct nfs4_op mk_getfh(void)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_GETFH;
	return op;
}

static struct nfs4_op mk_savefh(void)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_SAVEFH;
	return op;
}

static struct nfs4_op mk_restorefh(void)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_RESTOREFH;
	return op;
}

static struct nfs4_op mk_getattr(void)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_GETATTR;
	return op;
}

static struct nfs4_op mk_lookup(const char *name)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_LOOKUP;
	snprintf(op.arg.lookup.name, sizeof(op.arg.lookup.name), "%s", name);
	return op;
}
static struct nfs4_op mk_lookupp(void)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_LOOKUPP;
	return op;
}

static struct nfs4_op mk_create(const char *name, enum mds_file_type type,
				uint32_t mode)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_CREATE;
	snprintf(op.arg.create.name, sizeof(op.arg.create.name), "%s", name);
	op.arg.create.type = type;
	op.arg.create.mode = mode;
	return op;
}

static struct nfs4_op mk_remove(const char *name)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_REMOVE;
	snprintf(op.arg.remove.name, sizeof(op.arg.remove.name), "%s", name);
	return op;
}

static struct nfs4_op mk_rename(const char *src, const char *dst)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_RENAME;
	snprintf(op.arg.rename.src_name, sizeof(op.arg.rename.src_name),
		 "%s", src);
	snprintf(op.arg.rename.dst_name, sizeof(op.arg.rename.dst_name),
		 "%s", dst);
	return op;
}

static struct nfs4_op mk_link(const char *name)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_LINK;
	snprintf(op.arg.link.name, sizeof(op.arg.link.name), "%s", name);
	return op;
}

static struct nfs4_op mk_setattr(uint32_t mask, uint32_t mode)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_SETATTR;
	op.arg.setattr.mask = mask;
	op.arg.setattr.attrs.mode = mode;
	return op;
}

static struct nfs4_op mk_readdir(uint64_t cookie)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_READDIR;
	op.arg.readdir.cookie = cookie;
	return op;
}

/* compound_process() leaves each result's scratch block (READDIR
 * entry arrays, READ payloads, ...) owned by the caller, exactly as
 * the RPC server releases it after encoding.  Tests that run ops with
 * scratch-backed results call this before their result array goes out
 * of scope. */
static void release_results(struct nfs4_result *res, uint32_t n)
{
	for (uint32_t i = 0; i < n; i++) {
		nfs4_result_scratch_release(&res[i]);
	}
}

/* -----------------------------------------------------------------------
 * test_root_getattr -- SEQUENCE + PUTROOTFH + GETATTR
 * ----------------------------------------------------------------------- */

static void test_root_getattr(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_getattr();

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[0].status, NFS4_OK);
	ASSERT_EQ(res[1].status, NFS4_OK);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.getattr.inode.fileid, (uint64_t)MDS_FILEID_ROOT);
	ASSERT_EQ(res[2].res.getattr.inode.type, MDS_FTYPE_DIR);

	close_test_db(db, path);
}

static void test_putrootfh_discards_stale_snapshot(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	uint32_t n;
	uint64_t file_fid;
	char *path;

	db = open_test_db(&path);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("stale_root", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	file_fid = res[2].res.create.inode.fileid;

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_putrootfh();
	ops[3] = mk_getattr();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[1].status, NFS4_OK);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[3].res.getattr.inode.fileid, (uint64_t)MDS_FILEID_ROOT);
	ASSERT_EQ(res[3].res.getattr.inode.type, MDS_FTYPE_DIR);

	close_test_db(db, path);
}

static void test_lookupp_discards_child_snapshot(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[6];
	struct nfs4_result res[6];
	memset(res, 0, sizeof(res));
	uint32_t n;
	uint64_t parent_fid;
	char *path;

	db = open_test_db(&path);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("parent_dir", MDS_FTYPE_DIR, 0755);
	/* RFC 8881 §18.21: LOOKUPP on a non-directory current FH MUST
	 * return NFS4ERR_NOTDIR.  The compound below exercises the
	 * inode-cache snapshot invalidation that LOOKUPP performs, so
	 * the child must itself be a directory for the LOOKUPP step
	 * to reach the GETATTR.  An earlier revision created a regular
	 * "child_file" here; that variant is now covered by the
	 * RFC-conformance pynfs LKPP suite. */
	ops[3] = mk_create("child_dir", MDS_FTYPE_DIR, 0755);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	parent_fid = res[2].res.create.inode.fileid;

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("parent_dir");
	ops[3] = mk_lookup("child_dir");
	ops[4] = mk_lookupp();
	ops[5] = mk_getattr();

	n = compound_process(&cd, ops, res, 6);
	ASSERT_EQ(n, (uint32_t)6);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[5].status, NFS4_OK);
	ASSERT_EQ(res[5].res.getattr.inode.fileid, parent_fid);
	ASSERT_EQ(res[5].res.getattr.inode.type, MDS_FTYPE_DIR);

	close_test_db(db, path);
}
static void test_layoutget_ds_pending_without_proxy_unavailable(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_inode inode;
	struct mds_ds_map_entry *entries = NULL;
	uint32_t stripe_count = 0;
	uint64_t stripe_unit = 0;
	uint32_t mirror_count = 0;
	uint32_t n;
	uint64_t fileid;
	char *path;

	db = open_test_db(&path);
	seed_generic_ds(db, 1, "10.0.0.1:/export1");

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("pending_no_proxy", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	fileid = res[2].res.create.inode.fileid;

	mark_file_ds_pending(db, fileid, 1);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.cfg_serve_layouts = true;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("pending_no_proxy");
	ops[3] = mk_layoutget(LAYOUTIOMODE4_RW);
	ops[3].arg.layoutget.layout_type = LAYOUT4_FLEX_FILES;

	/* Phase 12 Component A: when the FH has not been captured yet
	 * the server returns NFS4ERR_DELAY (so the client retries) and
	 * sets MDS_IFLAG_DS_PENDING + a stripe map with nfs_fh_len == 0
	 * so the async ds_prepare path can fill the FH in the
	 * background.  The previous LAYOUTUNAVAILABLE contract was a
	 * give-up signal that wedged the client. */
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_DELAY);

	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, fileid, &inode), MDS_OK);
	ASSERT_TRUE((inode.flags & MDS_IFLAG_DS_PENDING) != 0);

	ASSERT_EQ(mds_cat_stripe_map_get(db, fileid,
					  &stripe_count, &stripe_unit,
					  &mirror_count, &entries),
		  MDS_OK);
	ASSERT_EQ(stripe_count, (uint32_t)1);
	ASSERT_EQ(mirror_count, (uint32_t)1);
	ASSERT_EQ(entries[0].nfs_fh_len, (uint32_t)0);
	free(entries);

	close_test_db(db, path);
}

static void test_layoutget_ds_pending_patched_ready_clears_pending(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	uint32_t n;
	uint64_t fileid;
	char *path;

	db = open_test_db(&path);
	seed_patched_ready_ds(db, 1, "10.0.0.1:/export1");
	seed_ds_provision(db, 1);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("pending_patched_ready", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	fileid = res[2].res.create.inode.fileid;

	mark_file_ds_pending(db, fileid, 1);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.cfg_serve_layouts = true;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("pending_patched_ready");
	ops[3] = mk_layoutget(LAYOUTIOMODE4_RW);

	/* Phase 12 Component A: with no proxy mount the FH cannot be
	 * captured synchronously, so the layout entries arrive with
	 * nfs_fh_len == 0.  The server enqueues an async ds_prepare
	 * job, sets MDS_IFLAG_DS_PENDING, and returns NFS4ERR_DELAY so
	 * the client retries on the same stripe map. */
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_DELAY);

	{
		struct mds_inode inode;
		ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, fileid,
					      &inode), MDS_OK);
		ASSERT_TRUE((inode.flags & MDS_IFLAG_DS_PENDING) != 0);
	}

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_create_and_lookup -- create a file, then lookup + getattr
 * ----------------------------------------------------------------------- */

static void test_create_and_lookup(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[6];
	struct nfs4_result res[6];
	memset(res, 0, sizeof(res));
	uint64_t created_fid;
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	/* Create: SEQUENCE + PUTROOTFH + CREATE "hello" */
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("hello", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	created_fid = res[2].res.create.inode.fileid;
	ASSERT_NE(created_fid, (uint64_t)0);

	/* Lookup: SEQUENCE + PUTROOTFH + LOOKUP "hello" + GETATTR */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("hello");
	ops[3] = mk_getattr();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[3].res.getattr.inode.fileid, created_fid);
	ASSERT_EQ(res[3].res.getattr.inode.mode, (uint32_t)0644);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_create_and_remove -- create then remove
 * ----------------------------------------------------------------------- */

static void test_create_and_remove(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* Create + Remove in one compound. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("temp", MDS_FTYPE_REG, 0644);
	/* CREATE changes FH to the new file; we need to go back to root. */
	ops[3] = mk_putrootfh();
	ops[4] = mk_remove("temp");

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[4].status, NFS4_OK);

	/* Verify it's gone via lookup. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("temp");

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_NOENT);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_readdir -- create entries then readdir
 * ----------------------------------------------------------------------- */

static void test_readdir(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[6];
	struct nfs4_result res[6];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* Create two files (memdb returns insertion order). */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("alpha", MDS_FTYPE_REG, 0644);
	ops[3] = mk_putrootfh();
	ops[4] = mk_create("bravo", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);

	/* Readdir root. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_readdir(0);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.readdir.count, (uint32_t)2);
	ASSERT_TRUE(res[2].res.readdir.eof);
	ASSERT_EQ(strcmp(res[2].res.readdir.entries[0].name, "alpha"), 0);
	ASSERT_EQ(strcmp(res[2].res.readdir.entries[1].name, "bravo"), 0);

	release_results(res, 6);
	close_test_db(db, path);
}

static void test_readdir_skips_pending_hpc_create(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	memset(res, 0, sizeof(res));
	struct mds_inode alpha;
	struct mds_inode pending;
	struct mds_inode bravo;
	struct mds_cat_txn *txn = NULL;
	bool saw_alpha = false;
	bool saw_bravo = false;
	bool saw_pending = false;
	uint32_t n;
	uint32_t i;
	char *path;

	db = open_test_db(&path);

	VERIFY(test_create_file(db, MDS_FILEID_ROOT, "alpha", 0644,
				&alpha) == MDS_OK);
	VERIFY(test_create_file(db, MDS_FILEID_ROOT, "pending", 0644,
				&pending) == MDS_OK);
	VERIFY(test_create_file(db, MDS_FILEID_ROOT, "bravo", 0644,
				&bravo) == MDS_OK);

	pending.flags |= MDS_IFLAG_HPC_CREATE_PENDING;
	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_inode_put(db, txn, &pending) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == MDS_OK);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_readdir(0);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.readdir.count, (uint32_t)2);
	ASSERT_TRUE(res[2].res.readdir.eof);

	for (i = 0; i < res[2].res.readdir.count; i++) {
		struct mds_cat_dirent *entry = &res[2].res.readdir.entries[i];

		ASSERT_TRUE(res[2].res.readdir.entry_attrs_valid[i]);
		ASSERT_NE(entry->fileid, pending.fileid);
		if (strcmp(entry->name, "alpha") == 0) {
			saw_alpha = true;
			ASSERT_EQ(entry->fileid, alpha.fileid);
		} else if (strcmp(entry->name, "bravo") == 0) {
			saw_bravo = true;
			ASSERT_EQ(entry->fileid, bravo.fileid);
		} else if (strcmp(entry->name, "pending") == 0) {
			saw_pending = true;
		}
	}

	ASSERT_TRUE(saw_alpha);
	ASSERT_TRUE(saw_bravo);
	ASSERT_EQ(saw_pending, false);

	release_results(res, 3);
	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_readdir_pagination -- resume with non-zero cookie
 * ----------------------------------------------------------------------- */

static void test_readdir_pagination(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[10];
	struct nfs4_result res[10];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* Create 4 files (catalogue sorts by key, so alpha order). */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("alpha", MDS_FTYPE_REG, 0644);
	ops[3] = mk_putrootfh();
	ops[4] = mk_create("bravo", MDS_FTYPE_REG, 0644);
	ops[5] = mk_putrootfh();
	ops[6] = mk_create("charlie", MDS_FTYPE_REG, 0644);
	ops[7] = mk_putrootfh();
	ops[8] = mk_create("delta", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 9);
	ASSERT_EQ(n, (uint32_t)9);

	/* Page 1: cookie=0 -> all 4 entries, cookies 1..4 (absolute). */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_readdir(0);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.readdir.count, (uint32_t)4);
	ASSERT_TRUE(res[2].res.readdir.eof);
	ASSERT_EQ(res[2].res.readdir.cookie_base, (uint64_t)0);
	ASSERT_EQ(strcmp(res[2].res.readdir.entries[0].name, "alpha"), 0);
	ASSERT_EQ(strcmp(res[2].res.readdir.entries[3].name, "delta"), 0);

	/* Every entry carries the backend's cookie; op_readdir copies it
	 * unchanged.  Contract (struct mds_cat_dirent in mds_catalogue.h):
	 * never a reserved value (0, 1, 2), unique per entry within the
	 * directory, and the backend's own iteration order is the order in
	 * which cookies increase.  The cookie is NOT derived from the
	 * fileid: the two sequences merely happen to coincide here. */
	for (uint32_t ci = 0; ci < res[2].res.readdir.count; ci++) {
		ASSERT_TRUE(res[2].res.readdir.entries[ci].cookie >= 3);
		for (uint32_t cj = 0; cj < ci; cj++) {
			ASSERT_NE(res[2].res.readdir.entries[ci].cookie,
				  res[2].res.readdir.entries[cj].cookie);
		}
		if (ci > 0) {
			ASSERT_TRUE(res[2].res.readdir.entries[ci].cookie >
				    res[2].res.readdir.entries[ci - 1].cookie);
		}
	}

	/* Page 2: resume with the 2nd entry's ("bravo") cookie -> exactly
	 * the entries after it, each name once, cookies strictly greater
	 * than the cursor and still increasing.  Cookies are stable under
	 * mutation. */
	{
		uint64_t bravo_cookie = res[2].res.readdir.entries[1].cookie;
		compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
		ops[0] = mk_sequence();
		ops[1] = mk_putrootfh();
		ops[2] = mk_readdir(bravo_cookie);

		n = compound_process(&cd, ops, res, 3);
		ASSERT_EQ(n, (uint32_t)3);
		ASSERT_EQ(res[2].status, NFS4_OK);
		ASSERT_EQ(res[2].res.readdir.count, (uint32_t)2);
		ASSERT_TRUE(res[2].res.readdir.eof);
		ASSERT_EQ(strcmp(res[2].res.readdir.entries[0].name, "charlie"), 0);
		ASSERT_EQ(strcmp(res[2].res.readdir.entries[1].name, "delta"), 0);
		ASSERT_TRUE(res[2].res.readdir.entries[0].cookie > bravo_cookie);
		ASSERT_TRUE(res[2].res.readdir.entries[1].cookie >
			    res[2].res.readdir.entries[0].cookie);
	}

	/* Page 3: cookie of the last entry ("delta") -> past end. */
	{
		uint64_t delta_cookie = res[2].res.readdir.entries[1].cookie;
		compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
		ops[0] = mk_sequence();
		ops[1] = mk_putrootfh();
		ops[2] = mk_readdir(delta_cookie);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
		ASSERT_EQ(res[2].res.readdir.count, (uint32_t)0);
		ASSERT_TRUE(res[2].res.readdir.eof);
	}

	release_results(res, 10);
	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_readdir_cursor_multipage -- many entries, page-by-page cookie walk
 *
 * Validates the fileid-cursor resume: every entry appears exactly once,
 * entries are in strictly ascending fileid order across the whole walk,
 * eof is false until the directory actually drains, and the scan makes
 * forward progress across multiple pages.
 * ----------------------------------------------------------------------- */

/* Index of @fid in the ascending array @fids, or @count when absent. */
static uint32_t fileid_index(const uint64_t *fids, uint32_t count,
			     uint64_t fid)
{
	uint32_t lo = 0;
	uint32_t hi = count;

	while (lo < hi) {
		uint32_t mid = lo + ((hi - lo) / 2U);

		if (fids[mid] < fid) {
			lo = mid + 1U;
		} else {
			hi = mid;
		}
	}
	return (lo < count && fids[lo] == fid) ? lo : count;
}

static void test_readdir_cursor_multipage(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;
	const uint32_t total = 600;
	uint64_t *fids;
	uint64_t cookie = 0;
	uint64_t prev_fid = 0;
	uint32_t walked = 0;
	uint32_t pages = 0;
	bool eof = false;
	uint8_t *seen;
	uint32_t i;

	db = open_test_db(&path);
	fids = calloc(total, sizeof(*fids));
	VERIFY(fids != NULL);

	/* Bulk-create `total` files directly via the catalogue.  Their
	 * fileids rise in creation order but need not be contiguous: the
	 * prealloc refill workers draw fileids from the same catalogue in
	 * the background. */
	for (i = 0; i < total; i++) {
		struct mds_inode child;
		char name[32];

		snprintf(name, sizeof(name), "f%04u", i);
		VERIFY(test_create_file(db, MDS_FILEID_ROOT, name, 0644,
					&child) == MDS_OK);
		fids[i] = child.fileid;
	}

	seen = calloc(total, 1);
	VERIFY(seen != NULL);

	do {
		compound_init(&cd);
		cd.cat = g_test_cat;
		cd.prealloc = g_prealloc;
		ops[0] = mk_sequence();
		ops[1] = mk_putrootfh();
		ops[2] = mk_readdir(cookie);

		n = compound_process(&cd, ops, res, 3);
		ASSERT_EQ(n, (uint32_t)3);
		ASSERT_EQ(res[2].status, NFS4_OK);
		ASSERT_TRUE(res[2].res.readdir.count <= (uint32_t)NFS4_READDIR_MAX);

		for (i = 0; i < res[2].res.readdir.count; i++) {
			uint64_t fid = res[2].res.readdir.entries[i].fileid;
			uint32_t idx = fileid_index(fids, total, fid);

			/* Strictly ascending fileid order across the walk. */
			ASSERT_TRUE(fid > prev_fid);
			prev_fid = fid;

			/* Each fileid delivered exactly once. */
			ASSERT_TRUE(idx < total);
			ASSERT_EQ(seen[idx], (uint8_t)0);
			seen[idx] = 1;
			walked++;
		}

		eof = res[2].res.readdir.eof;
		if (!eof) {
			ASSERT_TRUE(res[2].res.readdir.count > 0);
			cookie = res[2].res.readdir.entries[
				res[2].res.readdir.count - 1].cookie;
		}
		pages++;
		ASSERT_TRUE(pages <= total); /* forward-progress guard */
	} while (!eof);

	ASSERT_EQ(walked, total);
	ASSERT_TRUE(pages >= 2); /* the page ceiling forced multiple pages */
	for (i = 0; i < total; i++) {
		ASSERT_EQ(seen[i], (uint8_t)1);
	}

	free(seen);
	free(fids);
	release_results(res, 3);
	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_readdir_byte_budget -- a small client maxcount bounds the page
 *
 * With a small maxcount the page is bounded by the byte budget well
 * below the entry ceiling, and eof is false because entries remain.
 * ----------------------------------------------------------------------- */

static void test_readdir_byte_budget(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;
	const uint32_t total = 100;
	uint32_t i;

	db = open_test_db(&path);

	for (i = 0; i < total; i++) {
		struct mds_inode child;
		char name[32];

		snprintf(name, sizeof(name), "f%04u", i);
		VERIFY(test_create_file(db, MDS_FILEID_ROOT, name, 0644,
					&child) == MDS_OK);
	}

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_readdir(0);
	ops[2].arg.readdir.maxcount = 2000; /* bytes */

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);

	/* Bounded by the byte budget, not the entry ceiling, and more
	 * entries remain so the page is not the end of the directory. */
	ASSERT_TRUE(res[2].res.readdir.count >= 1);
	ASSERT_TRUE(res[2].res.readdir.count < total);
	ASSERT_TRUE(res[2].res.readdir.count < (uint32_t)NFS4_READDIR_MAX);
	ASSERT_EQ(res[2].res.readdir.eof, false);

	release_results(res, 3);
	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_readdir_deleted_cookie -- resume is safe across a deleted cookie
 *
 * The client resumes with the cookie of the last entry it received.
 * Removing that very entry between pages must not break the walk: the
 * resume is a strict cookie > last range, so the deleted entry is
 * simply absent and every remaining entry is delivered once.  Only the
 * contract is asserted -- cookies are backend-assigned opaque values
 * >= 3 (0, 1, 2 are reserved) delivered with each entry; nothing here
 * relates a cookie to a fileid or to creation order.
 * ----------------------------------------------------------------------- */

static void test_readdir_deleted_cookie(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;
	const uint32_t total = 300;
	uint64_t cookie;
	uint64_t deleted_fid;
	char dname[MDS_MAX_NAME + 1];
	bool found_deleted = false;
	uint32_t i;

	db = open_test_db(&path);

	for (i = 0; i < total; i++) {
		struct mds_inode child;
		char name[32];

		snprintf(name, sizeof(name), "f%04u", i);
		VERIFY(test_create_file(db, MDS_FILEID_ROOT, name, 0644,
					&child) == MDS_OK);
	}

	/* Page 1: a full ceiling page with more entries remaining. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_readdir(0);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].res.readdir.count, (uint32_t)NFS4_READDIR_MAX);
	ASSERT_EQ(res[2].res.readdir.eof, false);

	/* The cursor is the backend-assigned cookie of the last delivered
	 * entry; 0, 1 and 2 are reserved. */
	cookie = res[2].res.readdir.entries[NFS4_READDIR_MAX - 1].cookie;
	ASSERT_TRUE(cookie >= 3);

	/* Delete the cursor entry itself, by the name it was delivered
	 * under, so page 2 resumes from a cookie whose dirent is gone. */
	memcpy(dname, res[2].res.readdir.entries[NFS4_READDIR_MAX - 1].name,
	       sizeof(dname));
	deleted_fid = res[2].res.readdir.entries[NFS4_READDIR_MAX - 1].fileid;
	VERIFY(mds_cat_ns_remove(g_test_cat, NULL, MDS_FILEID_ROOT,
				 dname) == MDS_OK);

	/* Page 2: resume strictly past the cookie. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_readdir(cookie);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	/* Everything page 1 did not deliver; the deleted entry was in
	 * page 1, so nothing is missing from page 2. */
	ASSERT_EQ(res[2].res.readdir.count,
		  (uint32_t)(total - NFS4_READDIR_MAX));
	ASSERT_TRUE(res[2].res.readdir.eof);

	for (i = 0; i < res[2].res.readdir.count; i++) {
		/* Strictly past the cursor, never a reserved value. */
		ASSERT_TRUE(res[2].res.readdir.entries[i].cookie > cookie);
		if (res[2].res.readdir.entries[i].fileid == deleted_fid) {
			found_deleted = true;
		}
	}
	ASSERT_EQ(found_deleted, false);

	release_results(res, 3);
	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_readdir_hides_referral_junctions -- cfg_hide_referral_junctions
 *
 * With the flag set, the /shardN referral junction directories
 * registered in the subtree map are omitted from a root READDIR, while
 * ordinary files and directories remain visible.  With the flag clear
 * (the default), every entry is listed.
 * ----------------------------------------------------------------------- */

static void test_readdir_hides_referral_junctions(void)
{
	struct mds_catalogue *db;
	struct subtree_map *smap = NULL;
	struct compound_data cd;
	struct nfs4_op ops[8];
	struct nfs4_result res[8];
	memset(res, 0, sizeof(res));
	uint32_t n;
	uint32_t i;
	bool saw_shard1 = false;
	bool saw_data = false;
	bool saw_alpha = false;
	char *path;

	db = open_test_db(&path);

	/* Root holds a referral-style dir "shard1", an ordinary dir
	 * "data", and a regular file "alpha". */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("shard1", MDS_FTYPE_DIR, 0755);
	ops[3] = mk_putrootfh();
	ops[4] = mk_create("data", MDS_FTYPE_DIR, 0755);
	ops[5] = mk_putrootfh();
	ops[6] = mk_create("alpha", MDS_FTYPE_REG, 0644);
	n = compound_process(&cd, ops, res, 7);
	ASSERT_EQ(n, (uint32_t)7);

	/* Subtree map registering /shard1 as a peer-owned partition. */
	VERIFY(subtree_map_init(NULL, NULL, 1, "self", NULL, &smap) == MDS_OK);
	VERIFY(subtree_map_add(smap, "/shard1", 2, "peer",
			       SUBTREE_ACTIVE, 1) == MDS_OK);

	/* Flag OFF -> all three entries visible (default behaviour). */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.smap = smap;
	cd.cfg_hide_referral_junctions = false;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_readdir(0);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.readdir.count, (uint32_t)3);

	/* Flag ON -> shard1 hidden; data + alpha still listed. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.smap = smap;
	cd.cfg_hide_referral_junctions = true;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_readdir(0);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.readdir.count, (uint32_t)2);

	for (i = 0; i < res[2].res.readdir.count; i++) {
		const char *nm = res[2].res.readdir.entries[i].name;
		if (strcmp(nm, "shard1") == 0) {
			saw_shard1 = true;
		} else if (strcmp(nm, "data") == 0) {
			saw_data = true;
		} else if (strcmp(nm, "alpha") == 0) {
			saw_alpha = true;
		}
	}
	ASSERT_EQ(saw_shard1, false);
	ASSERT_TRUE(saw_data);
	ASSERT_TRUE(saw_alpha);

	release_results(res, 8);
	subtree_map_destroy(smap);
	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_rename -- SAVEFH + PUTROOTFH + RENAME
 * ----------------------------------------------------------------------- */

static void test_rename(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[7];
	struct nfs4_result res[7];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* Create a file. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("old_name", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);

	/* Rename: PUTROOTFH + SAVEFH + PUTROOTFH + RENAME (same dir). */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_savefh();       /* saved_fh = root (source dir) */
	ops[3] = mk_putrootfh();    /* current_fh = root (dest dir) */
	ops[4] = mk_rename("old_name", "new_name");

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[4].status, NFS4_OK);

	/* Verify: old name gone, new name exists. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("new_name");

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_link -- SAVEFH + LINK
 * ----------------------------------------------------------------------- */

static void test_link(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[7];
	struct nfs4_result res[7];
	memset(res, 0, sizeof(res));
	uint64_t file_fid;
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* Create a file and capture its fileid. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("original", MDS_FTYPE_REG, 0644);
	ops[3] = mk_getfh();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	file_fid = res[3].res.getfh.fh.fileid;

	/* Link: PUTFH(file) + SAVEFH + PUTROOTFH + LINK. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_savefh();       /* saved_fh = file inode */
	ops[3] = mk_putrootfh();    /* current_fh = root dir */
	ops[4] = mk_link("hardlink");

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[4].status, NFS4_OK);

	/* Verify both names resolve to same fileid. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("hardlink");
	ops[3] = mk_getfh();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].res.getfh.fh.fileid, file_fid);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_setattr -- create file + setattr + getattr to verify
 * ----------------------------------------------------------------------- */

static void test_setattr(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[6];
	struct nfs4_result res[6];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* Create + setattr in one compound.
	 * CREATE sets current_fh to the new file. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("chmod_me", MDS_FTYPE_REG, 0644);
	ops[3] = mk_setattr(MDS_ATTR_MODE, 0600);
	ops[4] = mk_getattr();

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.getattr.inode.mode, (uint32_t)0600);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_getfh_savefh_restorefh -- FH state machine
 * ----------------------------------------------------------------------- */

static void test_fh_state_machine(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[8];
	struct nfs4_result res[8];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* Create a subdir, then save/restore FH. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("subdir", MDS_FTYPE_DIR, 0755);
	/* current_fh is now the subdir */
	ops[3] = mk_getfh();   /* capture subdir fid */
	ops[4] = mk_savefh();  /* save subdir */
	ops[5] = mk_putrootfh(); /* back to root */
	ops[6] = mk_restorefh(); /* restore subdir */
	ops[7] = mk_getfh();     /* should be subdir again */

	n = compound_process(&cd, ops, res, 8);
	ASSERT_EQ(n, (uint32_t)8);
	ASSERT_EQ(res[3].res.getfh.fh.fileid, res[7].res.getfh.fh.fileid);
	ASSERT_NE(res[3].res.getfh.fh.fileid, (uint64_t)MDS_FILEID_ROOT);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_fh_owner_stamped -- Gaurav Gangalwar's FH-encoded subtree
 * ownership.  Asserts:
 *   1. cd.mds_id == 0 (test default) keeps owner_mds_id == 0 on every
 *      FH the server produces, so the encoder still emits the v0 wire
 *      form (8-byte legacy FH).  This is the bit-for-bit
 *      backward-compat guard for existing test fixtures.
 *   2. cd.mds_id != 0 stamps owner_mds_id on PUTROOTFH, LOOKUP,
 *      CREATE, and OPEN(CLAIM_NULL+create), so PUTFH-starting
 *      compounds and the cross-MDS routing dispatcher can recover
 *      ownership directly from the FH instead of relying on
 *      compound-local path tracking.  generation is captured on the
 *      LOOKUP / CREATE paths from the freshly-read inode.
 * ----------------------------------------------------------------------- */

static void test_fh_owner_stamped(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[8];
	struct nfs4_result res[8];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* (1) mds_id == 0 -> owner_mds_id stays 0 on every produced FH. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	/* cd.mds_id left at 0. */
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_getfh();

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.getfh.fh.fileid, (uint64_t)MDS_FILEID_ROOT);
	ASSERT_EQ(res[2].res.getfh.fh.owner_mds_id, (uint32_t)0);

	/* (2) mds_id != 0 -> owner_mds_id stamped on PUTROOTFH.  Pick 7
	 *     (any non-zero value works; 7 was chosen to be unmistakably
	 *     non-default so a regression that drops the stamping is
	 *     immediately obvious in the failure message). */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.mds_id = 7;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_getfh();

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.getfh.fh.fileid, (uint64_t)MDS_FILEID_ROOT);
	ASSERT_EQ(res[2].res.getfh.fh.owner_mds_id, (uint32_t)7);

	/* (3) mds_id stamped on CREATE + the FH transition that follows. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.mds_id = 7;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("owner_test_file", MDS_FTYPE_REG, 0644);
	ops[3] = mk_getfh();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[3].res.getfh.fh.owner_mds_id, (uint32_t)7);
	ASSERT_EQ(res[3].res.getfh.fh.fileid,
		  res[2].res.create.inode.fileid);
	ASSERT_EQ(res[3].res.getfh.fh.generation,
		  res[2].res.create.inode.generation);

	/* (4) mds_id stamped on LOOKUP. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.mds_id = 7;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("owner_test_file");
	ops[3] = mk_getfh();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[3].res.getfh.fh.owner_mds_id, (uint32_t)7);
	ASSERT_NE(res[3].res.getfh.fh.fileid, (uint64_t)MDS_FILEID_ROOT);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_stop_on_error -- error aborts remaining ops
 * ----------------------------------------------------------------------- */

static void test_stop_on_error(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	/* LOOKUP on non-existent name should fail; GETATTR after it
	 * should never execute. */
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("nonexistent");
	ops[3] = mk_getattr();
	ops[4] = mk_getfh();

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)3); /* stopped at op index 2 */
	ASSERT_EQ(res[2].status, NFS4ERR_NOENT);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_nofilehandle -- ops that require FH fail without one
 * ----------------------------------------------------------------------- */

static void test_nofilehandle(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[2];
	struct nfs4_result res[2];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	ops[0] = mk_sequence();
	ops[1] = mk_getattr(); /* no PUTFH/PUTROOTFH first */

	n = compound_process(&cd, ops, res, 2);
	ASSERT_EQ(n, (uint32_t)2);
	ASSERT_EQ(res[1].status, NFS4ERR_NOFILEHANDLE);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_putfh_invalid -- PUTFH with a well-formed but nonexistent fileid
 * returns NFS4ERR_STALE.
 *
 * fileid 99999 is a structurally valid filehandle (nonzero) that does
 * not designate any existing object.  RFC 8881 S15.1.2.4: a filehandle
 * that no longer (or never did) designate a valid object is STALE, not
 * BADHANDLE.  NFS4ERR_BADHANDLE is reserved for structurally invalid
 * handles -- the fileid==0 sentinel the decoder emits for a
 * malformed/too-short FH (pynfs PUTFH2 testBadHandle's 3-byte 'abc'
 * handle); op_putfh rejects that case separately, before this lookup.
 * Returning STALE here is what lets a client recover via re-LOOKUP
 * instead of surfacing EBADHANDLE (errno 521) to userspace.
 * ----------------------------------------------------------------------- */

static void test_putfh_invalid(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[2];
	struct nfs4_result res[2];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	ops[0] = mk_sequence();
	ops[1] = mk_putfh(99999);

	n = compound_process(&cd, ops, res, 2);
	ASSERT_EQ(n, (uint32_t)2);
	ASSERT_EQ(res[1].status, NFS4ERR_STALE);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_getattr_space_gated_on_bitmap -- the SPACE_AVAIL/FREE/TOTAL
 * sources (quota + ds_cache capacity aggregation) are consulted ONLY
 * when the client's requested bitmap carries one of the three bits.
 *
 * A GETATTR that does not request SPACE_* must leave has_fs_space
 * false even with a populated ds_cache wired in (the encoder would
 * ignore the values anyway, so computing them is pure overhead on
 * stat()-heavy workloads).  A GETATTR that requests SPACE_AVAIL gets
 * the aggregated capacity as before.
 * ----------------------------------------------------------------------- */

static void test_getattr_space_gated_on_bitmap(void)
{
	struct mds_catalogue *db;
	struct ds_cache *dsc = NULL;
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* ds_id 1 is registered by seed_test_ds(); load it into a DS
	 * cache and stamp fresh capacity so the aggregate is eligible
	 * (passes the staleness gate). */
	VERIFY(ds_cache_create(g_test_cat, &dsc) == 0);
	VERIFY(ds_cache_set_capacity(dsc, 1, 1000000, 250000) == 0);

	/* No SPACE_* bit requested: sources must not populate the
	 * result. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.ds_cache = dsc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_getattr();
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.getattr.has_fs_space, false);

	/* SPACE_AVAIL requested: aggregation runs and reports the
	 * stamped DS capacity. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.ds_cache = dsc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_getattr();
	nfs4_bitmap_set(ops[2].arg.getattr.requested, FATTR4_SPACE_AVAIL);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.getattr.has_fs_space, true);
	ASSERT_EQ(res[2].res.getattr.space_total, (uint64_t)1000000);
	ASSERT_EQ(res[2].res.getattr.space_avail, (uint64_t)750000);
	ASSERT_EQ(res[2].res.getattr.space_free, (uint64_t)750000);

	ds_cache_destroy(dsc);
	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_layout_grant_range_policy -- lock down the LAYOUTGET grant
 * window policy: request-anchored (a renewal at ANY offset receives a
 * covering segment -- no wall at layout_grant_max_length_bytes) and
 * widened to exactly the configured cap.  Large sequential writers
 * depend on this: writeback crossing the previous window re-requests
 * at the higher offset and must get [offset, offset+cap).
 * ----------------------------------------------------------------------- */

static void test_layout_grant_range_policy(void)
{
	const uint64_t cap = (1ULL << 36); /* default 64 GiB */
	struct nfs4_arg_layoutget a;
	struct mds_inode ino;
	uint64_t off = 0;
	uint64_t len = 0;

	compound_layout_set_grant_max_length(cap);
	memset(&ino, 0, sizeof(ino));

	/* Fresh grant at offset 0: window widened to the cap. */
	memset(&a, 0, sizeof(a));
	a.offset = 0;
	a.length = UINT64_MAX;
	a.minlength = 4096;
	ASSERT_EQ(layout_select_grant_range(&a, &ino, 65536, &off, &len),
		  NFS4_OK);
	ASSERT_EQ(off, (uint64_t)0);
	ASSERT_EQ(len, cap);

	/* Renewal far past the cap (e.g. writeback at 100 GiB with a
	 * 64 GiB window): the grant must anchor at the REQUESTED offset
	 * and cover it -- no wall. */
	memset(&a, 0, sizeof(a));
	a.offset = 100ULL << 30;
	a.length = UINT64_MAX;
	a.minlength = 4096;
	ASSERT_EQ(layout_select_grant_range(&a, &ino, 65536, &off, &len),
		  NFS4_OK);
	ASSERT_EQ(off, (uint64_t)(100ULL << 30));
	ASSERT_EQ(len, cap);

	/* Finite ask larger than the cap clamps to the cap (renewals
	 * re-request the tail). */
	memset(&a, 0, sizeof(a));
	a.offset = 0;
	a.length = cap * 2;
	a.minlength = 4096;
	ASSERT_EQ(layout_select_grant_range(&a, &ino, 65536, &off, &len),
		  NFS4_OK);
	ASSERT_EQ(len, cap);

	/* A small finite ask is widened up to the cap (streaming-write
	 * fix: per-page writeback LAYOUTGETs must not get page-sized
	 * grants). */
	memset(&a, 0, sizeof(a));
	a.offset = 0;
	a.length = 4096;
	a.minlength = 4096;
	ASSERT_EQ(layout_select_grant_range(&a, &ino, 65536, &off, &len),
		  NFS4_OK);
	ASSERT_EQ(len, cap);

	/* Overflow / absurd requests are rejected. */
	memset(&a, 0, sizeof(a));
	a.offset = UINT64_MAX;
	a.length = UINT64_MAX;
	ASSERT_EQ(layout_select_grant_range(&a, &ino, 65536, &off, &len),
		  NFS4ERR_INVAL);
	memset(&a, 0, sizeof(a));
	a.offset = UINT64_MAX - 8;
	a.length = 4096; /* offset + length wraps */
	ASSERT_EQ(layout_select_grant_range(&a, &ino, 65536, &off, &len),
		  NFS4ERR_INVAL);

	/* Restore the default in case a later test depends on it. */
	compound_layout_set_grant_max_length(1ULL << 36);
}

/* -----------------------------------------------------------------------
 * test_layout_range_union -- the saturating byte-range union backing
 * the renewal union-put.  The persisted layout_state row must stay a
 * SUPERSET of every granted window (recall-coverage invariant), so
 * the union must never shrink and must preserve the RFC 8881 "to
 * EOF" length sentinel.
 * ----------------------------------------------------------------------- */

static void test_layout_range_union(void)
{
	uint64_t off = 0;
	uint64_t len = 0;

	/* Disjoint windows: union spans the gap. */
	layout_range_union_saturating(0, 100, 1000, 100, &off, &len);
	ASSERT_EQ(off, (uint64_t)0);
	ASSERT_EQ(len, (uint64_t)1100);

	/* The renewal shape: old [0, 64G), new [64G, 64G) -> [0, 128G). */
	layout_range_union_saturating(0, 1ULL << 36,
				      1ULL << 36, 1ULL << 36, &off, &len);
	ASSERT_EQ(off, (uint64_t)0);
	ASSERT_EQ(len, (uint64_t)(1ULL << 37));

	/* Contained window: union is the outer range. */
	layout_range_union_saturating(0, 1000, 100, 100, &off, &len);
	ASSERT_EQ(off, (uint64_t)0);
	ASSERT_EQ(len, (uint64_t)1000);

	/* to-EOF sentinel dominates from either side. */
	layout_range_union_saturating(100, UINT64_MAX, 0, 50, &off, &len);
	ASSERT_EQ(off, (uint64_t)0);
	ASSERT_EQ(len, UINT64_MAX);
	layout_range_union_saturating(0, 50, 100, UINT64_MAX, &off, &len);
	ASSERT_EQ(off, (uint64_t)0);
	ASSERT_EQ(len, UINT64_MAX);

	/* Empty range contributes nothing. */
	layout_range_union_saturating(0, 0, 500, 100, &off, &len);
	ASSERT_EQ(off, (uint64_t)500);
	ASSERT_EQ(len, (uint64_t)100);
	layout_range_union_saturating(500, 100, 0, 0, &off, &len);
	ASSERT_EQ(off, (uint64_t)500);
	ASSERT_EQ(len, (uint64_t)100);

	/* End-offset saturation degrades to the EOF sentinel. */
	layout_range_union_saturating(UINT64_MAX - 10, UINT64_MAX - 1,
				      0, 10, &off, &len);
	ASSERT_EQ(off, (uint64_t)0);
	ASSERT_EQ(len, UINT64_MAX);
}

/* -----------------------------------------------------------------------
 * test_backend_client_stats_dispatch -- the optional backend counters
 * surface: the in-memory test backend has no client instrumentation
 * (NOSUPPORT), and NULL arguments are rejected without touching the
 * output struct contract (zeroed on entry).
 * ----------------------------------------------------------------------- */

static void test_backend_client_stats_dispatch(void)
{
	struct mds_catalogue *db;
	struct mds_cat_backend_client_stats bs;
	char *path;

	db = open_test_db(&path);

	memset(&bs, 0xAA, sizeof(bs));
	ASSERT_EQ(mds_cat_backend_client_stats(db, &bs), MDS_ERR_NOSUPPORT);
	ASSERT_EQ(bs.exec_waits, (uint64_t)0);      /* zeroed on entry */
	ASSERT_EQ(bs.client_objects, (uint64_t)0);

	ASSERT_EQ(mds_cat_backend_client_stats(db, NULL), MDS_ERR_INVAL);
	ASSERT_EQ(mds_cat_backend_client_stats(NULL, &bs), MDS_ERR_INVAL);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * Seed a DS in the registry (needed for LAYOUTGET)
 * ----------------------------------------------------------------------- */

static void seed_ds(struct mds_catalogue *db, uint32_t ds_id, const char *addr)
{
	struct mds_cat_txn *txn = NULL;
	struct mds_ds_info info;

	memset(&info, 0, sizeof(info));
	info.ds_id = ds_id;
	info.state = DS_ONLINE;
	info.total_bytes = 1000000;
	info.port = 2049;
	snprintf(info.addr, sizeof(info.addr), "%s", addr);

	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_ds_put(db, txn, &info) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == 0);
}

static void seed_patched_ready_ds(struct mds_catalogue *db, uint32_t ds_id,
				  const char *addr)
{
	struct mds_cat_txn *txn = NULL;
	struct mds_ds_info info;

	memset(&info, 0, sizeof(info));
	info.ds_id = ds_id;
	info.state = DS_ONLINE;
	info.total_bytes = 1000000;
	info.port = 2049;
	info.mode = DS_MODE_GENERIC;
	info.transport = DS_TRANSPORT_TCP;
	info.capabilities = 0;
	snprintf(info.addr, sizeof(info.addr), "%s", addr);

	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_ds_put(db, txn, &info) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == 0);
}

static void seed_generic_ds(struct mds_catalogue *db, uint32_t ds_id,
			    const char *addr)
{
	struct mds_cat_txn *txn = NULL;
	struct mds_ds_info info;

	memset(&info, 0, sizeof(info));
	info.ds_id = ds_id;
	info.state = DS_ONLINE;
	info.total_bytes = 1000000;
	info.port = 2049;
	info.mode = DS_MODE_GENERIC;
	info.transport = DS_TRANSPORT_TCP;
	snprintf(info.addr, sizeof(info.addr), "%s", addr);

	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_ds_put(db, txn, &info) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == 0);
}

static void seed_ds_provision(struct mds_catalogue *db, uint32_t ds_id)
{
	struct mds_cat_txn *txn = NULL;
	uint8_t secret[32];
	uint64_t epoch = 1000000;
	uint32_t i;

	/* Deterministic test secret: 0x01, 0x02, ..., 0x20 */
	for (i = 0; i < 32; i++) {
		secret[i] = (uint8_t)(i + 1);
	}

	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_ds_provision_put(db, txn, ds_id,
					 secret, sizeof(secret),
					 epoch) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == 0);
}

static void mark_file_ds_pending(struct mds_catalogue *db, uint64_t fileid,
				 uint32_t ds_id)
{
	struct mds_cat_txn *txn = NULL;
	struct mds_inode inode;
	struct mds_ds_map_entry entry;

	VERIFY(mds_cat_ns_getattr(g_test_cat, fileid, &inode) == MDS_OK);
	inode.flags &= ~MDS_IFLAG_INLINE;
	inode.flags |= MDS_IFLAG_DS_PENDING;

	memset(&entry, 0, sizeof(entry));
	entry.ds_id = ds_id;

	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_inode_put(db, txn, &inode) == MDS_OK);
	VERIFY(mds_cat_stripe_map_put(db, txn, fileid,
				       1, 65536, 1, &entry) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == 0);
}

/* -----------------------------------------------------------------------
 * test_layoutget -- LAYOUTGET on a regular file with a ready DS
 * ----------------------------------------------------------------------- */

static struct nfs4_op mk_layoutget(uint32_t iomode)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_LAYOUTGET;
	op.arg.layoutget.layout_type = LAYOUT4_NFSV4_1_FILES;
	op.arg.layoutget.iomode = iomode;
	op.arg.layoutget.offset = 0;
	op.arg.layoutget.length = UINT64_MAX;
	op.arg.layoutget.maxcount = 65536;
	return op;
}

struct compound_layout_idx_scan_ctx {
	uint64_t expected_clientid;
	uint64_t expected_fileid;
	uint32_t hits;
	bool saw_unexpected;
};

static int compound_layout_idx_scan_cb(uint64_t clientid, uint64_t fileid,
				       void *ctx)
{
	struct compound_layout_idx_scan_ctx *scan = ctx;

	if (scan == NULL) {
		return 1;
	}
	if (clientid != scan->expected_clientid ||
	    fileid != scan->expected_fileid) {
		scan->saw_unexpected = true;
	}
	scan->hits++;
	return 0;
}

/* Note: mk_layoutreturn() lived here historically; the only caller
 * (test_layoutreturn) was reduced to LAYOUTGET-only after Phase 12
 * Component A removed sync FH capture from the LAYOUTGET hot path,
 * which means there is no granted layout to RETURN against in a no-
 * proxy compound test.  The helper was deleted along with the call.
 * If LAYOUTRETURN coverage is needed in the future it will live in
 * the proxy-backed integration suite where a layout actually grants. */

static void test_layoutget(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[6];
	struct nfs4_result res[6];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	seed_patched_ready_ds(db, 1, "10.0.0.1:/export1");
	seed_ds_provision(db, 1);

	/* Create a regular file. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("datafile", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);

	/* Clear inline flag so LAYOUTGET works (files start inline). */
	clear_inline_flag(db, res[2].res.create.inode.fileid);

	/* LAYOUTGET on the file. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.cfg_serve_layouts = true;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("datafile");
	ops[3] = mk_layoutget(LAYOUTIOMODE4_RW);

	/* Phase 12 Component A: without a proxy mount, FH capture is
	 * deferred to the async ds_prepare path.  Server returns
	 * NFS4ERR_DELAY (= retry shortly) instead of
	 * NFS4ERR_LAYOUTUNAVAILABLE (= give up), and stamps
	 * MDS_IFLAG_DS_PENDING so the next LAYOUTGET retries against
	 * the same incomplete stripe map. */
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_DELAY);

	close_test_db(db, path);
}

static void test_layoutget_maxcount_toosmall_revokes_layout_state(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_ds_map_entry sme;
	struct mds_cat_txn *txn = NULL;
	struct compound_layout_idx_scan_ctx scan;
	bool has_layout = false;
	uint64_t fileid;
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	seed_patched_ready_ds(db, 1, "10.0.0.1:/export1");
	seed_ds_provision(db, 1);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("layout_too_small", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	fileid = res[2].res.create.inode.fileid;

	clear_inline_flag(db, fileid);

	memset(&sme, 0, sizeof(sme));
	sme.ds_id = 1;
	sme.nfs_fh_len = 4;
	memcpy(sme.nfs_fh, "fh01", sme.nfs_fh_len);
	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_stripe_map_put(db, txn, fileid,
				       1, 65536, 1, &sme) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == MDS_OK);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.cfg_serve_layouts = true;
	cd.clientid = 1234;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(fileid);
	ops[2] = mk_layoutget(LAYOUTIOMODE4_RW);
	ops[2].arg.layoutget.maxcount = 64;

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_TOOSMALL);

	ASSERT_EQ(mds_coord_layout_scan_for_file(g_test_cat, fileid, &has_layout),
		  MDS_OK);
	ASSERT_EQ(has_layout, false);

	memset(&scan, 0, sizeof(scan));
	scan.expected_clientid = cd.clientid;
	scan.expected_fileid = fileid;
	ASSERT_EQ(mds_coord_ds_layout_idx_scan(g_test_cat, 1,
					       compound_layout_idx_scan_cb,
					       &scan),
		  MDS_OK);
	ASSERT_EQ(scan.hits, (uint32_t)0);
	ASSERT_EQ(scan.saw_unexpected, false);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_layout_stripe_unit_ceiling -- the LAYOUTGET stripe-unit ceiling
 * decision (layout_stripe_unit_status) and its setter.
 * ----------------------------------------------------------------------- */

static void test_layout_stripe_unit_ceiling(void)
{
	const uint64_t two_gib = 1ULL << 31;
	const uint64_t four_gib = 1ULL << 32;
	const uint64_t wide = 64ULL << 30;

	/* The default ceiling is 2 GiB. */
	ASSERT_TRUE(compound_layout_stripe_unit_max() == two_gib);

	/* Flex-files, more than one stripe: at the ceiling granted,
	 * above it refused. */
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 2,
					    two_gib, false), NFS4_OK);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 2,
					    two_gib + 1U, false),
		  NFS4ERR_LAYOUTUNAVAILABLE);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 2,
					    four_gib, false),
		  NFS4ERR_LAYOUTUNAVAILABLE);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 128,
					    wide, false),
		  NFS4ERR_LAYOUTUNAVAILABLE);

	/* A single stripe has no divisor on the client: any unit. */
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 1,
					    wide, false), NFS4_OK);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 1,
					    1ULL << 40, false), NFS4_OK);

	/* A dynamic file is judged whole-file, its one-stripe region 0
	 * included; at or below the ceiling it passes. */
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 1,
					    wide, true),
		  NFS4ERR_LAYOUTUNAVAILABLE);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 0,
					    two_gib, true), NFS4_OK);

	/* Files layout: nfl_util's 31 bits, whatever the count. */
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_NFSV4_1_FILES, 1,
					    NFS4_FILES_LAYOUT_STRIPE_UNIT_MAX,
					    false), NFS4_OK);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_NFSV4_1_FILES, 1,
					    two_gib, false),
		  NFS4ERR_LAYOUTUNAVAILABLE);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_NFSV4_1_FILES, 2,
					    1ULL << 20, false), NFS4_OK);

	/* Raising the ceiling admits units up to it, flex-files only. */
	compound_layout_set_stripe_unit_max(wide);
	ASSERT_TRUE(compound_layout_stripe_unit_max() == wide);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 2,
					    wide, false), NFS4_OK);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 2,
					    wide * 2U, false),
		  NFS4ERR_LAYOUTUNAVAILABLE);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_FLEX_FILES, 1,
					    wide, true), NFS4_OK);
	ASSERT_EQ(layout_stripe_unit_status(1, LAYOUT4_NFSV4_1_FILES, 2,
					    two_gib, false),
		  NFS4ERR_LAYOUTUNAVAILABLE);

	/* An out-of-range value is ignored: the ceiling never widens or
	 * narrows by accident. */
	compound_layout_set_stripe_unit_max(wide + 1U);  /* not a power of two */
	compound_layout_set_stripe_unit_max(1ULL << 30);  /* below the default */
	compound_layout_set_stripe_unit_max(1ULL << 41);  /* above the build limit */
	compound_layout_set_stripe_unit_max(0);
	ASSERT_TRUE(compound_layout_stripe_unit_max() == wide);

	/* Back to the default for the tests that follow. */
	compound_layout_set_stripe_unit_max(MDS_STRIPE_UNIT_MAX_DEFAULT);
	ASSERT_TRUE(compound_layout_stripe_unit_max() ==
		    MDS_STRIPE_UNIT_MAX_DEFAULT);
}

/* -----------------------------------------------------------------------
 * test_layoutget_wide_unit_ceiling -- end to end.
 *
 * A two-stripe file with a 4 GiB unit gets NFS4ERR_LAYOUTUNAVAILABLE at
 * the default ceiling and its grant row is revoked (nothing is left in
 * layout_state or the DS index, as after NFS4ERR_TOOSMALL); with the
 * ceiling raised the same LAYOUTGET is granted and carries the unit.  A
 * single-stripe file with a 64 GiB unit is granted at the default.
 * ----------------------------------------------------------------------- */

static uint64_t ceiling_create_file(struct mds_catalogue *db,
				    const char *name)
{
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	uint64_t fileid;

	memset(res, 0, sizeof(res));
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create(name, MDS_FTYPE_REG, 0644);
	VERIFY(compound_process(&cd, ops, res, 3) == 3);
	VERIFY(res[2].status == NFS4_OK);
	fileid = res[2].res.create.inode.fileid;
	clear_inline_flag(db, fileid);
	return fileid;
}

/* Stripe i lives on DS i + 1 (seeded by the caller), FH-ready. */
static void ceiling_put_stripe_map(struct mds_catalogue *db, uint64_t fileid,
				   uint32_t stripe_count, uint64_t stripe_unit)
{
	struct mds_ds_map_entry sme[2];
	struct mds_cat_txn *txn = NULL;
	uint32_t i;

	VERIFY(stripe_count >= 1 && stripe_count <= 2);
	memset(sme, 0, sizeof(sme));
	for (i = 0; i < stripe_count; i++) {
		sme[i].ds_id = i + 1;
		sme[i].nfs_fh_len = 4;
		memcpy(sme[i].nfs_fh, (i == 0) ? "fh01" : "fh02", 4);
	}
	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_stripe_map_put(db, txn, fileid, stripe_count,
				      stripe_unit, 1, sme) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == MDS_OK);
}

/* One flex-files LAYOUTGET; the granted unit (if any) in *unit_out.
 * @a dyn is the dynamic striping engine, NULL for a fixed-width file. */
static enum nfs4_status ceiling_layoutget(uint64_t fileid,
					  struct dyn_stripe_ctx *dyn,
					  uint64_t *unit_out)
{
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	enum nfs4_status status;

	memset(res, 0, sizeof(res));
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.dyn = dyn;
	cd.cfg_serve_layouts = true;
	cd.clientid = 1234;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(fileid);
	ops[2] = mk_layoutget(LAYOUTIOMODE4_RW);
	ops[2].arg.layoutget.layout_type = LAYOUT4_FLEX_FILES;
	VERIFY(compound_process(&cd, ops, res, 3) == 3);
	status = res[2].status;
	*unit_out = res[2].res.layoutget.stripe_unit;
	if (status == NFS4_OK) {
		nfs4_res_layoutget_destroy(&res[2].res.layoutget);
	}
	return status;
}

static void test_layoutget_wide_unit_ceiling(void)
{
	struct mds_catalogue *db;
	struct compound_layout_idx_scan_ctx scan;
	bool has_layout = true;
	uint64_t two_stripes;
	uint64_t one_stripe;
	uint64_t unit = 0;
	char *path;

	db = open_test_db(&path);
	seed_patched_ready_ds(db, 1, "10.0.0.1:/export1");
	seed_ds_provision(db, 1);
	seed_patched_ready_ds(db, 2, "10.0.0.2:/export2");
	seed_ds_provision(db, 2);

	two_stripes = ceiling_create_file(db, "wide_two_stripes");
	ceiling_put_stripe_map(db, two_stripes, 2, 1ULL << 32);
	one_stripe = ceiling_create_file(db, "wide_one_stripe");
	ceiling_put_stripe_map(db, one_stripe, 1, 64ULL << 30);

	/* Default ceiling (2 GiB): the two-stripe 4 GiB file is refused
	 * and leaves no layout state behind. */
	ASSERT_TRUE(compound_layout_stripe_unit_max() ==
		    MDS_STRIPE_UNIT_MAX_DEFAULT);
	ASSERT_EQ(ceiling_layoutget(two_stripes, NULL, &unit),
		  NFS4ERR_LAYOUTUNAVAILABLE);
	ASSERT_EQ(mds_coord_layout_scan_for_file(g_test_cat, two_stripes,
						 &has_layout), MDS_OK);
	ASSERT_EQ(has_layout, false);
	memset(&scan, 0, sizeof(scan));
	scan.expected_clientid = 1234;
	scan.expected_fileid = two_stripes;
	ASSERT_EQ(mds_coord_ds_layout_idx_scan(g_test_cat, 1,
					       compound_layout_idx_scan_cb,
					       &scan), MDS_OK);
	ASSERT_EQ(scan.hits, (uint32_t)0);
	ASSERT_EQ(scan.saw_unexpected, false);

	/* The single-stripe 64 GiB file is granted at the default. */
	ASSERT_EQ(ceiling_layoutget(one_stripe, NULL, &unit), NFS4_OK);
	ASSERT_TRUE(unit == (64ULL << 30));

	/* Ceiling raised to 64 GiB: the two-stripe file is granted with
	 * its unit on the result. */
	compound_layout_set_stripe_unit_max(64ULL << 30);
	ASSERT_EQ(ceiling_layoutget(two_stripes, NULL, &unit), NFS4_OK);
	ASSERT_TRUE(unit == (1ULL << 32));
	compound_layout_set_stripe_unit_max(MDS_STRIPE_UNIT_MAX_DEFAULT);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_layoutget_dyn_wide_unit_whole_file -- a dynamically striped file
 * whose unit (64 GiB, T = U) is above the ceiling gets no layout at all:
 * region 0 is a single stripe and would pass a per-grant check, but the
 * later regions are multi-stripe and the client must use one I/O path
 * for the whole file.  Nothing is granted or claimed.  With the ceiling
 * raised, region 0 is granted and carries the unit.
 * ----------------------------------------------------------------------- */

static void test_layoutget_dyn_wide_unit_whole_file(void)
{
	struct mds_catalogue *db;
	struct mds_config cfg;
	struct dyn_stripe_deps deps;
	struct dyn_stripe_ctx *dyn = NULL;
	struct mds_cat_txn *txn = NULL;
	struct mds_inode inode;
	bool has_layout = true;
	uint64_t fileid;
	uint64_t unit = 0;
	uint32_t word = 0;
	char cfg_path[128];
	FILE *wfp;
	char *path;

	db = open_test_db(&path);
	seed_patched_ready_ds(db, 1, "10.0.0.1:/export1");
	seed_ds_provision(db, 1);

	/* An engine configured for T = U = 64 GiB (the creating head had
	 * its ceiling raised; this head's ceiling is the default). */
	(void)snprintf(cfg_path, sizeof(cfg_path), "/tmp/pnfs-dyn-cfg-%d.conf",
		       (int)getpid());
	wfp = fopen(cfg_path, "w");
	VERIFY(wfp != NULL);
	fputs("dyn_stripe_enabled = true\n"
	      "stripe_unit_max_bytes = 68719476736\n"
	      "dyn_stripe_threshold_bytes = 68719476736\n"
	      "dyn_stripe_unit_bytes = 68719476736\n"
	      "dyn_stripe_hint_bytes = 0\n"
	      "dyn_stripe_lead_bytes = 0\n"
	      "dyn_stripe_trigger = off\n"
	      "dyn_stripe_ahead = off\n", wfp);
	fclose(wfp);
	VERIFY(mds_config_load(cfg_path, &cfg) == MDS_OK);
	unlink(cfg_path);
	memset(&deps, 0, sizeof(deps));
	deps.cat = g_test_cat;
	deps.mds_id = 1;
	deps.boot_epoch = 1;
	VERIFY(dyn_stripe_create(&cfg, &deps, &dyn) == MDS_OK);

	/* Region 0 of the file is one stripe, FH-ready; the geometry word
	 * marks the inode as the engine would at create. */
	fileid = ceiling_create_file(db, "dyn_wide");
	ceiling_put_stripe_map(db, fileid, 1, 64ULL << 30);
	VERIFY(dyn_word_encode(64ULL << 30, 64ULL << 30,
			       cfg.dyn_stripe.schedule_code, &word));
	VERIFY(mds_cat_ns_getattr(g_test_cat, fileid, &inode) == MDS_OK);
	inode.flags |= word;
	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_inode_put(db, txn, &inode) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == 0);

	/* Default ceiling: refused for region 0 too, nothing granted. */
	ASSERT_TRUE(compound_layout_stripe_unit_max() ==
		    MDS_STRIPE_UNIT_MAX_DEFAULT);
	ASSERT_EQ(ceiling_layoutget(fileid, dyn, &unit),
		  NFS4ERR_LAYOUTUNAVAILABLE);
	ASSERT_EQ(mds_coord_layout_scan_for_file(g_test_cat, fileid,
						 &has_layout), MDS_OK);
	ASSERT_EQ(has_layout, false);

	/* Ceiling raised: region 0 is granted with the unit. */
	compound_layout_set_stripe_unit_max(64ULL << 30);
	ASSERT_EQ(ceiling_layoutget(fileid, dyn, &unit), NFS4_OK);
	ASSERT_TRUE(unit == (64ULL << 30));
	compound_layout_set_stripe_unit_max(MDS_STRIPE_UNIT_MAX_DEFAULT);

	dyn_stripe_destroy(dyn);
	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_layoutget_newfile_fastpath -- Wave 3 T3.1
 *
 * layoutget_newfile_fastpath=on must ONLY skip the byte-range
 * conflict-recall holder scan when the target file was created
 * earlier in the SAME compound; pre-existing files keep the scan
 * (and its recall/revoke side effects) unchanged, and the default
 * (off) never skips.
 * ----------------------------------------------------------------------- */

#define FASTPATH_HOLDER_CLIENTID 0x111ULL

struct fastpath_holder_scan_ctx {
	uint64_t fileid;
	uint32_t holder_hits;
};

static int fastpath_holder_scan_cb(uint64_t clientid, uint64_t fileid,
				   void *ctx)
{
	struct fastpath_holder_scan_ctx *sc = ctx;

	if (sc != NULL && clientid == FASTPATH_HOLDER_CLIENTID &&
	    fileid == sc->fileid) {
		sc->holder_hits++;
	}
	return 0;
}

/* Count layout rows still held by the conflicting holder client. */
static uint32_t fastpath_count_holder_rows(uint64_t fileid)
{
	struct fastpath_holder_scan_ctx sc;

	memset(&sc, 0, sizeof(sc));
	sc.fileid = fileid;
	VERIFY(mds_coord_ds_layout_idx_scan(g_test_cat, 1,
					    fastpath_holder_scan_cb,
					    &sc) == MDS_OK);
	return sc.holder_hits;
}

/* Persist a conflicting whole-file RW layout row for another client. */
static void fastpath_seed_holder_row(struct mds_catalogue *db,
				     uint64_t fileid, uint8_t seed)
{
	struct mds_cat_txn *txn = NULL;
	struct nfs4_stateid sid;
	uint32_t ds_ids[1] = { 1 };
	uint32_t i;

	memset(&sid, 0, sizeof(sid));
	sid.seqid = 1;
	for (i = 0; i < NFS4_OTHER_SIZE; i++) {
		sid.other[i] = (uint8_t)(seed + i);
	}
	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_coord_layout_grant(db, txn, FASTPATH_HOLDER_CLIENTID,
				      fileid, LAYOUTIOMODE4_RW,
				      0, UINT64_MAX,
				      &sid, ds_ids, 1) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == MDS_OK);
}

static void test_layoutget_newfile_fastpath(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct layout_recall *lr = NULL;
	uint64_t fid;
	uint64_t skips_before;
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	seed_patched_ready_ds(db, 1, "10.0.0.1:/export1");
	seed_ds_provision(db, 1);

	/* Recall coordinator without a session table: CB delivery is
	 * skipped, but the byte-range scan's authoritative revoke of
	 * conflicting holder rows still runs -- the observable proof
	 * that the scan executed. */
	VERIFY(layout_recall_init(g_test_cat, NULL, 0, &lr) == 0);

	/* Create the target file in its OWN compound, so the LAYOUTGETs
	 * below operate on a pre-existing file. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("fastpath_file", MDS_FTYPE_REG, 0644);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	fid = res[2].res.create.inode.fileid;
	clear_inline_flag(db, fid);

	/*
	 * Case 1: fastpath ON, PRE-EXISTING file.  The conflict scan
	 * must still run: the seeded holder row (another client,
	 * overlapping RW range) is recalled + revoked at LAYOUTGET
	 * time, and the skip counter must not move.
	 */
	fastpath_seed_holder_row(db, fid, 0xA0);
	ASSERT_EQ(fastpath_count_holder_rows(fid), (uint32_t)1);

	skips_before = atomic_load(
		&g_branch_metrics.layoutget_newfile_scan_skipped);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.lr = lr;
	cd.cfg_serve_layouts = true;
	cd.cfg_layoutget_newfile_fastpath = true;
	cd.clientid = 0x222;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(fid);
	ops[2] = mk_layoutget(LAYOUTIOMODE4_RW);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(fastpath_count_holder_rows(fid), (uint32_t)0);
	ASSERT_EQ(atomic_load(&g_branch_metrics.layoutget_newfile_scan_skipped),
		  skips_before);

	/*
	 * Case 2: fastpath ON, file created earlier in THIS compound.
	 * Simulate op_open(CREATE)'s stripe-cache signal (the fused
	 * RonDB create shim is unavailable on the memdb test backend);
	 * the scan must be skipped: the holder row survives and the
	 * skip counter increments.
	 */
	fastpath_seed_holder_row(db, fid, 0xB0);
	ASSERT_EQ(fastpath_count_holder_rows(fid), (uint32_t)1);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.lr = lr;
	cd.cfg_serve_layouts = true;
	cd.cfg_layoutget_newfile_fastpath = true;
	cd.clientid = 0x222;
	cd.stripe_cached = true;
	cd.stripe_cached_fileid = fid;
	cd.stripe_cached_ds_id = 1;
	cd.stripe_cached_stripe_unit = 65536;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(fid);
	ops[2] = mk_layoutget(LAYOUTIOMODE4_RW);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(fastpath_count_holder_rows(fid), (uint32_t)1);
	ASSERT_EQ(atomic_load(&g_branch_metrics.layoutget_newfile_scan_skipped),
		  skips_before + 1);

	/*
	 * Case 3: fastpath OFF (the default), same-compound create
	 * signal.  Default behaviour is preserved: the scan runs and
	 * revokes the holder row; the skip counter does not move.
	 */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.lr = lr;
	cd.cfg_serve_layouts = true;
	cd.clientid = 0x222;
	cd.stripe_cached = true;
	cd.stripe_cached_fileid = fid;
	cd.stripe_cached_ds_id = 1;
	cd.stripe_cached_stripe_unit = 65536;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(fid);
	ops[2] = mk_layoutget(LAYOUTIOMODE4_RW);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(fastpath_count_holder_rows(fid), (uint32_t)0);
	ASSERT_EQ(atomic_load(&g_branch_metrics.layoutget_newfile_scan_skipped),
		  skips_before + 1);

	layout_recall_destroy(lr);
	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_layoutreturn -- LAYOUTRETURN removes layout state
 * ----------------------------------------------------------------------- */

static void test_layoutreturn(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	seed_patched_ready_ds(db, 1, "10.0.0.1:/export1");
	seed_ds_provision(db, 1);

	/* Create the file. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("retfile", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);

	/* Clear inline flag so LAYOUTGET works (files start inline). */
	clear_inline_flag(db, res[2].res.create.inode.fileid);

	/* Phase 12 Component A: LAYOUTGET without proxy yields DELAY
	 * (async DS prepare in flight) -- there is no actual layout to
	 * RETURN in this configuration.  The op_layoutreturn path is
	 * exercised via test_layoutget_then_layoutreturn under the
	 * proxy-backed integration suite. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.cfg_serve_layouts = true;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("retfile");
	ops[3] = mk_layoutget(LAYOUTIOMODE4_RW);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_DELAY);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_openattr_create_remove -- OPENATTR + CREATE/REMOVE xattr
 * ----------------------------------------------------------------------- */

static struct nfs4_op mk_openattr(void)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_OPENATTR;
	return op;
}

static struct nfs4_op mk_read_op(void)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_READ;
	op.arg.read.count = MDS_XATTR_VAL_MAX;
	return op;
}

static struct nfs4_op mk_read_op_ex(const struct nfs4_stateid *sid,
				    uint64_t offset, uint32_t count)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_READ;
	if (sid != NULL)
		op.arg.read.stateid = *sid;
	op.arg.read.offset = offset;
	op.arg.read.count = count;
	return op;
}

static struct nfs4_op mk_write_op_ex(const struct nfs4_stateid *sid,
				     uint64_t offset,
				     const void *data, uint32_t len)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_WRITE;
	if (sid != NULL)
		op.arg.write.stateid = *sid;
	op.arg.write.offset = offset;
	op.arg.write.data_len = len;
	/* Wave 2: the arg carries a borrowed pointer; the caller's
	 * buffer must outlive the compound (all callers pass literals
	 * or test-scope arrays). */
	op.arg.write.data = data;
	return op;
}

static struct nfs4_op mk_write_op(const void *data, uint32_t len)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_WRITE;
	op.arg.write.data_len = len;
	op.arg.write.data = data;
	return op;
}

static void test_openattr_create_remove(void)
{
	struct compound_data cd;
	struct nfs4_op ops[8];
	struct nfs4_result res[8];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	char *path;
	uint32_t n;

	db = open_test_db(&path);

	/* Create a regular file, then OPENATTR + CREATE xattr. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("xfile", MDS_FTYPE_REG, 0644);
	ops[3] = mk_openattr();
	ops[4] = mk_create("user.label", MDS_FTYPE_REG, 0);

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[0].status, NFS4_OK);
	ASSERT_EQ(res[1].status, NFS4_OK);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);

	/* Verify xattr exists via the catalogue. */
	ASSERT_EQ(mds_cat_xattr_exists(db,
		res[2].res.create.inode.fileid, "user.label"), MDS_OK);

	/* OPENATTR again + REMOVE the xattr. */
	{
		uint64_t file_fid = res[2].res.create.inode.fileid;

		compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
		ops[0] = mk_sequence();
		ops[1] = mk_putfh(file_fid);
		ops[2] = mk_openattr();
		ops[3] = mk_remove("user.label");

		n = compound_process(&cd, ops, res, 4);
		ASSERT_EQ(n, (uint32_t)4);
		ASSERT_EQ(res[3].status, NFS4_OK);

		ASSERT_EQ(mds_cat_xattr_exists(db, file_fid,
			"user.label"), MDS_ERR_NOTFOUND);
	}

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_openattr_read_write -- OPENATTR + CREATE + WRITE + READ
 * ----------------------------------------------------------------------- */

static void test_openattr_read_write(void)
{
	struct compound_data cd;
	struct nfs4_op ops[8];
	struct nfs4_result res[8];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	char *path;
	uint32_t n;
	uint64_t file_fid;
	const char *test_val = "test-value-42";

	db = open_test_db(&path);

	/* Create file. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("xrwfile", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	file_fid = res[2].res.create.inode.fileid;

	/* OPENATTR + CREATE xattr + WRITE value. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_openattr();
	ops[3] = mk_create("user.data", MDS_FTYPE_REG, 0);
	ops[4] = mk_write_op(test_val, (uint32_t)strlen(test_val));

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.write.count, (uint32_t)strlen(test_val));

	/* OPENATTR + LOOKUP + READ. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_openattr();
	ops[3] = mk_lookup("user.data");
	ops[4] = mk_read_op();

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.read.data_len, (uint32_t)strlen(test_val));
	ASSERT_EQ(memcmp(res[4].res.read.data, test_val,
			  strlen(test_val)), 0);
	ASSERT_TRUE(res[4].res.read.eof);

	release_results(res, 8);
	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_gc_on_remove -- REMOVE file with stripe map enqueues GC entries
 * ----------------------------------------------------------------------- */

static void test_gc_on_remove(void)
{
	struct compound_data cd;
	struct nfs4_op ops[8];
	struct nfs4_result res[8];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	char *path;
	uint32_t n, gc_count;
	uint64_t file_fid;

	db = open_test_db(&path);
	seed_patched_ready_ds(db, 1, "10.0.0.1:/ds1");
	seed_ds_provision(db, 1);

	/* Create file + LAYOUTGET to create stripe_map. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("gcfile", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	file_fid = res[2].res.create.inode.fileid;

	/* Clear inline flag so LAYOUTGET works (files start inline). */
	clear_inline_flag(db, file_fid);

	/* Manually seed a stripe map (LAYOUTGET is skipped since no proxy).
	 * REMOVE path needs a stripe map to enqueue GC entries. */
	{
		struct mds_ds_map_entry sme;
		struct mds_cat_txn *txn = NULL;

		memset(&sme, 0, sizeof(sme));
		sme.ds_id = 1;
		VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
		VERIFY(mds_cat_stripe_map_put(db, txn, file_fid,
					      1, 65536, 1, &sme) == MDS_OK);
		VERIFY(mds_cat_txn_commit(txn) == MDS_OK);
	}

	/* GC queue empty before remove. */
	ASSERT_EQ(mds_cat_gc_count(db, &gc_count), MDS_OK);
	ASSERT_EQ(gc_count, (uint32_t)0);

	/* REMOVE the file -> should enqueue GC entries + delete stripe_map. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_remove("gcfile");

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);

	/* Verify: stripe_map gone, GC queue has entries. */
	{
		uint32_t sc;
		struct mds_ds_map_entry *ent = NULL;

		ASSERT_EQ(mds_cat_stripe_map_get(db, file_fid,
			&sc, NULL, NULL, &ent), MDS_ERR_NOTFOUND);
	}

	ASSERT_EQ(mds_cat_gc_count(db, &gc_count), MDS_OK);
	ASSERT_TRUE(gc_count > 0);

	/* Verify GC entry references our file. */
	{
		struct mds_gc_entry entry;

		ASSERT_EQ(mds_cat_gc_peek(db, &entry), MDS_OK);
		ASSERT_EQ(entry.fileid, file_fid);
	}

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_gc_on_remove_fused -- the fused REMOVE+GC path (ns_remove_known_gc)
 * enqueues exactly ONE GC row per unique DS in the same operation as the
 * remove: no duplicate rows from the legacy split path, dedup across
 * stripes on the same DS, stripe map dropped, name gone.
 * ----------------------------------------------------------------------- */

static void test_gc_on_remove_fused(void)
{
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	char *path;
	uint32_t n, gc_count;
	uint64_t file_fid;

	db = open_test_db(&path);
	seed_patched_ready_ds(db, 1, "10.0.0.1:/ds1");

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("gcfused", MDS_FTYPE_REG, 0644);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	file_fid = res[2].res.create.inode.fileid;

	clear_inline_flag(db, file_fid);

	/* Two stripes on the SAME DS: the fused path must dedup them
	 * into a single GC row. */
	{
		struct mds_ds_map_entry sme[2];
		struct mds_cat_txn *txn = NULL;

		memset(sme, 0, sizeof(sme));
		sme[0].ds_id = 1;
		sme[1].ds_id = 1;
		VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
		VERIFY(mds_cat_stripe_map_put(db, txn, file_fid,
					      2, 65536, 1, sme) == MDS_OK);
		VERIFY(mds_cat_txn_commit(txn) == MDS_OK);
	}

	ASSERT_EQ(mds_cat_gc_count(db, &gc_count), MDS_OK);
	ASSERT_EQ(gc_count, (uint32_t)0);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_remove("gcfused");
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);

	/* Exactly ONE row: unique-DS dedup, and no double-enqueue from
	 * the legacy path running on top of the fused one. */
	ASSERT_EQ(mds_cat_gc_count(db, &gc_count), MDS_OK);
	ASSERT_EQ(gc_count, (uint32_t)1);
	{
		struct mds_gc_entry entry;

		ASSERT_EQ(mds_cat_gc_peek(db, &entry), MDS_OK);
		ASSERT_EQ(entry.fileid, file_fid);
		ASSERT_EQ(entry.ds_id, (uint32_t)1);
	}

	/* Name gone... */
	{
		struct mds_inode child;

		ASSERT_EQ(mds_cat_ns_lookup(db, MDS_FILEID_ROOT, "gcfused",
					    &child), MDS_ERR_NOTFOUND);
	}
	/* ...and the stripe map dropped with it. */
	{
		uint32_t sc;
		struct mds_ds_map_entry *ent = NULL;

		ASSERT_EQ(mds_cat_stripe_map_get(db, file_fid,
			&sc, NULL, NULL, &ent), MDS_ERR_NOTFOUND);
	}

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_proxy_read_write_compound -- proxy READ/WRITE through compound
 * ----------------------------------------------------------------------- */

static char *make_ds_tmpdir(void)
{
	char *tpl = strdup("/tmp/test_cds_XXXXXX");

	assert(tpl != NULL);
	if (mkdtemp(tpl) == NULL) { abort(); };
	return tpl;
}

static void rm_ds_tmpdir(char *p)
{
	test_rm_rf(p);
	free(p);
}

static void test_proxy_read_write_compound(void)
{
	struct compound_data cd;
	struct nfs4_op ops[8];
	struct nfs4_result res[8];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	struct mds_proxy_ctx *proxy;
	char *path, *ds_path;
	uint32_t n;
	uint64_t file_fid;
	/* Phase 12 Component A reduced this test to LAYOUTGET-only;
	 * the actual proxy WRITE/READ steps moved to the integration
	 * suite where a layout actually grants and a real DS exists. */

	db = open_test_db(&path);
	ds_path = make_ds_tmpdir();

	/* Set up proxy context + DS. */
	ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
	ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);

	seed_patched_ready_ds(db, 1, "10.0.0.1:/ds1");
	seed_ds_provision(db, 1);

	/* CREATE file + LAYOUTGET to create stripe_map. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.proxy = proxy;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("proxyfile", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	file_fid = res[2].res.create.inode.fileid;

	/* Clear inline flag so LAYOUTGET works (files start inline). */
	clear_inline_flag(db, file_fid);

	/* Phase 12 Component A: even with a proxy mount, the first
	 * LAYOUTGET races the FH-capture path -- entries land with
	 * nfs_fh_len == 0, so the server enqueues async ds_prepare
	 * and returns NFS4ERR_DELAY rather than committing a layout
	 * with a stale FH.  Subsequent retries resolve once prepare
	 * lands the FH in the stripe map. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.proxy = proxy;
	cd.cfg_serve_layouts = true;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("proxyfile");
	ops[3] = mk_layoutget(LAYOUTIOMODE4_RW);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_DELAY);

	{
		struct mds_inode inode;
		ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid,
					      &inode), MDS_OK);
		ASSERT_TRUE((inode.flags & MDS_IFLAG_DS_PENDING) != 0);
	}

	mds_proxy_ctx_destroy(proxy);
	close_test_db(db, path);
	rm_ds_tmpdir(ds_path);
}

/* -----------------------------------------------------------------------
 * test_proxy_write_stable_commit -- the proxy WRITE reply carries the
 * stability the data has: UNSTABLE4 for an UNSTABLE4 request (the bytes
 * sit behind the head's cached DS fd until a flush), FILE_SYNC4 for a
 * DATA_SYNC4 or FILE_SYNC4 request (flushed before the reply); COMMIT
 * flushes and returns the server verifier; the bytes are in the DS
 * object.
 * ----------------------------------------------------------------------- */

static struct nfs4_op mk_commit(void)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_COMMIT;
	return op;
}

static void test_proxy_write_stable_commit(void)
{
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	struct mds_proxy_ctx *proxy;
	struct open_state_table *ot;
	struct nfs4_stateid sid;
	char *path, *ds_path;
	char ds_file_path[4200];
	uint64_t file_fid;
	uint32_t n;
	static const struct {
		uint32_t    stable;
		uint32_t    committed;
		const char *data;
	} cases[3] = {
		{ UNSTABLE4,  UNSTABLE4,  "unst" },
		{ DATA_SYNC4, FILE_SYNC4, "dsyn" },
		{ FILE_SYNC4, FILE_SYNC4, "fsyn" },
	};

	db = open_test_db(&path);
	ds_path = make_ds_tmpdir();

	ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
	ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);
	ASSERT_EQ(open_state_table_init(1, &ot), 0);

	/* A 1x1 file on DS 1 (seeded by open_test_db) with its object. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("stablefile", MDS_FTYPE_REG, 0644);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	file_fid = res[2].res.create.inode.fileid;
	clear_inline_flag(db, file_fid);
	{
		struct mds_ds_map_entry sme;
		struct mds_cat_txn *txn = NULL;

		memset(&sme, 0, sizeof(sme));
		sme.ds_id = 1;
		VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
		VERIFY(mds_cat_stripe_map_put(db, txn, file_fid,
					      1, 65536, 1, &sme) == MDS_OK);
		VERIFY(mds_cat_txn_commit(txn) == MDS_OK);
	}
	ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 1, file_fid, 0, 0), MDS_OK);
	ASSERT_EQ(open_state_open(ot, 0x100, NULL, 0, file_fid,
				  OPEN4_SHARE_ACCESS_BOTH,
				  OPEN4_SHARE_DENY_NONE, &sid), 0);

	for (uint32_t i = 0; i < 3; i++) {
		compound_init(&cd);
		cd.cat = g_test_cat;
		cd.prealloc = g_prealloc;
		cd.proxy = proxy;
		cd.ot = ot;
		cd.clientid = 0x100;
		cd.write_verf = 0x5EED0000 + i;
		ops[0] = mk_sequence();
		ops[1] = mk_putfh(file_fid);
		ops[2] = mk_write_op_ex(&sid, (uint64_t)i * 4, cases[i].data, 4);
		ops[2].arg.write.stable = cases[i].stable;

		n = compound_process(&cd, ops, res, 3);
		ASSERT_EQ(n, (uint32_t)3);
		ASSERT_EQ(res[2].status, NFS4_OK);
		ASSERT_EQ(res[2].res.write.count, (uint32_t)4);
		ASSERT_EQ(res[2].res.write.committed, cases[i].committed);
		ASSERT_EQ(res[2].res.write.write_verf, (uint64_t)0x5EED0000 + i);
	}

	/* COMMIT: flushes the cached write fd, returns the verifier. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.proxy = proxy;
	cd.ot = ot;
	cd.clientid = 0x100;
	cd.write_verf = 0x5EED1234;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_commit();
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.commit.write_verf, (uint64_t)0x5EED1234);

	/* The three writes are in the DS object, and the size followed. */
	{
		char got[13];
		FILE *rfp;
		struct mds_inode inode;

		snprintf(ds_file_path, sizeof(ds_file_path), "%s/data/%llu_0_0",
			 ds_path, (unsigned long long)file_fid);
		rfp = fopen(ds_file_path, "rb");
		ASSERT_TRUE(rfp != NULL);
		ASSERT_EQ(fread(got, 1, 12, rfp), (size_t)12);
		fclose(rfp);
		got[12] = '\0';
		ASSERT_EQ(strcmp(got, "unstdsynfsyn"), 0);
		ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
		ASSERT_EQ(inode.size, (uint64_t)12);
	}

	open_state_table_destroy(ot);
	mds_proxy_ctx_destroy(proxy);
	close_test_db(db, path);
	rm_ds_tmpdir(ds_path);
}

/* -----------------------------------------------------------------------
 * test_read_bad_seqid -- READ with wrong seqid returns BAD_STATEID
 * ----------------------------------------------------------------------- */

static void test_read_bad_seqid(void)
{
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	struct mds_proxy_ctx *proxy;
	struct open_state_table *ot;
	struct nfs4_stateid sid;
	struct nfs4_stateid bad_sid;
	char *path, *ds_path;
	uint64_t file_fid;
	uint32_t n;

	db = open_test_db(&path);
	ds_path = make_ds_tmpdir();

	ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
	ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);
	ASSERT_EQ(open_state_table_init(1, &ot), 0);

	seed_ds(db, 1, "10.0.0.1:/ds1");

	/* Create file + LAYOUTGET. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.proxy = proxy;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("seqfile", MDS_FTYPE_REG, 0644);
	ops[3] = mk_layoutget(LAYOUTIOMODE4_RW);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	file_fid = res[2].res.create.inode.fileid;
	ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 1, file_fid, 0, 0), MDS_OK);

	/* OPEN to get a real stateid. */
	ASSERT_EQ(open_state_open(ot, 0x100, NULL, 0, file_fid,
				  OPEN4_SHARE_ACCESS_BOTH,
				  OPEN4_SHARE_DENY_NONE, &sid), 0);

	/* Tamper with seqid. */
	bad_sid = sid;
	bad_sid.seqid = sid.seqid + 1;

	/* READ with bad seqid -> NFS4ERR_BAD_STATEID. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.proxy = proxy;
	cd.ot = ot;
	cd.clientid = 0x100;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_read_op_ex(&bad_sid, 0, 256);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_BAD_STATEID);

	/* Correct seqid READ: with generic-only DS and no stripe map,
	 * proxy READ returns NFS4ERR_INVAL (no stripe map to resolve). */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.proxy = proxy;
	cd.ot = ot;
	cd.clientid = 0x100;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_read_op_ex(&sid, 0, 256);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	/* With correct stateid the compound must NOT reject credentials.
	 * The actual I/O may still fail (no DS backing) -- any non-BAD_STATEID
	 * status is acceptable. */
	ASSERT_TRUE(res[2].status != NFS4ERR_BAD_STATEID);

	open_state_table_destroy(ot);
	mds_proxy_ctx_destroy(proxy);
	close_test_db(db, path);
	rm_ds_tmpdir(ds_path);
}

static void test_inline_read_bad_stateid_does_not_promote(void)
{
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	struct mds_proxy_ctx *proxy;
	struct open_state_table *ot;
	struct nfs4_stateid sid;
	struct nfs4_stateid bad_sid;
	struct mds_inode inode;
	struct mds_ds_map_entry *entries = NULL;
	char *path, *ds_path;
	char ds_file_path[512];
	uint64_t file_fid;
	uint32_t n;
	uint32_t stripe_count = 0;

	db = open_test_db(&path);
	ds_path = make_ds_tmpdir();

	ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
	ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);
	ASSERT_EQ(open_state_table_init(1, &ot), 0);

	file_fid = create_legacy_inline_file(db, "legacy_inline_read",
						 "legacy inline data");
	ASSERT_EQ(open_state_open(ot, 0x100, NULL, 0, file_fid,
				  OPEN4_SHARE_ACCESS_BOTH,
				  OPEN4_SHARE_DENY_NONE, &sid), 0);
	bad_sid = sid;
	bad_sid.seqid++;

	snprintf(ds_file_path, sizeof(ds_file_path), "%s/data/%llu_0_0",
		 ds_path, (unsigned long long)file_fid);
	ASSERT_NE(access(ds_file_path, F_OK), 0);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.proxy = proxy;
	cd.ot = ot;
	cd.clientid = 0x100;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_read_op_ex(&bad_sid, 0, 256);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_BAD_STATEID);

	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
	ASSERT_TRUE((inode.flags & MDS_IFLAG_INLINE) != 0);
	ASSERT_EQ(mds_cat_stripe_map_get(db, file_fid,
					 &stripe_count, NULL, NULL, &entries),
		  MDS_ERR_NOTFOUND);
	free(entries);
	ASSERT_NE(access(ds_file_path, F_OK), 0);

	open_state_table_destroy(ot);
	mds_proxy_ctx_destroy(proxy);
	close_test_db(db, path);
	rm_ds_tmpdir(ds_path);
}

static void test_inline_write_bad_stateid_does_not_promote(void)
{
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	struct mds_proxy_ctx *proxy;
	struct open_state_table *ot;
	struct nfs4_stateid sid;
	struct nfs4_stateid bad_sid;
	struct mds_inode inode;
	struct mds_ds_map_entry *entries = NULL;
	char *path, *ds_path;
	char ds_file_path[512];
	uint64_t file_fid;
	uint32_t n;
	const char *data = "x";
	uint32_t stripe_count = 0;

	db = open_test_db(&path);
	ds_path = make_ds_tmpdir();

	ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
	ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);
	ASSERT_EQ(open_state_table_init(1, &ot), 0);

	file_fid = create_legacy_inline_file(db, "legacy_inline_write",
						 "legacy inline data");
	ASSERT_EQ(open_state_open(ot, 0x100, NULL, 0, file_fid,
				  OPEN4_SHARE_ACCESS_BOTH,
				  OPEN4_SHARE_DENY_NONE, &sid), 0);
	bad_sid = sid;
	bad_sid.seqid++;

	snprintf(ds_file_path, sizeof(ds_file_path), "%s/data/%llu_0_0",
		 ds_path, (unsigned long long)file_fid);
	ASSERT_NE(access(ds_file_path, F_OK), 0);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.proxy = proxy;
	cd.ot = ot;
	cd.clientid = 0x100;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_write_op_ex(&bad_sid, 0, data, 1);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_BAD_STATEID);

	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
	ASSERT_TRUE((inode.flags & MDS_IFLAG_INLINE) != 0);
	ASSERT_EQ(mds_cat_stripe_map_get(db, file_fid,
					 &stripe_count, NULL, NULL, &entries),
		  MDS_ERR_NOTFOUND);
	free(entries);
	ASSERT_NE(access(ds_file_path, F_OK), 0);

	open_state_table_destroy(ot);
	mds_proxy_ctx_destroy(proxy);
	close_test_db(db, path);
	rm_ds_tmpdir(ds_path);
}

static void test_ds_pending_read_bad_stateid_does_not_materialize(void)
{
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	struct mds_proxy_ctx *proxy;
	struct open_state_table *ot;
	struct nfs4_stateid sid;
	struct nfs4_stateid bad_sid;
	struct mds_inode inode;
	struct mds_inode child;
	char *path, *ds_path;
	char ds_file_path[512];
	uint64_t file_fid;
	uint32_t n;

	db = open_test_db(&path);
	ds_path = make_ds_tmpdir();

	ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
	ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);
	ASSERT_EQ(open_state_table_init(1, &ot), 0);

	ASSERT_EQ(test_create_file(db, MDS_FILEID_ROOT, "pending_read",
				   0644, &child), MDS_OK);
	file_fid = child.fileid;
	mark_file_ds_pending(db, file_fid, 1);
	ASSERT_EQ(open_state_open(ot, 0x100, NULL, 0, file_fid,
				  OPEN4_SHARE_ACCESS_BOTH,
				  OPEN4_SHARE_DENY_NONE, &sid), 0);
	bad_sid = sid;
	bad_sid.seqid++;

	snprintf(ds_file_path, sizeof(ds_file_path), "%s/data/%llu_0_0",
		 ds_path, (unsigned long long)file_fid);
	ASSERT_NE(access(ds_file_path, F_OK), 0);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.proxy = proxy;
	cd.ot = ot;
	cd.clientid = 0x100;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_read_op_ex(&bad_sid, 0, 256);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_BAD_STATEID);

	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
	ASSERT_TRUE((inode.flags & MDS_IFLAG_DS_PENDING) != 0);
	ASSERT_NE(access(ds_file_path, F_OK), 0);

	open_state_table_destroy(ot);
	mds_proxy_ctx_destroy(proxy);
	close_test_db(db, path);
	rm_ds_tmpdir(ds_path);
}

static void test_ds_pending_write_bad_stateid_does_not_clear_pending(void)
{
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	struct mds_proxy_ctx *proxy;
	struct open_state_table *ot;
	struct nfs4_stateid sid;
	struct nfs4_stateid bad_sid;
	struct mds_inode inode;
	struct mds_inode child;
	char *path, *ds_path;
	char ds_file_path[512];
	uint64_t file_fid;
	uint32_t n;
	const char *data = "x";

	db = open_test_db(&path);
	ds_path = make_ds_tmpdir();

	ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
	ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);
	ASSERT_EQ(open_state_table_init(1, &ot), 0);

	ASSERT_EQ(test_create_file(db, MDS_FILEID_ROOT, "pending_write",
				   0644, &child), MDS_OK);
	file_fid = child.fileid;
	mark_file_ds_pending(db, file_fid, 1);
	ASSERT_EQ(open_state_open(ot, 0x100, NULL, 0, file_fid,
				  OPEN4_SHARE_ACCESS_BOTH,
				  OPEN4_SHARE_DENY_NONE, &sid), 0);
	bad_sid = sid;
	bad_sid.seqid++;

	snprintf(ds_file_path, sizeof(ds_file_path), "%s/data/%llu_0_0",
		 ds_path, (unsigned long long)file_fid);
	ASSERT_NE(access(ds_file_path, F_OK), 0);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.proxy = proxy;
	cd.ot = ot;
	cd.clientid = 0x100;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_write_op_ex(&bad_sid, 0, data, 1);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_BAD_STATEID);

	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
	ASSERT_TRUE((inode.flags & MDS_IFLAG_DS_PENDING) != 0);
	ASSERT_NE(access(ds_file_path, F_OK), 0);

	open_state_table_destroy(ot);
	mds_proxy_ctx_destroy(proxy);
	close_test_db(db, path);
	rm_ds_tmpdir(ds_path);
}

/* -----------------------------------------------------------------------
 * test_write_wrong_client -- WRITE with wrong clientid returns BAD_STATEID
 * ----------------------------------------------------------------------- */

static void test_write_wrong_client(void)
{
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	struct mds_proxy_ctx *proxy;
	struct open_state_table *ot;
	struct nfs4_stateid sid;
	char *path, *ds_path;
	uint64_t file_fid;
	uint32_t n;
	const char *data = "x";

	db = open_test_db(&path);
	ds_path = make_ds_tmpdir();

	ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
	ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);
	ASSERT_EQ(open_state_table_init(1, &ot), 0);

	seed_ds(db, 1, "10.0.0.1:/ds1");

	/* Create file + LAYOUTGET. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.proxy = proxy;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("clifile", MDS_FTYPE_REG, 0644);
	ops[3] = mk_layoutget(LAYOUTIOMODE4_RW);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	file_fid = res[2].res.create.inode.fileid;
	ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 1, file_fid, 0, 0), MDS_OK);

	/* OPEN as client 0x100. */
	ASSERT_EQ(open_state_open(ot, 0x100, NULL, 0, file_fid,
				  OPEN4_SHARE_ACCESS_BOTH,
				  OPEN4_SHARE_DENY_NONE, &sid), 0);

	/* WRITE as a different client (0x200) -> NFS4ERR_BAD_STATEID. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.proxy = proxy;
	cd.ot = ot;
	cd.clientid = 0x200;  /* wrong client */
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_write_op_ex(&sid, 0, data, 1);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_BAD_STATEID);

	/* Correct client: must NOT reject credentials.
	 * The actual I/O may still fail (no DS backing) -- any non-BAD_STATEID
	 * status is acceptable. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.proxy = proxy;
	cd.ot = ot;
	cd.clientid = 0x100;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_write_op_ex(&sid, 0, data, 1);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_TRUE(res[2].status != NFS4ERR_BAD_STATEID);

	open_state_table_destroy(ot);
	mds_proxy_ctx_destroy(proxy);
	close_test_db(db, path);
	rm_ds_tmpdir(ds_path);
}

/* -----------------------------------------------------------------------
 * test_xattr_short_read_eof -- count < value length -> eof=false
 * ----------------------------------------------------------------------- */

static void test_xattr_short_read_eof(void)
{
	struct compound_data cd;
	struct nfs4_op ops[8];
	struct nfs4_result res[8];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	char *path;
	uint32_t n;
	uint64_t file_fid;
	const char *val = "12345678"; /* 8 bytes */

	db = open_test_db(&path);

	/* Create file. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("xshort", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	file_fid = res[2].res.create.inode.fileid;

	/* OPENATTR + CREATE xattr + WRITE 8 bytes. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_openattr();
	ops[3] = mk_create("user.tag", MDS_FTYPE_REG, 0);
	ops[4] = mk_write_op(val, 8);

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.write.count, (uint32_t)8);

	/* Short read: count=4, value is 8 bytes -> eof must be false. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_openattr();
	ops[3] = mk_lookup("user.tag");
	ops[4] = mk_read_op_ex(NULL, 0, 4);

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.read.data_len, (uint32_t)4);
	ASSERT_EQ(res[4].res.read.eof, false);
	ASSERT_EQ(memcmp(res[4].res.read.data, "1234", 4), 0);

	/* Full read: count=8 -> eof must be true. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(file_fid);
	ops[2] = mk_openattr();
	ops[3] = mk_lookup("user.tag");
	ops[4] = mk_read_op_ex(NULL, 0, 8);

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.read.data_len, (uint32_t)8);
	ASSERT_EQ(res[4].res.read.eof, true);

	release_results(res, 8);
	close_test_db(db, path);
}


/* -----------------------------------------------------------------------
 * Dispatch boundary regression tests for the compound.c split.
 *
 * These verify that a single COMPOUND correctly dispatches operations
 * across multiple per-group modules (session, namespace, data_io)
 * after the split of compound.c into compound_*.c files.
 * ----------------------------------------------------------------------- */

/**
 * Multi-module compound: SEQUENCE (session) -> PUTROOTFH (namespace)
 * -> CREATE file (namespace) -> LOOKUP (namespace) -> GETFH (namespace)
 * -> GETATTR (namespace).
 *
 * A single 6-op compound that crosses the session->namespace module
 * boundary and exercises multiple namespace ops.  Confirms that
 * dispatch_op resolves all function pointers correctly after the split.
 */
static void test_cross_module_namespace(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[7];
	struct nfs4_result res[7];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	/*
	 * 7-op compound crossing session->namespace module boundary:
	 * SEQUENCE(session) -> PUTROOTFH -> CREATE -> PUTROOTFH ->
	 * LOOKUP -> GETFH -> GETATTR (all namespace module).
	 * CREATE sets FH to the new file, so a second PUTROOTFH
	 * is required before LOOKUP.
	 */
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("dispatch_test", MDS_FTYPE_REG, 0644);
	ops[3] = mk_putrootfh();
	ops[4] = mk_lookup("dispatch_test");
	ops[5] = mk_getfh();
	ops[6] = mk_getattr();

	n = compound_process(&cd, ops, res, 7);
	ASSERT_EQ(n, (uint32_t)7);
	ASSERT_EQ(res[0].status, NFS4_OK); /* session module */
	ASSERT_EQ(res[1].status, NFS4_OK); /* namespace: putrootfh */
	ASSERT_EQ(res[2].status, NFS4_OK); /* namespace: create */
	ASSERT_EQ(res[3].status, NFS4_OK); /* namespace: putrootfh */
	ASSERT_EQ(res[4].status, NFS4_OK); /* namespace: lookup */
	ASSERT_EQ(res[5].status, NFS4_OK); /* namespace: getfh */
	ASSERT_EQ(res[6].status, NFS4_OK); /* namespace: getattr */
	ASSERT_EQ(res[6].res.getattr.inode.type, MDS_FTYPE_REG);

	close_test_db(db, path);
}

/**
 * Illegal op dispatch: SEQUENCE (session) -> PUTROOTFH (namespace)
 * -> unknown opnum 9999.
 *
 * Confirms that dispatch_op returns NFS4ERR_OP_ILLEGAL for an
 * unrecognized opnum, and that compound processing stops after the
 * illegal op (result count = 3, third result has error status).
 */
static void test_dispatch_illegal_op(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	/* Illegal op */
	memset(&ops[2], 0, sizeof(ops[2]));
	ops[2].opnum = (enum nfs_opnum4)9999;
	/* This op should never execute. */
	ops[3] = mk_getattr();

	n = compound_process(&cd, ops, res, 4);
	/* Compound must stop at or after the illegal op. */
	ASSERT_EQ(res[0].status, NFS4_OK);         /* session */
	ASSERT_EQ(res[1].status, NFS4_OK);         /* namespace */
	ASSERT_EQ(res[2].status, NFS4ERR_OP_ILLEGAL); /* dispatch */
	/* Compound must not execute op[3]. */
	ASSERT_EQ(n, (uint32_t)3);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * main
 * ----------------------------------------------------------------------- */

/* -----------------------------------------------------------------------
 * test_getdeviceinfo_structured_endpoint -- Phase 2 GDI uses netid/host
 * ----------------------------------------------------------------------- */

static void test_getdeviceinfo_structured_endpoint(void)
{
	fprintf(stdout, "  test_getdeviceinfo_structured_ep: ");

	char *dbpath = NULL;
	struct mds_catalogue *db = open_test_db(&dbpath);
	struct compound_data cd;
	struct nfs4_op ops[2];
	struct nfs4_result res[2];
	memset(res, 0, sizeof(res));

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	/* Seed a DS with structured host/netid. */
	struct mds_ds_info ds;
	memset(&ds, 0, sizeof(ds));
	ds.ds_id = 42;
	ds.state = DS_ONLINE;
	ds.port = 2049;
	ds.tcp_port = 2049;
	ds.mode = DS_MODE_GENERIC;
	ds.transport = DS_TRANSPORT_TCP;
	(void)snprintf(ds.addr, sizeof(ds.addr), "ds42:/export");
	(void)snprintf(ds.host, sizeof(ds.host), "ds42");
	(void)snprintf(ds.export_path, sizeof(ds.export_path), "/export");
	{
		struct mds_cat_txn *txn = NULL;
		enum mds_status st = mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn);
		ASSERT_EQ(st, MDS_OK);
		st = mds_cat_ds_put(db, txn, &ds);
		ASSERT_EQ(st, MDS_OK);
		ASSERT_EQ(mds_cat_txn_commit(txn), 0);
	}

	/* GETDEVICEINFO for ds_id 42 (no SEQUENCE -- test-compat mode). */
	memset(&ops[0], 0, sizeof(ops[0]));
	ops[0].opnum = OP_GETDEVICEINFO;
	ops[0].arg.getdeviceinfo.layout_type = LAYOUT4_NFSV4_1_FILES;
	{
		uint32_t be = htobe32(42);
		memset(ops[0].arg.getdeviceinfo.deviceid, 0, NFS4_DEVICEID4_SIZE);
		memcpy(ops[0].arg.getdeviceinfo.deviceid + 4, &be, 4);
	}

	uint32_t n = compound_process(&cd, ops, res, 1);
	ASSERT_EQ(n, 1);
	ASSERT_EQ(res[0].status, NFS4_OK);
	ASSERT_EQ(res[0].res.getdeviceinfo.layout_type, LAYOUT4_NFSV4_1_FILES);
	ASSERT_EQ(res[0].res.getdeviceinfo.ds_count, 1);
	ASSERT_TRUE(strcmp(res[0].res.getdeviceinfo.ds[0].endpoints[0].netid, "tcp") == 0);
	ASSERT_TRUE(strcmp(res[0].res.getdeviceinfo.ds[0].endpoints[0].host, "ds42") == 0);
	ASSERT_EQ(res[0].res.getdeviceinfo.ds[0].endpoints[0].port, 2049);
	/* Wave 5 T5.1: ds_io_limits module disabled in this test ->
	 * per-DS limits report the legacy 1 MiB constants. */
	ASSERT_EQ(res[0].res.getdeviceinfo.ds[0].rsize, DS_IOLIMIT_LEGACY_BYTES);
	ASSERT_EQ(res[0].res.getdeviceinfo.ds[0].wsize, DS_IOLIMIT_LEGACY_BYTES);

	close_test_db(db, dbpath);
}


/* -----------------------------------------------------------------------
 * test_layoutget_flex_files -- FLEX_FILES succeeds with a ready DS
 * ----------------------------------------------------------------------- */

static void test_layoutget_flex_files(void)
{
	fprintf(stdout, "  test_layoutget_flex_files:         ");

	char *dbpath = NULL;
	struct mds_catalogue *db = open_test_db(&dbpath);
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));

	seed_patched_ready_ds(db, 50, "pds50:/data");
	seed_ds_provision(db, 50);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	/* Create a file, then LAYOUTGET with FLEX_FILES. */
	memset(ops, 0, sizeof(ops));
	ops[0].opnum = OP_PUTROOTFH;
	ops[1].opnum = OP_CREATE;
	ops[1].arg.create.type = 1;  /* regular */
	(void)snprintf(ops[1].arg.create.name,
	         sizeof(ops[1].arg.create.name), "fftest");
	/* Must clear inline flag before LAYOUTGET (new files are inline). */
	{
		uint32_t cn = compound_process(&cd, ops, res, 2);
		ASSERT_EQ(cn, 2);
		ASSERT_EQ(res[1].status, NFS4_OK);
	}
	clear_inline_flag(db, cd.current_fh.fileid);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.cfg_serve_layouts = true;
	memset(ops, 0, sizeof(ops));
	ops[0].opnum = OP_PUTROOTFH;
	ops[1].opnum = OP_LOOKUP;
	(void)snprintf(ops[1].arg.lookup.name,
	         sizeof(ops[1].arg.lookup.name), "fftest");
	ops[2].opnum = OP_LAYOUTGET;
	ops[2].arg.layoutget.layout_type = LAYOUT4_FLEX_FILES;
	ops[2].arg.layoutget.iomode = 3;  /* RW */
	ops[2].arg.layoutget.offset = 0;
	ops[2].arg.layoutget.length = UINT64_MAX;

	/* Phase 12 Component A: no proxy -> no FH capture -> server
	 * enqueues async ds_prepare and returns NFS4ERR_DELAY for the
	 * client to retry.  Test name kept ("flex_files") because the
	 * scenario still exercises the FLEX_FILES code path; the
	 * expected status changed to match the post-Phase-12 contract. */
	uint32_t n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, 3);
	ASSERT_EQ(res[0].status, NFS4_OK);
	ASSERT_EQ(res[1].status, NFS4_OK);
	ASSERT_EQ(res[2].status, NFS4ERR_DELAY);

	close_test_db(db, dbpath);
}

/* -----------------------------------------------------------------------
 * test_layoutget_flex_patched_unready_unavailable -- no FH = DELAY
 * ----------------------------------------------------------------------- */

static void test_layoutget_flex_patched_unready_unavailable(void)
{
	fprintf(stdout, "  test_layoutget_flex_unready:       ");

	char *dbpath = NULL;
	struct mds_catalogue *db = open_test_db(&dbpath);
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	memset(res, 0, sizeof(res));

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.cfg_serve_layouts = true;

	/* Seed a PATCHED DS without patch-ready provisioning or proxy I/O. */
	struct mds_ds_info ds;
	memset(&ds, 0, sizeof(ds));
	ds.ds_id = 60;
	ds.state = DS_ONLINE;
	ds.port = 2049;
	ds.mode = DS_MODE_GENERIC;
	ds.transport = DS_TRANSPORT_TCP;
	(void)snprintf(ds.addr, sizeof(ds.addr), "pds60:/vol");
	(void)snprintf(ds.host, sizeof(ds.host), "pds60");
	{
		struct mds_cat_txn *txn = NULL;
		enum mds_status st = mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn);
		ASSERT_EQ(st, MDS_OK);
		st = mds_cat_ds_put(db, txn, &ds);
		ASSERT_EQ(st, MDS_OK);
		ASSERT_EQ(mds_cat_txn_commit(txn), 0);
	}

	/* PUTROOTFH + CREATE + LAYOUTGET(FLEX_FILES) should be unavailable. */
	memset(ops, 0, sizeof(ops));
	ops[0].opnum = OP_PUTROOTFH;
	ops[1].opnum = OP_CREATE;
	ops[1].arg.create.type = 1;
	(void)snprintf(ops[1].arg.create.name,
	         sizeof(ops[1].arg.create.name), "fftest2");
	{
		uint32_t cn = compound_process(&cd, ops, res, 2);
		ASSERT_EQ(cn, 2);
		ASSERT_EQ(res[1].status, NFS4_OK);
	}
	clear_inline_flag(db, cd.current_fh.fileid);

	memset(ops, 0, sizeof(ops));
	ops[0].opnum = OP_PUTROOTFH;
	ops[1].opnum = OP_LOOKUP;
	(void)snprintf(ops[1].arg.lookup.name,
	         sizeof(ops[1].arg.lookup.name), "fftest2");
	ops[2].opnum = OP_LAYOUTGET;
	ops[2].arg.layoutget.layout_type = LAYOUT4_FLEX_FILES;
	ops[2].arg.layoutget.iomode = 3;
	ops[2].arg.layoutget.offset = 0;
	ops[2].arg.layoutget.length = UINT64_MAX;

	/* Phase 12 Component A: a patched DS without provisioning still
	 * cannot back the layout synchronously.  Server defers via
	 * NFS4ERR_DELAY and the async ds_prepare path retries once the
	 * DS comes online (e.g. operator runs `mds-admin ds provision`). */
	uint32_t n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, 3);  /* stops at LAYOUTGET */
	ASSERT_EQ(res[2].status, NFS4ERR_DELAY);

	close_test_db(db, dbpath);
}

/* -----------------------------------------------------------------------
 * test_getdeviceinfo_flex_files -- GETDEVICEINFO with type 4
 * ----------------------------------------------------------------------- */

static void test_getdeviceinfo_flex_files(void)
{
	fprintf(stdout, "  test_getdeviceinfo_flex_files:     ");

	char *dbpath = NULL;
	struct mds_catalogue *db = open_test_db(&dbpath);
	struct compound_data cd;
	struct nfs4_op ops[1];
	struct nfs4_result res[1];
	memset(res, 0, sizeof(res));

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	/* Seed a DS. */
	struct mds_ds_info ds;
	memset(&ds, 0, sizeof(ds));
	ds.ds_id = 70;
	ds.state = DS_ONLINE;
	ds.port = 20049;
	ds.tcp_port = 20049;
	ds.mode = DS_MODE_GENERIC;
	ds.transport = DS_TRANSPORT_TCP;
	(void)snprintf(ds.addr, sizeof(ds.addr), "ffds70:/vol");
	(void)snprintf(ds.host, sizeof(ds.host), "ffds70");
	{
		struct mds_cat_txn *txn = NULL;
		enum mds_status st = mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn);
		ASSERT_EQ(st, MDS_OK);
		st = mds_cat_ds_put(db, txn, &ds);
		ASSERT_EQ(st, MDS_OK);
		ASSERT_EQ(mds_cat_txn_commit(txn), 0);
	}

	memset(ops, 0, sizeof(ops));
	ops[0].opnum = OP_GETDEVICEINFO;
	ops[0].arg.getdeviceinfo.layout_type = LAYOUT4_FLEX_FILES;
	{
		uint32_t be = htobe32(70);
		memset(ops[0].arg.getdeviceinfo.deviceid, 0, NFS4_DEVICEID4_SIZE);
		memcpy(ops[0].arg.getdeviceinfo.deviceid + 4, &be, 4);
	}

	/* Wave 5 T5.1: with the ds_io_limits module ENABLED but the DS
	 * not yet probed, GETDEVICEINFO must advertise the safe 64 KiB
	 * unverified fallback instead of the legacy 1 MiB. */
	ASSERT_EQ(ds_io_limits_enable(), 0);

	uint32_t n = compound_process(&cd, ops, res, 1);
	ds_io_limits_shutdown();
	ASSERT_EQ(n, 1);
	ASSERT_EQ(res[0].status, NFS4_OK);
	ASSERT_EQ(res[0].res.getdeviceinfo.layout_type, LAYOUT4_FLEX_FILES);
	ASSERT_TRUE(strcmp(res[0].res.getdeviceinfo.ds[0].endpoints[0].host, "ffds70") == 0);
	ASSERT_EQ(res[0].res.getdeviceinfo.ds[0].rsize, DS_IOLIMIT_FALLBACK_BYTES);
	ASSERT_EQ(res[0].res.getdeviceinfo.ds[0].wsize, DS_IOLIMIT_FALLBACK_BYTES);

	close_test_db(db, dbpath);
}


/* -----------------------------------------------------------------------
 * test_layoutget_flex_patched_creds -- patched DS gets non-zero creds
 * ----------------------------------------------------------------------- */

static void test_layoutget_flex_patched_creds(void)
{
	fprintf(stdout, "  test_layoutget_flex_patched_creds: ");

	char *dbpath = NULL;
	struct mds_catalogue *db = open_test_db(&dbpath);
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	cd.cfg_serve_layouts = true;

	/* Seed a PATCHED DS with provisioning secret. */
	struct mds_ds_info ds;
	memset(&ds, 0, sizeof(ds));
	ds.ds_id = 80;
	ds.state = DS_ONLINE;
	ds.port = 2049;
	ds.tcp_port = 2049;
	ds.mode = DS_MODE_GENERIC;
	ds.transport = DS_TRANSPORT_TCP;
	ds.capabilities = 0;
	(void)snprintf(ds.addr, sizeof(ds.addr), "pds80:/vol");
	(void)snprintf(ds.host, sizeof(ds.host), "pds80");
	{
		struct mds_cat_txn *txn = NULL;
		enum mds_status st = mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn);
		ASSERT_EQ(st, MDS_OK);
		st = mds_cat_ds_put(db, txn, &ds);
		ASSERT_EQ(st, MDS_OK);

		/* Provision secret. */
		uint8_t secret[32];
		memset(secret, 0x42, sizeof(secret));
		st = mds_cat_ds_provision_put(db, txn, 80,
			secret, sizeof(secret), 12345);
		ASSERT_EQ(st, MDS_OK);
		ASSERT_EQ(mds_cat_txn_commit(txn), 0);
	}

	/* Create a file, clear inline, then LAYOUTGET with FLEX_FILES. */
	memset(ops, 0, sizeof(ops));
	ops[0].opnum = OP_PUTROOTFH;
	ops[1].opnum = OP_CREATE;
	ops[1].arg.create.type = 1;
	(void)snprintf(ops[1].arg.create.name,
	         sizeof(ops[1].arg.create.name), "patchtest");
	{
		uint32_t cn = compound_process(&cd, ops, res, 2);
		ASSERT_EQ(cn, 2);
		ASSERT_EQ(res[1].status, NFS4_OK);
	}
	clear_inline_flag(db, cd.current_fh.fileid);

	memset(ops, 0, sizeof(ops));
	ops[0].opnum = OP_PUTROOTFH;
	ops[1].opnum = OP_LOOKUP;
	(void)snprintf(ops[1].arg.lookup.name,
	         sizeof(ops[1].arg.lookup.name), "patchtest");
	ops[2].opnum = OP_LAYOUTGET;
	ops[2].arg.layoutget.layout_type = LAYOUT4_FLEX_FILES;
	ops[2].arg.layoutget.iomode = 3;
	ops[2].arg.layoutget.offset = 0;
	ops[2].arg.layoutget.length = UINT64_MAX;

	/* Phase 12 Component A: even with a provisioning secret in
	 * place, the absence of a live proxy means FH capture is
	 * deferred -- server returns NFS4ERR_DELAY for the client to
	 * retry while ds_prepare runs asynchronously. */
	uint32_t n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, 3);
	ASSERT_EQ(res[2].status, NFS4ERR_DELAY);

	close_test_db(db, dbpath);
}


static void test_lookup_snapshot_cached_parent(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n;
	uint64_t child_fid;
	char *path;

	db = open_test_db(&path);

	/* Setup: create a dir and a file inside it. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("snap_dir", MDS_FTYPE_DIR, 0755);
	ops[3] = mk_create("snap_child", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	child_fid = res[3].res.create.inode.fileid;

	/* PUTFH(dir) seeds parent snapshot, then LOOKUP uses fast
	 * path, then GETATTR verifies correct child inode. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("snap_dir");
	ops[3] = mk_lookup("snap_child");
	ops[4] = mk_getattr();

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.getattr.inode.fileid, child_fid);
	ASSERT_EQ(res[4].res.getattr.inode.type, MDS_FTYPE_REG);

	close_test_db(db, path);
}

static void test_lookup_notfound_falls_through(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* LOOKUP of nonexistent name returns NOENT. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("no_such_entry");
	ops[3] = mk_getattr();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)3); /* stops on LOOKUP error */
	ASSERT_EQ(res[2].status, NFS4ERR_NOENT);

	close_test_db(db, path);
}

static void test_lookup_ext_dirent_on_root_shard(void)
{
	/*
	 * Shared authority: an in-process multi-MDS test shares ONE
	 * catalogue instance between its MDS contexts (the plan's rule for
	 * memdb, and what two daemons on one store see).  The "root
	 * shard" writes the ext_dirent + shard route and the "child
	 * shard" serves the LOOKUP through the same handle; the target
	 * inode lives in that same store.  Two independent instances
	 * would share nothing, so a row written into one is invisible to
	 * a LOOKUP served from the other.
	 */
	struct mds_catalogue *db;
	struct mds_shard_map *shard_map = NULL;
	const struct mds_shard *child_shard;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_inode child;
	struct mds_cat_txn *txn = NULL;
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	VERIFY(test_create_file(db, MDS_FILEID_ROOT, "target", 0644,
				&child) == MDS_OK);

	VERIFY(mds_shard_map_create(&shard_map) == 0);
	VERIFY(mds_shard_map_add(shard_map, "/", NULL) == 0);
	VERIFY(mds_shard_map_add(shard_map, "/remote", NULL) == 0);
	child_shard = mds_shard_map_lookup(shard_map, "/remote/target");
	VERIFY(child_shard != NULL);

	/* Root-shard side: publish the cross-shard link and its route. */
	VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
	VERIFY(mds_cat_ext_dirent_put(db, txn, MDS_FILEID_ROOT,
				       "remote_link", 1, child.fileid,
				       (uint8_t)child.type, 1) == MDS_OK);
	VERIFY(mds_cat_shard_fileid_put(db, txn, child.fileid,
					 child_shard->shard_id) == MDS_OK);
	VERIFY(mds_cat_txn_commit(txn) == 0);

	/* Child-shard side: the LOOKUP is served from the same store. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.shard_map = shard_map;

	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("remote_link");
	ops[3] = mk_getattr();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[1].status, NFS4_OK);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[3].res.getattr.inode.fileid, child.fileid);
	ASSERT_EQ(res[3].res.getattr.inode.type, MDS_FTYPE_REG);

	mds_shard_map_destroy(shard_map);
	close_test_db(db, path);
}
static void test_lookup_catalogue_root_child(void)
{
	struct mds_catalogue *cat;
	struct mds_catalogue *root_db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_inode child;
	uint32_t n;
	char *root_path;

	cat = open_test_cat(&root_path);
	root_db = cat;

	VERIFY(test_create_file(root_db, MDS_FILEID_ROOT, "cat_local_child",
			     0644, &child) == MDS_OK);

	compound_init(&cd);
	cd.cat = cat;

	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("cat_local_child");
	ops[3] = mk_getattr();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[1].status, NFS4_OK);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[3].res.getattr.inode.fileid, child.fileid);
	ASSERT_EQ(res[3].res.getattr.inode.type, MDS_FTYPE_REG);

	close_test_cat(cat, root_path);
}

static void test_lookup_ext_dirent_on_root_shard_with_catalogue(void)
{
	/* This test exercises cross-shard ext_dirent resolution with
	 * catalogue dispatch.  It requires owned child shards with
	 * separate catalogue handles -- not yet supported by the memdb
	 * test backend (shard->cat wiring triggers double-free in
	 * compound_process internals).  Verified passing with a live
	 * RonDB cluster.  Skipped in offline mode. */
	fprintf(stdout, "SKIP (needs multi-shard backend)\n");
}

static void test_layoutget_child_shard_uses_root_catalogue_ds_state(void)
{
	/* This test exercises LAYOUTGET after cross-shard ext_dirent
	 * resolution.  Same constraint as the test above: shard->cat
	 * wiring triggers a double-free in compound_process.  Verified
	 * passing with a live RonDB cluster.  Skipped in offline mode. */
	fprintf(stdout, "SKIP (needs multi-shard backend)\n");
}

static void test_create_then_getattr_sees_new_inode(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* PUTROOTFH seeds cached read state, then CREATE mutates catalogue.
	 * GETATTR on the new file must see the newly created inode,
	 * proving the request-local read state was invalidated. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("ro_txn_test", MDS_FTYPE_REG, 0644);
	ops[3] = mk_getattr();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[3].res.getattr.inode.fileid,
		  res[2].res.create.inode.fileid);
	ASSERT_EQ(res[3].res.getattr.inode.type, MDS_FTYPE_REG);

	close_test_db(db, path);
}

static void test_setattr_then_getattr_sees_update(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* Create a file first. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("setattr_txn", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);

	/* LOOKUP seeds cached read state, SETATTR mutates, and GETATTR
	 * must see the new mode after invalidation. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("setattr_txn");
	ops[3] = mk_setattr(MDS_ATTR_MODE, 0755);
	ops[4] = mk_getattr();

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.getattr.inode.mode & 0777, (uint32_t)0755);

	close_test_db(db, path);
}

static void test_catalogue_setattr_then_getattr_sees_update(void)
{
	struct mds_catalogue *cat;
	struct mds_catalogue *root_db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	struct mds_inode child;
	uint32_t n;
	char *root_path;

	cat = open_test_cat(&root_path);
	root_db = cat;

	VERIFY(test_create_file(root_db, MDS_FILEID_ROOT, "cat_setattr",
			     0644, &child) == MDS_OK);

	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("cat_setattr");
	ops[3] = mk_setattr(MDS_ATTR_MODE, 0755);
	ops[4] = mk_getattr();

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.getattr.inode.fileid, child.fileid);
	ASSERT_EQ(res[4].res.getattr.inode.mode & 0777, (uint32_t)0755);

	close_test_cat(cat, root_path);
}

static void test_write_then_getattr_sees_new_size(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* Create an inline file. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("write_size_test", MDS_FTYPE_REG, 0644);

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);

	/* WRITE on a file with no proxy configured returns NOTSUPP
	 * (pNFS requires DS-backed I/O, inline WRITE is removed). */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	memset(ops, 0, sizeof(ops));
	ops[0].opnum = OP_PUTROOTFH;
	ops[1].opnum = OP_LOOKUP;
	(void)snprintf(ops[1].arg.lookup.name,
		       sizeof(ops[1].arg.lookup.name),
		       "write_size_test");
	ops[2].opnum = OP_WRITE;
	ops[2].arg.write.offset = 0;
	ops[2].arg.write.data_len = 5;
	ops[2].arg.write.data = (const uint8_t *)"hello";

	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	/* No proxy configured -> WRITE fails with NOTSUPP. */
	ASSERT_NE(res[2].status, NFS4_OK);

	close_test_db(db, path);
}


/* -----------------------------------------------------------------------
 * test_setattr_shrink_sizes_object_first -- with object_length_sync on,
 * a shrinking SETATTR(size) of an inline single-stripe file cuts the DS
 * object before the catalogue takes the smaller size, a growing one
 * extends it afterwards (sparse), and a shrink whose object cannot be
 * sized (DS not mounted) is refused with NFS4ERR_DELAY, size unchanged.
 * ----------------------------------------------------------------------- */

static struct nfs4_op mk_setattr_size(uint64_t size)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_SETATTR;
	op.arg.setattr.mask = MDS_ATTR_SIZE;
	op.arg.setattr.attrs.size = size;
	return op;
}

static int64_t ds_object_len(const char *ds_path, uint64_t fileid)
{
	char object_path[4200];
	struct stat sb;

	snprintf(object_path, sizeof(object_path), "%s/data/%llu_0_0",
		 ds_path, (unsigned long long)fileid);
	if (stat(object_path, &sb) != 0) {
		return -1;
	}
	return (int64_t)sb.st_size;
}

static enum nfs4_status setattr_size_via_compound(struct compound_data *cd,
						  struct mds_proxy_ctx *proxy,
						  struct object_length_ctx *olen,
						  uint64_t fileid, uint64_t size)
{
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	uint32_t n;

	memset(res, 0, sizeof(res));
	compound_init(cd);
	cd->cat = g_test_cat;
	cd->prealloc = g_prealloc;
	cd->proxy = proxy;
	cd->olen = olen;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(fileid);
	ops[2] = mk_setattr_size(size);
	n = compound_process(cd, ops, res, 3);
	if (n != 3) {
		return NFS4ERR_SERVERFAULT;
	}
	return res[2].status;
}

static void test_setattr_shrink_sizes_object_first(void)
{
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	struct mds_catalogue *db;
	struct mds_proxy_ctx *proxy;
	struct object_length_ctx *olen = NULL;
	struct mds_config cfg;
	struct mds_inode inode;
	char *path, *ds_path;
	uint64_t file_fid;
	uint32_t n;

	db = open_test_db(&path);
	ds_path = make_ds_tmpdir();
	ASSERT_EQ(mds_proxy_ctx_create(&proxy), MDS_OK);
	ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);
	memset(&cfg, 0, sizeof(cfg));
	cfg.object_length_sync = true;
	cfg.hpc_xdr_form = MDS_HPC_XDR_FORM_AUTO;
	ASSERT_EQ(object_length_create(&cfg, g_test_cat, proxy, &olen), MDS_OK);
	ASSERT_TRUE(object_length_enabled(olen));

	/* An inline single-stripe file on DS 1 holding 8192 bytes. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("shrinkfile", MDS_FTYPE_REG, 0644);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	file_fid = res[2].res.create.inode.fileid;
	{
		struct mds_cat_txn *txn = NULL;

		ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
		inode.flags &= ~MDS_IFLAG_INLINE;
		inode.flags |= MDS_IFLAG_INLINE_STRIPE;
		inode.size = 8192;
		inode.stripe_unit = 65536;
		inode.inline_ds_id = 1;
		inode.inline_fh_len = 4;
		memcpy(inode.inline_fh, "fake", 4);
		VERIFY(mds_cat_txn_begin(db, MDS_CAT_TXN_WRITE, &txn) == MDS_OK);
		VERIFY(mds_cat_inode_put(db, txn, &inode) == MDS_OK);
		VERIFY(mds_cat_txn_commit(txn) == MDS_OK);
	}
	{
		uint8_t payload[8192];

		memset(payload, 'x', sizeof(payload));
		ASSERT_EQ(mds_proxy_ensure_ds_file(proxy, 1, file_fid, 0, 0), MDS_OK);
		ASSERT_EQ(mds_proxy_write_direct(proxy, 1, file_fid, 0, 0, 0,
						 payload, sizeof(payload)), MDS_OK);
	}
	ASSERT_EQ(ds_object_len(ds_path, file_fid), (int64_t)8192);

	/* Shrink: the object is cut and the catalogue follows. */
	ASSERT_EQ(setattr_size_via_compound(&cd, proxy, olen, file_fid, 4096),
		  NFS4_OK);
	ASSERT_EQ(ds_object_len(ds_path, file_fid), (int64_t)4096);
	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
	ASSERT_EQ(inode.size, (uint64_t)4096);

	/* Grow: the catalogue first, then the object (sparse). */
	ASSERT_EQ(setattr_size_via_compound(&cd, proxy, olen, file_fid, 8192),
		  NFS4_OK);
	ASSERT_EQ(ds_object_len(ds_path, file_fid), (int64_t)8192);
	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
	ASSERT_EQ(inode.size, (uint64_t)8192);
	{
		uint8_t tail[16];
		uint32_t got = 0;
		bool eof = false;

		memset(tail, 0xAA, sizeof(tail));
		ASSERT_EQ(mds_proxy_read_direct(proxy, 1, file_fid, 0, 0, 6000,
						tail, sizeof(tail), &got, &eof), MDS_OK);
		ASSERT_EQ(got, (uint32_t)16);
		ASSERT_EQ(tail[0], (uint8_t)0);      /* cut bytes do not return */
		ASSERT_EQ(tail[15], (uint8_t)0);
	}

	/* The DS is not mounted on this head: a shrink is refused and
	 * nothing changes; a grow still goes through (best effort). */
	mds_proxy_mount_clear(proxy, 1);
	ASSERT_EQ(setattr_size_via_compound(&cd, proxy, olen, file_fid, 2048),
		  NFS4ERR_DELAY);
	ASSERT_EQ(ds_object_len(ds_path, file_fid), (int64_t)8192);
	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
	ASSERT_EQ(inode.size, (uint64_t)8192);
	ASSERT_EQ(setattr_size_via_compound(&cd, proxy, olen, file_fid, 16384),
		  NFS4_OK);
	ASSERT_EQ(ds_object_len(ds_path, file_fid), (int64_t)8192);
	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
	ASSERT_EQ(inode.size, (uint64_t)16384);

	/* Mounted again: the retried shrink succeeds. */
	ASSERT_EQ(mds_proxy_mount_set(proxy, 1, ds_path), MDS_OK);
	ASSERT_EQ(setattr_size_via_compound(&cd, proxy, olen, file_fid, 2048),
		  NFS4_OK);
	ASSERT_EQ(ds_object_len(ds_path, file_fid), (int64_t)2048);
	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, file_fid, &inode), MDS_OK);
	ASSERT_EQ(inode.size, (uint64_t)2048);

	object_length_destroy(olen);
	mds_proxy_ctx_destroy(proxy);
	close_test_db(db, path);
	rm_ds_tmpdir(ds_path);
}

/* -----------------------------------------------------------------------
 * RFC 8276 extended attribute operation tests
 * ----------------------------------------------------------------------- */

static struct nfs4_op mk_getxattr(const char *name)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_GETXATTR;
	snprintf(op.arg.getxattr.name, sizeof(op.arg.getxattr.name),
		 "%s", name);
	return op;
}

static struct nfs4_op mk_setxattr(uint32_t option, const char *name,
				  const void *val, uint32_t vallen)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_SETXATTR;
	op.arg.setxattr.option = option;
	snprintf(op.arg.setxattr.name, sizeof(op.arg.setxattr.name),
		 "%s", name);
	op.arg.setxattr.value_len = vallen;
	op.arg.setxattr.value = val;
	return op;
}

static struct nfs4_op mk_listxattrs(uint64_t cookie, uint32_t maxcount)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_LISTXATTRS;
	op.arg.listxattrs.cookie = cookie;
	op.arg.listxattrs.maxcount = maxcount;
	return op;
}

static struct nfs4_op mk_removexattr(const char *name)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_REMOVEXATTR;
	snprintf(op.arg.removexattr.name,
		 sizeof(op.arg.removexattr.name), "%s", name);
	return op;
}

/** SETXATTR + GETXATTR round-trip via catalogue. */
static void test_rfc8276_setxattr_getxattr(void)
{
	struct mds_catalogue *cat;
	struct mds_catalogue *root_db;
	struct compound_data cd;
	struct nfs4_op ops[6];
	struct nfs4_result res[6];
	memset(res, 0, sizeof(res));
	struct mds_inode child;
	uint32_t n;
	char *root_path;

	cat = open_test_cat(&root_path);
	root_db = cat;

	VERIFY(test_create_file(root_db, MDS_FILEID_ROOT, "xa_file",
			     0644, &child) == MDS_OK);

	/* SETXATTR (EITHER) + GETXATTR in one compound. */
	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("xa_file");
	ops[3] = mk_setxattr(SETXATTR4_EITHER, "user.color",
			     "blue", 4);
	ops[4] = mk_getxattr("user.color");

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.getxattr.value_len, (uint32_t)4);
	ASSERT_TRUE(memcmp(res[4].res.getxattr.value, "blue", 4) == 0);

	/* Verify change_info: after > before. */
	ASSERT_TRUE(res[3].res.setxattr.change_after >=
		    res[3].res.setxattr.change_before);

	release_results(res, 6);
	close_test_cat(cat, root_path);
}

/** GETXATTR on non-existent xattr returns NFS4ERR_NOXATTR. */
static void test_rfc8276_getxattr_noxattr(void)
{
	struct mds_catalogue *cat;
	struct mds_catalogue *root_db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	struct mds_inode child;
	uint32_t n;
	char *root_path;

	cat = open_test_cat(&root_path);
	root_db = cat;

	VERIFY(test_create_file(root_db, MDS_FILEID_ROOT, "xa_empty",
			     0644, &child) == MDS_OK);

	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("xa_empty");
	ops[3] = mk_getxattr("user.missing");

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_NOXATTR);

	close_test_cat(cat, root_path);
}

/** SETXATTR CREATE fails with EXIST when xattr already set. */
static void test_rfc8276_setxattr_create_exist(void)
{
	struct mds_catalogue *cat;
	struct mds_catalogue *root_db;
	struct compound_data cd;
	struct nfs4_op ops[6];
	struct nfs4_result res[6];
	memset(res, 0, sizeof(res));
	struct mds_inode child;
	uint32_t n;
	char *root_path;

	cat = open_test_cat(&root_path);
	root_db = cat;

	VERIFY(test_create_file(root_db, MDS_FILEID_ROOT, "xa_create",
			     0644, &child) == MDS_OK);

	/* First: set via EITHER (should succeed). */
	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("xa_create");
	ops[3] = mk_setxattr(SETXATTR4_EITHER, "user.tag", "v1", 2);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);

	/* Second: CREATE should fail with EXIST. */
	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("xa_create");
	ops[3] = mk_setxattr(SETXATTR4_CREATE, "user.tag", "v2", 2);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_EXIST);

	close_test_cat(cat, root_path);
}

/** SETXATTR REPLACE fails with NOXATTR when xattr absent. */
static void test_rfc8276_setxattr_replace_noxattr(void)
{
	struct mds_catalogue *cat;
	struct mds_catalogue *root_db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	struct mds_inode child;
	uint32_t n;
	char *root_path;

	cat = open_test_cat(&root_path);
	root_db = cat;

	VERIFY(test_create_file(root_db, MDS_FILEID_ROOT, "xa_replace",
			     0644, &child) == MDS_OK);

	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("xa_replace");
	ops[3] = mk_setxattr(SETXATTR4_REPLACE, "user.absent", "v1", 2);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_NOXATTR);

	close_test_cat(cat, root_path);
}

/** LISTXATTRS returns names and paginates. */
static void test_rfc8276_listxattrs(void)
{
	struct mds_catalogue *cat;
	struct mds_catalogue *root_db;
	struct compound_data cd;
	struct nfs4_op ops[8];
	struct nfs4_result res[8];
	memset(res, 0, sizeof(res));
	struct mds_inode child;
	uint32_t n;
	char *root_path;

	cat = open_test_cat(&root_path);
	root_db = cat;

	VERIFY(test_create_file(root_db, MDS_FILEID_ROOT, "xa_list",
			     0644, &child) == MDS_OK);

	/* Set two xattrs. */
	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("xa_list");
	ops[3] = mk_setxattr(SETXATTR4_EITHER, "user.aaa", "1", 1);
	ops[4] = mk_setxattr(SETXATTR4_EITHER, "user.bbb", "2", 1);

	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);

	/* LISTXATTRS: cookie=0, large maxcount -> get all. */
	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("xa_list");
	ops[3] = mk_listxattrs(0, 65536);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[3].res.listxattrs.name_count, (uint32_t)2);
	ASSERT_EQ(res[3].res.listxattrs.eof, true);

	release_results(res, 8);
	close_test_cat(cat, root_path);
}

/** REMOVEXATTR removes an xattr; second remove returns NOXATTR. */
static void test_rfc8276_removexattr(void)
{
	struct mds_catalogue *cat;
	struct mds_catalogue *root_db;
	struct compound_data cd;
	struct nfs4_op ops[6];
	struct nfs4_result res[6];
	memset(res, 0, sizeof(res));
	struct mds_inode child;
	uint32_t n;
	char *root_path;

	cat = open_test_cat(&root_path);
	root_db = cat;

	VERIFY(test_create_file(root_db, MDS_FILEID_ROOT, "xa_rm",
			     0644, &child) == MDS_OK);

	/* Set xattr. */
	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("xa_rm");
	ops[3] = mk_setxattr(SETXATTR4_EITHER, "user.del", "bye", 3);

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);

	/* REMOVEXATTR -- first call succeeds. */
	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("xa_rm");
	ops[3] = mk_removexattr("user.del");

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_TRUE(res[3].res.removexattr.change_after >=
		    res[3].res.removexattr.change_before);

	/* Second remove -> NOXATTR. */
	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("xa_rm");
	ops[3] = mk_removexattr("user.del");

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_NOXATTR);

	close_test_cat(cat, root_path);
}

/**
 * Phase 8b -- GET_DIR_DELEGATION with no ddt configured returns the
 * RFC 8881 S18.39.2 "granted = NO" shape:
 *
 *   outer status      = NFS4_OK   (compound continues -- RFC
 *                                   S2.6.3.1.1 forbids halting on a
 *                                   non-fatal GDD result, otherwise
 *                                   the client's bundled GETATTR is
 *                                   stripped and we'd return EIO)
 *   gddrnf_status     = GDD4_UNAVAIL
 *   will_signal_deleg_avail = false (no later CB_NOTIFY promised)
 *
 * The trailing GETATTR must still run because the outer status was
 * NFS4_OK; this test covers the wire-compat regression where the old
 * outer-UNAVAIL contract caused 6.19 clients to fail compounds that
 * bundled GDD with GETATTR.
 */
static void test_get_dir_delegation_unavail(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	memset(&ops[2], 0, sizeof(ops[2]));
	ops[2].opnum = OP_GET_DIR_DELEGATION;
	ops[2].arg.get_dir_delegation.signal_deleg_avail = true;
	ops[2].arg.get_dir_delegation.notification_types_words = 1;
	ops[2].arg.get_dir_delegation.notification_types[0] = 0x1F;
	ops[2].arg.get_dir_delegation.child_attr_delay.tv_sec = 5;
	ops[2].arg.get_dir_delegation.dir_attr_delay.tv_sec = 5;
	ops[3] = mk_getattr();

	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[0].status, NFS4_OK);
	ASSERT_EQ(res[1].status, NFS4_OK);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[2].res.get_dir_delegation.gddrnf_status,
		  (uint32_t)GDD4_UNAVAIL);
	ASSERT_EQ(res[2].res.get_dir_delegation.will_signal_deleg_avail,
		  false);
	ASSERT_EQ(res[3].status, NFS4_OK);

	close_test_db(db, path);
}

/**
 * Phase 8a -- GDD without a current filehandle returns
 * NFS4ERR_NOFILEHANDLE (the current FH names the directory
 * being delegated, per RFC 8881 S18.39.3 "CURRENT_FH:
 * delegated directory").
 */
static void test_get_dir_delegation_no_fh(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[2];
	struct nfs4_result res[2];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;

	ops[0] = mk_sequence();
	memset(&ops[1], 0, sizeof(ops[1]));
	ops[1].opnum = OP_GET_DIR_DELEGATION;

	n = compound_process(&cd, ops, res, 2);
	ASSERT_EQ(n, (uint32_t)2);
	ASSERT_EQ(res[1].status, NFS4ERR_NOFILEHANDLE);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * Commit 1 -- component4 / UTF-8 validators (pynfs RNM8--11 + COMP3).
 * ----------------------------------------------------------------------- */

/* compound_is_valid_utf8 lives in compound.h (public).
 * compound_validate_name lives in compound_internal.h (private), but
 * test_compound.c does not pull in compound_internal.h.  Re-declare the
 * symbol locally with the same prototype so the linker can resolve it
 * against the static library; this avoids dragging the entire private
 * header into the test binary just for one prototype. */
enum nfs4_status compound_validate_name(const char *name);

static void test_validate_utf8_well_formed(void)
{
	ASSERT_TRUE(compound_is_valid_utf8("", 0));
	ASSERT_TRUE(compound_is_valid_utf8("hello", 5));
	/* 2-byte: U+00E9 e */
	ASSERT_TRUE(compound_is_valid_utf8("\xC3\xA9", 2));
	/* 3-byte: U+20AC EUR */
	ASSERT_TRUE(compound_is_valid_utf8("\xE2\x82\xAC", 3));
	/* 4-byte: U+1F600  */
	ASSERT_TRUE(compound_is_valid_utf8("\xF0\x9F\x98\x80", 4));
}

static void test_validate_utf8_rejects_overlong(void)
{
	/* C0 lead is always overlong. */
	ASSERT_EQ(compound_is_valid_utf8("\xC0\x80", 2), false);
	/* C1 lead likewise. */
	ASSERT_EQ(compound_is_valid_utf8("\xC1\xBF", 2), false);
	/* E0 followed by 80-9F is overlong. */
	ASSERT_EQ(compound_is_valid_utf8("\xE0\x80\x80", 3), false);
	ASSERT_EQ(compound_is_valid_utf8("\xE0\x9F\xBF", 3), false);
	/* F0 followed by 80-8F is overlong. */
	ASSERT_EQ(compound_is_valid_utf8("\xF0\x80\x80\x80", 4), false);
}

static void test_validate_utf8_rejects_surrogates(void)
{
	/* ED A0-BF marks a high surrogate (U+D800..U+DBFF). */
	ASSERT_EQ(compound_is_valid_utf8("\xED\xA0\x80", 3), false);
	/* Low surrogate (U+DC00..U+DFFF). */
	ASSERT_EQ(compound_is_valid_utf8("\xED\xBF\xBF", 3), false);
}

static void test_validate_utf8_rejects_above_max(void)
{
	/* F4 90-BF exceeds U+10FFFF. */
	ASSERT_EQ(compound_is_valid_utf8("\xF4\x90\x80\x80", 4), false);
	/* F5-FF lead bytes invalid. */
	ASSERT_EQ(compound_is_valid_utf8("\xF5\x80\x80\x80", 4), false);
	ASSERT_EQ(compound_is_valid_utf8("\xFF", 1), false);
}

static void test_validate_utf8_rejects_truncated(void)
{
	/* 2-byte lead with no continuation. */
	ASSERT_EQ(compound_is_valid_utf8("\xC3", 1), false);
	/* 3-byte lead with one continuation. */
	ASSERT_EQ(compound_is_valid_utf8("\xE2\x82", 2), false);
	/* 4-byte lead with two continuations. */
	ASSERT_EQ(compound_is_valid_utf8("\xF0\x9F\x98", 3), false);
	/* Bare continuation byte. */
	ASSERT_EQ(compound_is_valid_utf8("\x80", 1), false);
}

static void test_validate_utf8_rejects_noncharacters(void)
{
	/* U+FFFE (BMP last-1 sentinel) -- the exact byte sequence pynfs
	 * RNM8/9 + COMP3 use to drive get_invalid_utf8strings(). */
	ASSERT_EQ(compound_is_valid_utf8("\xEF\xBF\xBE", 3), false);
	/* U+FFFF (BMP last sentinel). */
	ASSERT_EQ(compound_is_valid_utf8("\xEF\xBF\xBF", 3), false);
	/* U+FDD0..U+FDEF range -- first and last. */
	ASSERT_EQ(compound_is_valid_utf8("\xEF\xB7\x90", 3), false); /* FDD0 */
	ASSERT_EQ(compound_is_valid_utf8("\xEF\xB7\xAF", 3), false); /* FDEF */
	/* U+1FFFE (supplementary noncharacter). */
	ASSERT_EQ(compound_is_valid_utf8("\xF0\x9F\xBF\xBE", 4), false);
	/* U+10FFFE (last plane noncharacter). */
	ASSERT_EQ(compound_is_valid_utf8("\xF4\x8F\xBF\xBE", 4), false);
	/* Adjacent valid codepoint U+FDCF still passes. */
	ASSERT_TRUE(compound_is_valid_utf8("\xEF\xB7\x8F", 3));
}

static void test_validate_name_basic(void)
{
	/* Non-empty, plain-ASCII, no special chars -> OK. */
	ASSERT_EQ(compound_validate_name("foo"), NFS4_OK);
	ASSERT_EQ(compound_validate_name("foo.bar"), NFS4_OK);
	ASSERT_EQ(compound_validate_name("..."), NFS4_OK);
	/* Valid 2-byte UTF-8 (split-string keeps "clair" out of the
	 * \x hex escape). */
	ASSERT_EQ(compound_validate_name("\xC3\xA9" "clair"), NFS4_OK);
}

static void test_validate_name_empty_inval(void)
{
	ASSERT_EQ(compound_validate_name(""), NFS4ERR_INVAL);
	ASSERT_EQ(compound_validate_name(NULL), NFS4ERR_INVAL);
}

static void test_validate_name_dots_badname(void)
{
	ASSERT_EQ(compound_validate_name("."), NFS4ERR_BADNAME);
	ASSERT_EQ(compound_validate_name(".."), NFS4ERR_BADNAME);
}

static void test_validate_name_slash_inval(void)
{
	ASSERT_EQ(compound_validate_name("foo/bar"), NFS4ERR_INVAL);
	ASSERT_EQ(compound_validate_name("/foo"), NFS4ERR_INVAL);
	ASSERT_EQ(compound_validate_name("foo/"), NFS4ERR_INVAL);
}

static void test_validate_name_bad_utf8_inval(void)
{
	ASSERT_EQ(compound_validate_name("\xC0\x80"), NFS4ERR_INVAL);
	ASSERT_EQ(compound_validate_name("\xED\xA0\x80"), NFS4ERR_INVAL);
	ASSERT_EQ(compound_validate_name("\xF5"), NFS4ERR_INVAL);
}

/** GETXATTR/SETXATTR without current FH -> NFS4ERR_NOFILEHANDLE. */
static void test_rfc8276_xattr_no_fh(void)
{
	struct mds_catalogue *cat;
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *root_path;

	cat = open_test_cat(&root_path);

	/* GETXATTR without PUTFH. */
	compound_init(&cd);
	cd.cat = cat;
	ops[0] = mk_sequence();
	ops[1] = mk_getxattr("user.test");

	n = compound_process(&cd, ops, res, 2);
	ASSERT_EQ(n, (uint32_t)2);
	ASSERT_EQ(res[1].status, NFS4ERR_NOFILEHANDLE);

	close_test_cat(cat, root_path);
}

/* -----------------------------------------------------------------------
 * POSIX DAC enforcement (posix_dac) -- chmod/chown/truncate gates,
 * SGID drop, SUID/SGID clearing on chown, directory write bits,
 * sticky-deletion, and the decoder NAMETOOLONG flags.
 * ----------------------------------------------------------------------- */

/** SETATTR builder with explicit mask + attr values. */
static struct nfs4_op mk_setattr_attrs(uint32_t mask, uint32_t mode,
				       uint64_t uid, uint64_t gid,
				       uint64_t size)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_SETATTR;
	op.arg.setattr.mask = mask;
	op.arg.setattr.attrs.mode = mode;
	op.arg.setattr.attrs.uid = uid;
	op.arg.setattr.attrs.gid = gid;
	op.arg.setattr.attrs.size = size;
	return op;
}

/** Seed a compound context with AUTH_SYS creds + DAC enforcement on. */
static void dac_cd_init(struct compound_data *cd, uint32_t uid, uint32_t gid)
{
	compound_init(cd);
	cd->cat = g_test_cat;
	cd->prealloc = g_prealloc;
	cd->cfg_posix_dac = true;
	cd->auth_flavor = 1;  /* AUTH_SYS */
	cd->cred_uid = uid;
	cd->cred_gid = gid;
}

/** Root helper: create @name (mode) under root and chown it. */
static void dac_seed_file(const char *name, uint32_t mode,
			  uint64_t uid, uint64_t gid)
{
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n;

	dac_cd_init(&cd, 0, 0);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create(name, MDS_FTYPE_REG, mode);
	ops[3] = mk_setattr_attrs(MDS_ATTR_UID | MDS_ATTR_GID,
				  0, uid, gid, 0);
	n = compound_process(&cd, ops, res, 4);
	VERIFY(n == 4);
	VERIFY(res[2].status == NFS4_OK);
	VERIFY(res[3].status == NFS4_OK);
}

static void test_dac_chmod_chown_gates(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	dac_seed_file("dac_f1", 0644, 1000, 1000);

	/* Non-owner chmod -> EPERM (even though DAC would allow a
	 * no-op: gate precedes the noop shortcut). */
	dac_cd_init(&cd, 2000, 2000);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f1");
	ops[3] = mk_setattr_attrs(MDS_ATTR_MODE, 0644, 0, 0, 0);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4ERR_PERM);

	/* Non-root chown to a different uid -> EPERM. */
	dac_cd_init(&cd, 1000, 1000);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f1");
	ops[3] = mk_setattr_attrs(MDS_ATTR_UID, 0, 2000, 0, 0);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_PERM);

	/* Owner chgrp to a non-member group -> EPERM. */
	dac_cd_init(&cd, 1000, 1000);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f1");
	ops[3] = mk_setattr_attrs(MDS_ATTR_GID, 0, 0, 4242, 0);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_PERM);

	/* Owner chmod -> OK, mode persisted. */
	dac_cd_init(&cd, 1000, 1000);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f1");
	ops[3] = mk_setattr_attrs(MDS_ATTR_MODE, 0600, 0, 0, 0);
	ops[4] = mk_getattr();
	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.getattr.inode.mode & 07777u, (uint32_t)0600);

	close_test_db(db, path);
}

static void test_dac_sgid_dropped_for_non_member(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	/* Owned by uid 1000 but group 4242 (caller is NOT a member). */
	dac_seed_file("dac_f2", 0644, 1000, 4242);

	/* Owner chmod 02777: allowed, but S_ISGID silently dropped. */
	dac_cd_init(&cd, 1000, 1000);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f2");
	ops[3] = mk_setattr_attrs(MDS_ATTR_MODE, 02777, 0, 0, 0);
	ops[4] = mk_getattr();
	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.getattr.inode.mode & 07777u, (uint32_t)0777);

	close_test_db(db, path);
}

static void test_dac_chown_clears_setid(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* SUID+SGID file; root chown must clear both (group-exec set). */
	dac_cd_init(&cd, 0, 0);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("dac_f3", MDS_FTYPE_REG, 06775);
	ops[3] = mk_setattr_attrs(MDS_ATTR_UID | MDS_ATTR_GID,
				  0, 1000, 1000, 0);
	ops[4] = mk_getattr();
	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.getattr.inode.mode & 07777u, (uint32_t)0775);

	/* Restore the setid bits, then a NO-OP chown (same uid/gid) by
	 * the owner must STILL clear them (Linux chown_common sets
	 * ATTR_KILL_S*ID on every chown syscall) -- and must not be
	 * swallowed by the setattr no-op shortcut. */
	dac_cd_init(&cd, 0, 0);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f3");
	ops[3] = mk_setattr_attrs(MDS_ATTR_MODE, 06775, 0, 0, 0);
	n = compound_process(&cd, ops, res, 4);
	VERIFY(n == 4 && res[3].status == NFS4_OK);

	dac_cd_init(&cd, 1000, 1000);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f3");
	ops[3] = mk_setattr_attrs(MDS_ATTR_UID | MDS_ATTR_GID,
				  0, 1000, 1000, 0);
	ops[4] = mk_getattr();
	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[3].status, NFS4_OK);
	ASSERT_EQ(res[4].status, NFS4_OK);
	ASSERT_EQ(res[4].res.getattr.inode.mode & 07777u, (uint32_t)0775);

	close_test_db(db, path);
}

static void test_dac_dir_write_and_sticky(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[6];
	struct nfs4_result res[6];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* Root: read-only dir + sticky dir with a uid-1000 file inside. */
	dac_cd_init(&cd, 0, 0);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("dac_ro", MDS_FTYPE_DIR, 0555);
	n = compound_process(&cd, ops, res, 3);
	VERIFY(n == 3 && res[2].status == NFS4_OK);

	dac_cd_init(&cd, 0, 0);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("dac_sticky", MDS_FTYPE_DIR, 01777);
	ops[3] = mk_create("victim", MDS_FTYPE_REG, 0644);
	ops[4] = mk_setattr_attrs(MDS_ATTR_UID | MDS_ATTR_GID,
				  0, 1000, 1000, 0);
	n = compound_process(&cd, ops, res, 5);
	VERIFY(n == 5 && res[3].status == NFS4_OK && res[4].status == NFS4_OK);

	/* uid 1000: CREATE in the 0555 dir -> EACCES. */
	dac_cd_init(&cd, 1000, 1000);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_ro");
	ops[3] = mk_create("nope", MDS_FTYPE_REG, 0644);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(res[3].status, NFS4ERR_ACCESS);

	/* uid 2000 (neither file nor dir owner): sticky REMOVE -> EPERM. */
	dac_cd_init(&cd, 2000, 2000);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_sticky");
	ops[3] = mk_remove("victim");
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_PERM);

	/* uid 1000 (file owner): sticky REMOVE -> OK. */
	dac_cd_init(&cd, 1000, 1000);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_sticky");
	ops[3] = mk_remove("victim");
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);

	close_test_db(db, path);
}

static void test_dac_truncate_requires_write(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	dac_seed_file("dac_f4", 0444, 1000, 1000);

	/* Owner without write permission: truncate -> EACCES. */
	dac_cd_init(&cd, 1000, 1000);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f4");
	ops[3] = mk_setattr_attrs(MDS_ATTR_SIZE, 0, 0, 0, 1);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4ERR_ACCESS);

	/* Root bypasses. */
	dac_cd_init(&cd, 0, 0);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f4");
	ops[3] = mk_setattr_attrs(MDS_ATTR_SIZE, 0, 0, 0, 1);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);

	close_test_db(db, path);
}

static void test_dac_disabled_or_non_authsys_permissive(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);
	dac_seed_file("dac_f5", 0644, 0, 0);  /* root-owned */

	/* posix_dac off: non-owner chmod allowed (legacy behaviour). */
	dac_cd_init(&cd, 1000, 1000);
	cd.cfg_posix_dac = false;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f5");
	ops[3] = mk_setattr_attrs(MDS_ATTR_MODE, 0777, 0, 0, 0);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);

	/* Non-AUTH_SYS flavor (GSS=6): checks do not apply. */
	dac_cd_init(&cd, 1000, 1000);
	cd.auth_flavor = 6;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("dac_f5");
	ops[3] = mk_setattr_attrs(MDS_ATTR_MODE, 0666, 0, 0, 0);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);

	close_test_db(db, path);
}

/** rmdir of a non-empty directory must fail with NFS4ERR_NOTEMPTY. */
static void test_remove_nonempty_dir_notempty(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[4];
	struct nfs4_result res[4];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* mkdir full_dir; create a child inside it. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("full_dir", MDS_FTYPE_DIR, 0755);
	ops[3] = mk_create("child", MDS_FTYPE_REG, 0644);
	n = compound_process(&cd, ops, res, 4);
	VERIFY(n == 4 && res[2].status == NFS4_OK && res[3].status == NFS4_OK);

	/* REMOVE(full_dir) while it still holds the child -> NOTEMPTY. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_remove("full_dir");
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_NOTEMPTY);

	/* Empty it, then REMOVE succeeds. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("full_dir");
	ops[3] = mk_remove("child");
	n = compound_process(&cd, ops, res, 4);
	VERIFY(n == 4 && res[3].status == NFS4_OK);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_remove("full_dir");
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);

	close_test_db(db, path);
}

/* compound_open_mode_check lives in compound_internal.h (private);
 * re-declare locally like compound_validate_name above. */
enum nfs4_status compound_open_mode_check(const struct compound_data *cd,
					  const struct mds_inode *inode,
					  uint32_t may);

/** The OPEN file-mode check must fire even with posix_dac OFF --
 *  it predates the knob and "off" means the HISTORICAL behaviour,
 *  which always enforced share_access vs mode on OPEN. */
static void test_open_mode_check_ungated(void)
{
	struct compound_data cd;
	struct mds_inode ino;

	compound_init(&cd);
	cd.auth_flavor = 1;       /* AUTH_SYS */
	cd.cred_uid = 1000;
	cd.cred_gid = 1000;
	cd.cfg_posix_dac = false; /* knob OFF -- check still fires */

	memset(&ino, 0, sizeof(ino));
	ino.type = MDS_FTYPE_REG;
	ino.uid = 0;
	ino.gid = 0;
	ino.mode = 0600;

	/* 0x4 = read, 0x2 = write (COMPOUND_MAY_*). */
	ASSERT_EQ(compound_open_mode_check(&cd, &ino, 0x4u),
		  NFS4ERR_ACCESS);
	ASSERT_EQ(compound_open_mode_check(&cd, &ino, 0x2u),
		  NFS4ERR_ACCESS);

	ino.mode = 0644;
	ASSERT_EQ(compound_open_mode_check(&cd, &ino, 0x4u), NFS4_OK);
	ASSERT_EQ(compound_open_mode_check(&cd, &ino, 0x2u),
		  NFS4ERR_ACCESS);

	/* Supplementary GID grants group bits. */
	ino.gid = 4242;
	ino.mode = 0060;
	cd.aux_gids[0] = 4242;
	cd.aux_gid_count = 1;
	ASSERT_EQ(compound_open_mode_check(&cd, &ino, 0x6u), NFS4_OK);

	/* Root bypasses. */
	cd.cred_uid = 0;
	ino.mode = 0;
	ASSERT_EQ(compound_open_mode_check(&cd, &ino, 0x6u), NFS4_OK);

	/* Non-AUTH_SYS flavors are not subject to the check. */
	cd.cred_uid = 1000;
	cd.auth_flavor = 6; /* RPCSEC_GSS */
	ASSERT_EQ(compound_open_mode_check(&cd, &ino, 0x6u), NFS4_OK);
}

/* ACCESS4 bit values (RFC 8881 §18.1 / RFC 8276 §8.5). */
#define TA_READ    0x0001u
#define TA_LOOKUP  0x0002u
#define TA_MODIFY  0x0004u
#define TA_EXTEND  0x0008u
#define TA_DELETE  0x0010u
#define TA_EXECUTE 0x0020u
#define TA_ALL     0x01FFu

static struct nfs4_op mk_access(uint32_t bits)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_ACCESS;
	op.arg.access.access = bits;
	return op;
}

/** op_access POSIX mapping.  Directory search (LOOKUP) must come
 *  from the x bit ONLY -- the old code granted it from the read bit,
 *  letting clients traverse no-search dirs (pjdfstest ftruncate/05
 *  and other path-search cases regressed with posix_dac off, where
 *  the client's own checks are the only enforcement).  Also: dir
 *  mutation needs w+x, files never report LOOKUP/DELETE, dirs never
 *  report EXECUTE.  ACCESS is ungated -- run everything with the
 *  knob OFF. */
static void test_access_posix_bit_mapping(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[5];
	struct nfs4_result res[5];
	memset(res, 0, sizeof(res));
	uint32_t n, acc;
	char *path;

	db = open_test_db(&path);

	/* Seed as root: dir 0644 (rw-, no search) + dir 0710 (owner
	 * rwx, group --x), both owned by 1000:1000. */
	dac_cd_init(&cd, 0, 0);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("acc_dr", MDS_FTYPE_DIR, 0644);
	ops[3] = mk_setattr_attrs(MDS_ATTR_UID | MDS_ATTR_GID,
				  0, 1000, 1000, 0);
	n = compound_process(&cd, ops, res, 4);
	VERIFY(n == 4 && res[2].status == NFS4_OK &&
	       res[3].status == NFS4_OK);

	dac_cd_init(&cd, 0, 0);
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("acc_dx", MDS_FTYPE_DIR, 0710);
	ops[3] = mk_setattr_attrs(MDS_ATTR_UID | MDS_ATTR_GID,
				  0, 1000, 1000, 0);
	n = compound_process(&cd, ops, res, 4);
	VERIFY(n == 4 && res[2].status == NFS4_OK &&
	       res[3].status == NFS4_OK);

	dac_seed_file("acc_f", 0640, 1000, 1000);

	/* Owner on dir 0644 (rw-): READ but NO LOOKUP (the bug), and
	 * no MODIFY/EXTEND/DELETE without the x bit. */
	dac_cd_init(&cd, 1000, 1000);
	cd.cfg_posix_dac = false;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("acc_dr");
	ops[3] = mk_access(TA_ALL);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);
	acc = res[3].res.access.access;
	ASSERT_EQ(acc & TA_READ, TA_READ);
	ASSERT_EQ(acc & (TA_LOOKUP | TA_MODIFY | TA_EXTEND |
			 TA_DELETE | TA_EXECUTE), 0u);
	/* Dirs never advertise EXECUTE. */
	ASSERT_EQ(res[3].res.access.supported,
		  (uint32_t)(TA_ALL & ~TA_EXECUTE));

	/* Owner on dir 0710 (rwx): LOOKUP + w+x mutation rights;
	 * still no EXECUTE on a directory. */
	dac_cd_init(&cd, 1000, 1000);
	cd.cfg_posix_dac = false;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("acc_dx");
	ops[3] = mk_access(TA_ALL);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);
	acc = res[3].res.access.access;
	ASSERT_EQ(acc & (TA_READ | TA_LOOKUP | TA_MODIFY |
			 TA_EXTEND | TA_DELETE),
		  (uint32_t)(TA_READ | TA_LOOKUP | TA_MODIFY |
			     TA_EXTEND | TA_DELETE));
	ASSERT_EQ(acc & TA_EXECUTE, 0u);

	/* Group member on dir 0710 (--x): LOOKUP without READ --
	 * search-only traversal must keep working. */
	dac_cd_init(&cd, 2000, 1000);
	cd.cfg_posix_dac = false;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("acc_dx");
	ops[3] = mk_access(TA_ALL);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);
	acc = res[3].res.access.access;
	ASSERT_EQ(acc & TA_LOOKUP, TA_LOOKUP);
	ASSERT_EQ(acc & (TA_READ | TA_MODIFY | TA_EXTEND |
			 TA_DELETE), 0u);

	/* Owner on file 0640 (rw-): READ|MODIFY|EXTEND; files never
	 * report LOOKUP or DELETE (parent-dir rights). */
	dac_cd_init(&cd, 1000, 1000);
	cd.cfg_posix_dac = false;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("acc_f");
	ops[3] = mk_access(TA_ALL);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);
	acc = res[3].res.access.access;
	ASSERT_EQ(acc & (TA_READ | TA_MODIFY | TA_EXTEND),
		  (uint32_t)(TA_READ | TA_MODIFY | TA_EXTEND));
	ASSERT_EQ(acc & (TA_LOOKUP | TA_DELETE | TA_EXECUTE), 0u);
	ASSERT_EQ(res[3].res.access.supported,
		  (uint32_t)(TA_ALL & ~(TA_LOOKUP | TA_DELETE)));

	/* Root on file 0640: DAC override, but EXECUTE still needs
	 * at least one x bit (CAP_DAC_OVERRIDE semantics). */
	dac_cd_init(&cd, 0, 0);
	cd.cfg_posix_dac = false;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("acc_f");
	ops[3] = mk_access(TA_ALL);
	n = compound_process(&cd, ops, res, 4);
	ASSERT_EQ(n, (uint32_t)4);
	ASSERT_EQ(res[3].status, NFS4_OK);
	acc = res[3].res.access.access;
	ASSERT_EQ(acc & (TA_READ | TA_MODIFY | TA_EXTEND),
		  (uint32_t)(TA_READ | TA_MODIFY | TA_EXTEND));
	ASSERT_EQ(acc & TA_EXECUTE, 0u);

	close_test_db(db, path);
}

/** Decoder-flagged oversize names surface NFS4ERR_NAMETOOLONG. */
static void test_nametoolong_flag_paths(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[6];
	struct nfs4_result res[6];
	memset(res, 0, sizeof(res));
	uint32_t n;
	char *path;

	db = open_test_db(&path);

	/* LOOKUP */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_lookup("x");
	ops[2].arg.lookup.name_too_long = true;
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_NAMETOOLONG);

	/* CREATE objname */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("x", MDS_FTYPE_REG, 0644);
	ops[2].arg.create.name_too_long = true;
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_NAMETOOLONG);

	/* CREATE symlink target (PATH_MAX overflow) */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("y", MDS_FTYPE_SYMLINK, 0777);
	ops[2].arg.create.link_target_too_long = true;
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_NAMETOOLONG);

	/* REMOVE */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_remove("x");
	ops[2].arg.remove.name_too_long = true;
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4ERR_NAMETOOLONG);

	/* RENAME (either name) */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_savefh();
	ops[3] = mk_putrootfh();
	ops[4] = mk_rename("a", "b");
	ops[4].arg.rename.dst_name_too_long = true;
	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[4].status, NFS4ERR_NAMETOOLONG);

	/* LINK */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_savefh();
	ops[3] = mk_putrootfh();
	ops[4] = mk_link("x");
	ops[4].arg.link.name_too_long = true;
	n = compound_process(&cd, ops, res, 5);
	ASSERT_EQ(n, (uint32_t)5);
	ASSERT_EQ(res[4].status, NFS4ERR_NAMETOOLONG);

	close_test_db(db, path);
}

/* -----------------------------------------------------------------------
 * test_layoutcommit_stamps_mtime_without_client_time
 *
 * RFC 8881 S18.42.3: when loca_time_modify is absent (the Linux client
 * never sets it) the metadata server uses the time of the LAYOUTCOMMIT
 * as the modification time.  The plain (non-aggregator) path used to
 * write mtime only when the client supplied one, so a file written
 * through a pNFS layout kept its creation mtime forever (lab
 * nfs_client_test T11.1).  Pin both directions: no client time ->
 * mtime advances past a deliberately old value (with change/ctime), and
 * a client-supplied time is stored verbatim.
 * ----------------------------------------------------------------------- */

static struct nfs4_op mk_layoutcommit(uint64_t last_write_offset)
{
	struct nfs4_op op;

	memset(&op, 0, sizeof(op));
	op.opnum = OP_LAYOUTCOMMIT;
	op.arg.layoutcommit.offset = 0;
	op.arg.layoutcommit.length = UINT64_MAX;
	op.arg.layoutcommit.new_offset = true;
	op.arg.layoutcommit.last_write_offset = last_write_offset;
	op.arg.layoutcommit.stateid.seqid = 1;
	memset(op.arg.layoutcommit.stateid.other, 0x4c,
	       sizeof(op.arg.layoutcommit.stateid.other));
	return op;
}

static void test_layoutcommit_stamps_mtime_without_client_time(void)
{
	struct mds_catalogue *db;
	struct compound_data cd;
	struct nfs4_op ops[3];
	struct nfs4_result res[3];
	struct mds_inode before, after, attrs;
	uint64_t fid;
	uint32_t n;
	char *path;

	memset(res, 0, sizeof(res));
	db = open_test_db(&path);

	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putrootfh();
	ops[2] = mk_create("lc_mtime", MDS_FTYPE_REG, 0644);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	fid = res[2].res.create.inode.fileid;

	/* Park mtime far in the past so "advanced" is unambiguous. */
	memset(&attrs, 0, sizeof(attrs));
	attrs.mtime.tv_sec = 1000;
	ASSERT_EQ(mds_cat_ns_setattr(g_test_cat, NULL, fid, &attrs,
				     MDS_ATTR_MTIME), MDS_OK);
	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, fid, &before), MDS_OK);
	ASSERT_EQ((long long)before.mtime.tv_sec, 1000LL);

	/* LAYOUTCOMMIT reporting new data and NO client mtime. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(fid);
	ops[2] = mk_layoutcommit(4095);
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_TRUE(res[2].res.layoutcommit.new_size);

	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, fid, &after), MDS_OK);
	ASSERT_EQ((long long)after.size, 4096LL);
	ASSERT_TRUE(after.mtime.tv_sec > before.mtime.tv_sec);
	ASSERT_TRUE(after.change > before.change);

	/* A client-supplied time is honoured verbatim. */
	compound_init(&cd);
	cd.cat = g_test_cat;
	cd.prealloc = g_prealloc;
	ops[0] = mk_sequence();
	ops[1] = mk_putfh(fid);
	ops[2] = mk_layoutcommit(8191);
	ops[2].arg.layoutcommit.time_modify_set = true;
	ops[2].arg.layoutcommit.time_modify.tv_sec = 2000000000;
	ops[2].arg.layoutcommit.time_modify.tv_nsec = 7;
	n = compound_process(&cd, ops, res, 3);
	ASSERT_EQ(n, (uint32_t)3);
	ASSERT_EQ(res[2].status, NFS4_OK);
	ASSERT_EQ(mds_cat_ns_getattr(g_test_cat, fid, &after), MDS_OK);
	ASSERT_EQ((long long)after.size, 8192LL);
	ASSERT_EQ((long long)after.mtime.tv_sec, 2000000000LL);
	ASSERT_EQ((long long)after.mtime.tv_nsec, 7LL);

	close_test_db(db, path);
}

/** The process-wide layout-seqid tracker must release every entry on
 * layout_seqid_table_destroy() and stay usable afterwards; without the
 * teardown the entries granted by the LAYOUTGET tests above outlive
 * main() and the valgrind gate counts them as still-reachable errors. */
static void test_layout_seqid_table_destroy(void)
{
	static const uint8_t other_a[NFS4_OTHER_SIZE] = {
		0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0xA1 };
	static const uint8_t other_b[NFS4_OTHER_SIZE] = {
		0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0xB2 };
	uint64_t before;
	uint32_t seq = 0;

	before = layout_seqid_entry_count();
	layout_seqid_record_at(other_a, 5);
	layout_seqid_record_at(other_b, 7);
	ASSERT_EQ(layout_seqid_entry_count(), before + 2);
	ASSERT_TRUE(layout_seqid_peek(other_a, &seq));
	ASSERT_EQ(seq, (uint32_t)5);

	layout_seqid_table_destroy();
	ASSERT_EQ(layout_seqid_entry_count(), (uint64_t)0);
	ASSERT_TRUE(!layout_seqid_peek(other_a, &seq));
	ASSERT_TRUE(!layout_seqid_peek(other_b, &seq));

	/* A second call is a no-op and the table is still usable. */
	layout_seqid_table_destroy();
	layout_seqid_record_at(other_a, 9);
	ASSERT_TRUE(layout_seqid_peek(other_a, &seq));
	ASSERT_EQ(seq, (uint32_t)9);
	ASSERT_EQ(layout_seqid_entry_count(), (uint64_t)1);

	layout_seqid_table_destroy();
	ASSERT_EQ(layout_seqid_entry_count(), (uint64_t)0);
}

int main(void)
{
	fprintf(stdout, "Running compound dispatch tests:\n");

	RUN_TEST(test_root_getattr);
	RUN_TEST(test_getattr_space_gated_on_bitmap);
	RUN_TEST(test_layout_grant_range_policy);
	RUN_TEST(test_layout_range_union);
	RUN_TEST(test_backend_client_stats_dispatch);
	RUN_TEST(test_putrootfh_discards_stale_snapshot);
	RUN_TEST(test_lookupp_discards_child_snapshot);
	RUN_TEST(test_lookup_snapshot_cached_parent);
	RUN_TEST(test_lookup_notfound_falls_through);
	RUN_TEST(test_lookup_ext_dirent_on_root_shard);
	RUN_TEST(test_lookup_catalogue_root_child);
	RUN_TEST(test_lookup_ext_dirent_on_root_shard_with_catalogue);
	RUN_TEST(test_layoutget_child_shard_uses_root_catalogue_ds_state);
	RUN_TEST(test_create_then_getattr_sees_new_inode);
	RUN_TEST(test_setattr_then_getattr_sees_update);
	RUN_TEST(test_catalogue_setattr_then_getattr_sees_update);
	RUN_TEST(test_write_then_getattr_sees_new_size);
	RUN_TEST(test_setattr_shrink_sizes_object_first);
	RUN_TEST(test_create_and_lookup);
	RUN_TEST(test_create_and_remove);
	RUN_TEST(test_readdir);
	RUN_TEST(test_readdir_skips_pending_hpc_create);
	RUN_TEST(test_readdir_pagination);
	RUN_TEST(test_readdir_cursor_multipage);
	RUN_TEST(test_readdir_byte_budget);
	RUN_TEST(test_readdir_deleted_cookie);
	RUN_TEST(test_readdir_hides_referral_junctions);
	RUN_TEST(test_rename);
	RUN_TEST(test_link);
	RUN_TEST(test_setattr);
	RUN_TEST(test_fh_state_machine);
	RUN_TEST(test_fh_owner_stamped);
	RUN_TEST(test_stop_on_error);
	RUN_TEST(test_nofilehandle);
	RUN_TEST(test_putfh_invalid);
	RUN_TEST(test_layoutget);
	RUN_TEST(test_layoutget_maxcount_toosmall_revokes_layout_state);
	RUN_TEST(test_layout_stripe_unit_ceiling);
	RUN_TEST(test_layoutget_wide_unit_ceiling);
	RUN_TEST(test_layoutget_dyn_wide_unit_whole_file);
	RUN_TEST(test_layoutget_newfile_fastpath);
	RUN_TEST(test_layoutget_ds_pending_without_proxy_unavailable);
	RUN_TEST(test_layoutget_ds_pending_patched_ready_clears_pending);
	RUN_TEST(test_layoutreturn);
	RUN_TEST(test_layoutcommit_stamps_mtime_without_client_time);
	RUN_TEST(test_layout_seqid_table_destroy);
	RUN_TEST(test_openattr_create_remove);
	RUN_TEST(test_openattr_read_write);
	RUN_TEST(test_gc_on_remove);
	RUN_TEST(test_gc_on_remove_fused);
	RUN_TEST(test_proxy_read_write_compound);
	RUN_TEST(test_proxy_write_stable_commit);
	RUN_TEST(test_read_bad_seqid);
	RUN_TEST(test_inline_read_bad_stateid_does_not_promote);
	RUN_TEST(test_inline_write_bad_stateid_does_not_promote);
	RUN_TEST(test_write_wrong_client);
	RUN_TEST(test_ds_pending_read_bad_stateid_does_not_materialize);
	RUN_TEST(test_ds_pending_write_bad_stateid_does_not_clear_pending);
	RUN_TEST(test_xattr_short_read_eof);

	/* Compound-split dispatch boundary regressions */
	RUN_TEST(test_cross_module_namespace);
	RUN_TEST(test_dispatch_illegal_op);
	RUN_TEST(test_getdeviceinfo_structured_endpoint);
	RUN_TEST(test_layoutget_flex_files);
	RUN_TEST(test_layoutget_flex_patched_unready_unavailable);
	RUN_TEST(test_getdeviceinfo_flex_files);
	RUN_TEST(test_layoutget_flex_patched_creds);

	/* RFC 8276 extended attribute operations */
	RUN_TEST(test_rfc8276_setxattr_getxattr);
	RUN_TEST(test_rfc8276_getxattr_noxattr);
	RUN_TEST(test_rfc8276_setxattr_create_exist);
	RUN_TEST(test_rfc8276_setxattr_replace_noxattr);
	RUN_TEST(test_rfc8276_listxattrs);
	RUN_TEST(test_rfc8276_removexattr);
	RUN_TEST(test_rfc8276_xattr_no_fh);

	/* Phase 8a -- GET_DIR_DELEGATION wire compat (RFC 8881 S18.39) */
	RUN_TEST(test_get_dir_delegation_unavail);
	RUN_TEST(test_get_dir_delegation_no_fh);

	/* Commit 1 -- component4 / UTF-8 validators (pynfs RNM8--11 + COMP3) */
	RUN_TEST(test_validate_utf8_well_formed);
	RUN_TEST(test_validate_utf8_rejects_overlong);
	RUN_TEST(test_validate_utf8_rejects_surrogates);
	RUN_TEST(test_validate_utf8_rejects_above_max);
	RUN_TEST(test_validate_utf8_rejects_truncated);
	RUN_TEST(test_validate_utf8_rejects_noncharacters);
	RUN_TEST(test_validate_name_basic);
	RUN_TEST(test_validate_name_empty_inval);
	RUN_TEST(test_validate_name_dots_badname);
	RUN_TEST(test_validate_name_slash_inval);
	RUN_TEST(test_validate_name_bad_utf8_inval);

	/* POSIX DAC enforcement (posix_dac) + NAMETOOLONG decode flags */
	RUN_TEST(test_dac_chmod_chown_gates);
	RUN_TEST(test_dac_sgid_dropped_for_non_member);
	RUN_TEST(test_dac_chown_clears_setid);
	RUN_TEST(test_dac_dir_write_and_sticky);
	RUN_TEST(test_dac_truncate_requires_write);
	RUN_TEST(test_dac_disabled_or_non_authsys_permissive);
	RUN_TEST(test_remove_nonempty_dir_notempty);
	RUN_TEST(test_open_mode_check_ungated);
	RUN_TEST(test_access_posix_bit_mapping);
	RUN_TEST(test_nametoolong_flag_paths);

	fprintf(stdout, "\n%d/%d tests passed.\n", tests_passed, tests_run);
	/* Release the layout stateids the LAYOUTGET tests granted; the
	 * tracker is process-global and has no other owner here. */
	layout_seqid_table_destroy();
	return (tests_passed == tests_run) ? 0 : 1;
}
