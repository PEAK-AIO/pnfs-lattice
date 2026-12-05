/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * test_config.c -- Unit tests for MDS configuration parsing.
 *
 * RonDB-native: default backend is MDS_BACKEND_RONDB.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "pnfs_mds.h"

/* ------------------------------------------------------------------- */

static int tests_run;
static int tests_passed;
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
        fprintf(stderr, "  FAIL %s:%d: !(%s)\n", \
                __FILE__, __LINE__, #cond); \
        test_failed = 1; \
        return; \
    } \
} while (0)

/* A failed assertion must fail the suite: RUN_TEST previously
 * counted every test as passed because the ASSERT_* macros only
 * printed and returned, which let stale assertions rot silently. */
#define RUN_TEST(fn) do { \
    tests_run++; \
    test_failed = 0; \
    fprintf(stdout, "  %-50s", #fn); \
    fflush(stdout); \
    fn(); \
    if (test_failed == 0) { \
        tests_passed++; \
        fprintf(stdout, "PASS\n"); \
    } else { \
        fprintf(stdout, "FAILED\n"); \
    } \
} while (0)

/* ------------------------------------------------------------------- */

static void test_defaults(void)
{
    struct mds_config cfg;
    memset(&cfg, 0, sizeof(cfg));

    /* Default backend is RonDB. */
    ASSERT_EQ(cfg.catalogue_backend, MDS_BACKEND_RONDB);

    /* Default workload profile is DEFAULT. */
    ASSERT_EQ(cfg.workload_profile, MDS_PROFILE_DEFAULT);

    /* Default image/replay modes are OFF. */
    ASSERT_EQ(cfg.catalog_image_mode, MDS_IMAGE_OFF);
    ASSERT_EQ(cfg.catalog_replay_mode, MDS_REPLAY_OFF);
}

static void test_null_args(void)
{
    /* NULL path should fail gracefully. */
    struct mds_config cfg;
    enum mds_status st = mds_config_load(NULL, &cfg);
    ASSERT_EQ(st, MDS_ERR_INVAL);

    /* NULL cfg should fail gracefully. */
    st = mds_config_load("/nonexistent", NULL);
    ASSERT_EQ(st, MDS_ERR_INVAL);
}

static void test_missing_file(void)
{
    struct mds_config cfg;
    enum mds_status st = mds_config_load("/tmp/no_such_config_file.conf", &cfg);
    ASSERT_EQ(st, MDS_ERR_IO);
}

static void test_backend_default_is_rondb(void)
{
    struct mds_config cfg;
    memset(&cfg, 0, sizeof(cfg));
    /* Zero-init backend should be MDS_BACKEND_RONDB (value 0). */
    ASSERT_EQ(cfg.catalogue_backend, MDS_BACKEND_RONDB);
}

static void test_version_constants(void)
{
    ASSERT_TRUE(PNFS_MDS_VERSION_MAJOR >= 0);
    ASSERT_TRUE(PNFS_MDS_WIRE_COMPAT_VERSION >= 1);
}

static void test_workload_profiles_distinct(void)
{
    ASSERT_TRUE(MDS_PROFILE_DEFAULT != MDS_PROFILE_HPC);
    ASSERT_TRUE(MDS_PROFILE_HPC != MDS_PROFILE_AI_TRAINING);
    ASSERT_TRUE(MDS_PROFILE_AI_TRAINING != MDS_PROFILE_GENOMICS);
    ASSERT_TRUE(MDS_PROFILE_GENOMICS != MDS_PROFILE_MEDIA);
}

static void test_image_replay_defaults(void)
{
    ASSERT_EQ(MDS_IMAGE_OFF, 0);
    ASSERT_EQ(MDS_REPLAY_OFF, 0);
    ASSERT_TRUE(MDS_IMAGE_SHADOW != MDS_IMAGE_OFF);
    ASSERT_TRUE(MDS_REPLAY_JOURNAL != MDS_REPLAY_OFF);
}

/*
 * Helper: write an INI fragment to a temp file, parse, check.
 * Every test here goes through mds_config_load() so the parser
 * is exercised end-to-end rather than asserting static defaults.
 */
static int write_tmp_ini(const char *content, char path_out[128])
{
    (void)snprintf(path_out, 128, "/tmp/pnfs-cfg-%d.conf",
                   (int)getpid());
    FILE *f = fopen(path_out, "w");
    if (f == NULL) {
        return -1;
    }
    fputs(content, f);
    fclose(f);
    return 0;
}

static void test_parse_new_cache_keys(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini(
        "inline_max_size = 4096\n"
        "dirent_cache_size = 4242\n"
        "negative_cache_ttl_ms = 7777\n",
        path), 0);
    enum mds_status st = mds_config_load(path, &cfg);
    ASSERT_EQ(st, MDS_OK);
    ASSERT_EQ((int)cfg.inline_max_size, 4096);
    ASSERT_EQ((int)cfg.dirent_cache_size, 4242);
    ASSERT_EQ((int)cfg.negative_cache_ttl_ms, 7777);
    unlink(path);
}

static void test_parse_promoted_knobs(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini(
        "ds_health_fail_threshold = 12\n"
        "cb_recall_timeout_ms = 2500\n"
        "dir_deleg_recall_timeout_ms = 3500\n"
        "metrics_http_port = 9191\n",
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.ds_health_fail_threshold, 12);
    ASSERT_EQ((int)cfg.cb_recall_timeout_ms, 2500);
    ASSERT_EQ((int)cfg.dir_deleg_recall_timeout_ms, 3500);
    ASSERT_EQ((int)cfg.metrics_http_port, 9191);
    unlink(path);
}

static void test_promoted_knob_defaults(void)
{
    char path[128];
    struct mds_config cfg;
    /* Empty INI -- every promoted knob must land at its
     * documented default. */
    ASSERT_EQ(write_tmp_ini("", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.ds_health_fail_threshold, 6);
    ASSERT_EQ((int)cfg.cb_recall_timeout_ms, 5000);
    ASSERT_EQ((int)cfg.dir_deleg_recall_timeout_ms, 5000);
    ASSERT_EQ((int)cfg.metrics_http_port, 9090);
    ASSERT_EQ((int)cfg.inline_max_size, 65536);
    ASSERT_EQ((int)cfg.inode_cache_size, 0);
    /* Both namespace caches ship disabled: per-MDS caches cannot
     * stay coherent across the referral cluster (config.c). */
    ASSERT_EQ((int)cfg.dirent_cache_size, 0);
    ASSERT_EQ((int)cfg.negative_cache_ttl_ms, 5000);
    ASSERT_EQ(cfg.transient_state_cache, false);
    unlink(path);
}

static void test_out_of_range_rejected(void)
{
    char path[128];
    struct mds_config cfg;
    /* Values outside the documented ranges should NOT be applied
     * (defaults retained).  Keeps operators from foot-gunning the
     * daemon with 50000000 ms timeouts. */
    ASSERT_EQ(write_tmp_ini(
        "ds_health_fail_threshold = 999999\n"
        "cb_recall_timeout_ms = 999999999\n"
        "dir_deleg_recall_timeout_ms = 10\n"
        "metrics_http_port = 200000\n",
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.ds_health_fail_threshold, 6);
    ASSERT_EQ((int)cfg.cb_recall_timeout_ms, 5000);
    ASSERT_EQ((int)cfg.dir_deleg_recall_timeout_ms, 5000);
    ASSERT_EQ((int)cfg.metrics_http_port, 9090);
    unlink(path);
}

static void test_rpc_listener_threads_key(void)
{
    char path[128];
    struct mds_config cfg;
    /* Default: 0 = auto (min(worker_threads, 4) at startup). */
    ASSERT_EQ(write_tmp_ini("", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.rpc_listener_threads, 0);
    /* Explicit in-range value applies verbatim. */
    ASSERT_EQ(write_tmp_ini("rpc_listener_threads = 8\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.rpc_listener_threads, 8);
    /* Out of range (> 32) is rejected: auto default retained. */
    ASSERT_EQ(write_tmp_ini("rpc_listener_threads = 99\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.rpc_listener_threads, 0);
    unlink(path);
}

static void test_hpc_pending_recovery_scan_key(void)
{
    char path[128];
    struct mds_config cfg;
    /* Opt-in start-up scan: off unless the key says otherwise.  The
     * daemon reads cfg.hpc_pending_recovery_scan, so the key must
     * actually reach the struct (it was advertised but not parsed). */
    ASSERT_EQ(write_tmp_ini("", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.hpc_pending_recovery_scan, 0);
    ASSERT_EQ(write_tmp_ini("hpc_pending_recovery_scan = true\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.hpc_pending_recovery_scan, 1);
    ASSERT_EQ(write_tmp_ini("hpc_pending_recovery_scan = 1\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.hpc_pending_recovery_scan, 1);
    ASSERT_EQ(write_tmp_ini("hpc_pending_recovery_scan = no\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.hpc_pending_recovery_scan, 0);
    unlink(path);
}

static void test_object_length_sync_key(void)
{
    char path[128];
    struct mds_config cfg;
    /* Off by default; true / 1 turn it on; refused together with the
     * legacy wire form, accepted with auto and striped. */
    ASSERT_EQ(write_tmp_ini("", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.object_length_sync, 0);
    ASSERT_EQ(write_tmp_ini("object_length_sync = true\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.object_length_sync, 1);
    ASSERT_EQ(write_tmp_ini("object_length_sync = 1\n"
                            "hpc_xdr_form = striped\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.object_length_sync, 1);
    ASSERT_EQ(write_tmp_ini("object_length_sync = true\n"
                            "hpc_xdr_form = legacy\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_ERR_INVAL);
    ASSERT_EQ(write_tmp_ini("object_length_sync = false\n"
                            "hpc_xdr_form = legacy\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.object_length_sync, 0);
    unlink(path);
}

static void test_mountd_compat_defaults(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini("", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    /* Enabled by default -- a fresh install gets `showmount -e`
     * working out-of-the-box.  Operators who want it off set
     * mountd_compat_enabled = false in mds.conf. */
    ASSERT_EQ((int)cfg.mountd_compat_enabled, 1);
    ASSERT_EQ((int)cfg.mountd_compat_port, 20048);
    ASSERT_EQ((int)cfg.mountd_compat_register_rpcbind, 1);
    ASSERT_TRUE(strcmp(cfg.mountd_compat_bind_addr, "0.0.0.0") == 0);
    /* Empty INI -- no exports parsed; runtime falls back to "/". */
    ASSERT_EQ((int)cfg.mountd_compat_export_count, 0);
    unlink(path);
}

static void test_mountd_compat_can_be_disabled(void)
{
    char path[128];
    struct mds_config cfg;
    /* Verify the override path -- operators can opt out. */
    ASSERT_EQ(write_tmp_ini(
        "mountd_compat_enabled = false\n",
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.mountd_compat_enabled, 0);
    unlink(path);
}

static void test_mountd_compat_parse(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini(
        "mountd_compat_enabled = true\n"
        "mountd_compat_port = 30048\n"
        "mountd_compat_register_rpcbind = false\n"
        "mountd_compat_bind_addr = 127.0.0.1\n"
        "mountd_compat_exports = /pnfs, /scratch, /home\n",
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.mountd_compat_enabled, 1);
    ASSERT_EQ((int)cfg.mountd_compat_port, 30048);
    ASSERT_EQ((int)cfg.mountd_compat_register_rpcbind, 0);
    ASSERT_TRUE(strcmp(cfg.mountd_compat_bind_addr, "127.0.0.1") == 0);
    ASSERT_EQ((int)cfg.mountd_compat_export_count, 3);
    ASSERT_TRUE(strcmp(cfg.mountd_compat_exports[0], "/pnfs") == 0);
    ASSERT_TRUE(strcmp(cfg.mountd_compat_exports[1], "/scratch") == 0);
    ASSERT_TRUE(strcmp(cfg.mountd_compat_exports[2], "/home") == 0);
    unlink(path);
}

static void test_mountd_compat_export_overflow(void)
{
    char path[128];
    struct mds_config cfg;
    /* 17 entries -- the limit is 16, so the last one is dropped. */
    ASSERT_EQ(write_tmp_ini(
        "mountd_compat_exports = /a,/b,/c,/d,/e,/f,/g,/h,"
        "/i,/j,/k,/l,/m,/n,/o,/p,/q\n",
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.mountd_compat_export_count, 16);
    /* The 16th (index 15) is /p; /q must NOT appear. */
    ASSERT_TRUE(strcmp(cfg.mountd_compat_exports[15], "/p") == 0);
    unlink(path);
}

static void test_mountd_compat_port_out_of_range(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini(
        "mountd_compat_port = 999999\n",
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    /* Default retained when out of range. */
    ASSERT_EQ((int)cfg.mountd_compat_port, 20048);
    unlink(path);
}

/* -------------------------------------------------------------------
 * admin_allowed_hosts tests
 * ------------------------------------------------------------------- */

static void test_admin_allowed_hosts_default_empty(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini("", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.admin_allowed_host_count, 0);
    unlink(path);
}

static void test_admin_allowed_hosts_parse(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini(
        "admin_allowed_hosts = 192.168.1.10, 10.0.0.5, 172.16.0.100\n",
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.admin_allowed_host_count, 3);
    ASSERT_TRUE(strcmp(cfg.admin_allowed_hosts[0], "192.168.1.10") == 0);
    ASSERT_TRUE(strcmp(cfg.admin_allowed_hosts[1], "10.0.0.5") == 0);
    ASSERT_TRUE(strcmp(cfg.admin_allowed_hosts[2], "172.16.0.100") == 0);
    unlink(path);
}

static void test_admin_allowed_hosts_overflow(void)
{
    char path[128];
    struct mds_config cfg;
    /* 33 entries -- limit is 32; the last one is dropped. */
    char ini[2048];
    int off = 0;
    off += snprintf(ini + off, sizeof(ini) - (size_t)off,
                    "admin_allowed_hosts = ");
    for (int i = 0; i < 33 && off < (int)sizeof(ini) - 20; i++) {
        if (i > 0) {
            off += snprintf(ini + off, sizeof(ini) - (size_t)off, ", ");
        }
        off += snprintf(ini + off, sizeof(ini) - (size_t)off,
                        "10.0.0.%d", i);
    }
    off += snprintf(ini + off, sizeof(ini) - (size_t)off, "\n");
    (void)off;
    ASSERT_EQ(write_tmp_ini(ini, path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ((int)cfg.admin_allowed_host_count, 32);
    /* Entry 32 (10.0.0.32) must NOT appear. */
    ASSERT_TRUE(strcmp(cfg.admin_allowed_hosts[31], "10.0.0.31") == 0);
    unlink(path);
}

/* -------------------------------------------------------------------
 * Logging keys
 * ------------------------------------------------------------------- */

static void test_log_defaults(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini("", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    /* Default: stderr (empty path), INFO global, every component
     * inheriting the global level (-1 sentinel). */
    ASSERT_EQ((int)cfg.log_file[0], 0);
    ASSERT_EQ(cfg.log_level_global, (int)LOG_INFO);
    for (int i = 0; i < LOG_COMP_COUNT; i++) {
        ASSERT_EQ(cfg.log_level_by_component[i], -1);
    }
    unlink(path);
}

static void test_log_keys_parse(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini(
        "log_file = /tmp/pnfs-mds-test.log\n"
        "log_level = debug\n"
        "log_level.cat = trace\n"
        "log_level.NFS = warn\n",   /* component token is case-insensitive */
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_TRUE(strcmp(cfg.log_file, "/tmp/pnfs-mds-test.log") == 0);
    ASSERT_EQ(cfg.log_level_global, (int)LOG_DEBUG);
    ASSERT_EQ(cfg.log_level_by_component[LOG_COMP_CAT], (int)LOG_TRACE);
    ASSERT_EQ(cfg.log_level_by_component[LOG_COMP_NFS], (int)LOG_WARN);
    /* A component without an override still inherits (-1). */
    ASSERT_EQ(cfg.log_level_by_component[LOG_COMP_MDS], -1);
    unlink(path);
}

static void test_log_unknown_tokens_ignored(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini(
        "log_level = bogus\n"          /* invalid level -> keep default */
        "log_level.cat = nonsense\n"   /* invalid level -> ignored */
        "log_level.bogus = debug\n",   /* invalid component -> ignored */
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ(cfg.log_level_global, (int)LOG_INFO);
    ASSERT_EQ(cfg.log_level_by_component[LOG_COMP_CAT], -1);
    unlink(path);
}

/* -------------------------------------------------------------------
 * Dynamic striping keys
 * ------------------------------------------------------------------- */

static void test_dyn_stripe_defaults(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini("", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    /* Off by default; the geometry defaults are the LAB4 QA profile. */
    ASSERT_EQ(cfg.dyn_stripe.enabled, false);
    ASSERT_TRUE(cfg.dyn_stripe.threshold_bytes == (8ULL << 20));
    ASSERT_EQ((int)cfg.dyn_stripe.unit_bytes, 1 << 20);
    ASSERT_EQ((int)cfg.dyn_stripe.sched_first_width, 4);
    ASSERT_EQ((int)cfg.dyn_stripe.sched_increment, 4);
    ASSERT_EQ((int)cfg.dyn_stripe.sched_max_width, 16);
    ASSERT_EQ((int)cfg.dyn_stripe.sched_cycles, 8);
    ASSERT_EQ((int)cfg.dyn_stripe.schedule_code, 7);
    ASSERT_TRUE(cfg.dyn_stripe.hint_bytes == (1ULL << 20));
    ASSERT_TRUE(cfg.dyn_stripe.lead_bytes == (16ULL << 20));
    ASSERT_EQ((int)cfg.dyn_stripe.trigger, (int)DYN_TRIGGER_HINT);
    ASSERT_EQ((int)cfg.dyn_stripe.ahead, (int)DYN_AHEAD_PRECLAIM);
    ASSERT_EQ((int)cfg.dyn_stripe.ahead_wait_ms, 200);
    ASSERT_EQ((int)cfg.dyn_stripe.ahead_workers, 4);
    ASSERT_EQ((int)cfg.dyn_stripe.stream, (int)DYN_STREAM_TWO);
    ASSERT_EQ((int)cfg.dyn_stripe.stream_parallelism, 12);
    ASSERT_EQ((int)cfg.dyn_stripe.pool_depth, 0);
    ASSERT_EQ((int)cfg.dyn_stripe.pool_batch, 4);
    ASSERT_EQ((int)cfg.dyn_stripe.layout_recent_ttl_ms, 100);
    ASSERT_EQ(cfg.dyn_stripe.scrub_enabled, false);
    ASSERT_EQ((int)cfg.dyn_stripe.scrub_interval_sec, 3600);
    ASSERT_EQ((int)cfg.dyn_stripe.scrub_grace_sec, 600);
    unlink(path);
}

static void test_dyn_stripe_parse(void)
{
    char path[128];
    struct mds_config cfg;
    ASSERT_EQ(write_tmp_ini(
        "dyn_stripe_enabled = true\n"
        "dyn_stripe_threshold_bytes = 16777216\n"
        "dyn_stripe_unit_bytes = 65536\n"
        "dyn_stripe_schedule = 2/2/8/4\n"
        "dyn_stripe_schedule_code = 3\n"
        "dyn_stripe_hint_bytes = 131072\n"
        "dyn_stripe_lead_bytes = 0\n"
        "dyn_stripe_trigger = off\n"
        "dyn_stripe_ahead = off\n"
        "dyn_stripe_ahead_wait_ms = 50\n"
        "dyn_stripe_ahead_workers = 2\n"
        "dyn_stripe_stream = remaining\n"
        "dyn_stripe_stream_parallelism = 3\n"
        "dyn_stripe_pool_depth = 64\n"
        "dyn_stripe_pool_batch = 8\n"
        "dyn_stripe_layout_recent_ttl_ms = 250\n"
        "dyn_stripe_scrub_enabled = 1\n"
        "dyn_stripe_scrub_interval_sec = 600\n"
        "dyn_stripe_scrub_grace_sec = 30\n",
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_EQ(cfg.dyn_stripe.enabled, true);
    ASSERT_TRUE(cfg.dyn_stripe.threshold_bytes == (16ULL << 20));
    ASSERT_EQ((int)cfg.dyn_stripe.unit_bytes, 65536);
    ASSERT_EQ((int)cfg.dyn_stripe.sched_first_width, 2);
    ASSERT_EQ((int)cfg.dyn_stripe.sched_increment, 2);
    ASSERT_EQ((int)cfg.dyn_stripe.sched_max_width, 8);
    ASSERT_EQ((int)cfg.dyn_stripe.sched_cycles, 4);
    ASSERT_EQ((int)cfg.dyn_stripe.schedule_code, 3);
    ASSERT_TRUE(cfg.dyn_stripe.hint_bytes == 131072ULL);
    ASSERT_TRUE(cfg.dyn_stripe.lead_bytes == 0ULL);
    ASSERT_EQ((int)cfg.dyn_stripe.trigger, (int)DYN_TRIGGER_OFF);
    ASSERT_EQ((int)cfg.dyn_stripe.ahead, (int)DYN_AHEAD_OFF);
    ASSERT_EQ((int)cfg.dyn_stripe.ahead_wait_ms, 50);
    ASSERT_EQ((int)cfg.dyn_stripe.ahead_workers, 2);
    ASSERT_EQ((int)cfg.dyn_stripe.stream, (int)DYN_STREAM_REMAINING);
    ASSERT_EQ((int)cfg.dyn_stripe.stream_parallelism, 3);
    ASSERT_EQ((int)cfg.dyn_stripe.pool_depth, 64);
    ASSERT_EQ((int)cfg.dyn_stripe.pool_batch, 8);
    ASSERT_EQ((int)cfg.dyn_stripe.layout_recent_ttl_ms, 250);
    ASSERT_EQ(cfg.dyn_stripe.scrub_enabled, true);
    ASSERT_EQ((int)cfg.dyn_stripe.scrub_interval_sec, 600);
    ASSERT_EQ((int)cfg.dyn_stripe.scrub_grace_sec, 30);
    unlink(path);
}

/* Every malformed dyn_stripe key is a hard error, not a silent default:
 * the geometry travels into inodes for life. */
static void test_dyn_stripe_rejects(void)
{
    static const char *const bad[] = {
        "dyn_stripe_unit_bytes = 3000\n",                 /* not a power of two */
        "dyn_stripe_threshold_bytes = 12582912\n",        /* 12 MiB */
        "dyn_stripe_threshold_bytes = 32768\n",           /* below 64 KiB */
        "dyn_stripe_unit_bytes = 16777216\n",             /* U > T */
        "dyn_stripe_schedule = 4/4/16\n",                 /* three fields */
        "dyn_stripe_schedule = 0/4/16/8\n",               /* first 0 */
        "dyn_stripe_schedule = 4/0/16/8\n",               /* no increment */
        "dyn_stripe_schedule = 4/4/512/8\n",              /* max > 256 */
        "dyn_stripe_schedule_code = 0\n",
        "dyn_stripe_schedule_code = 32\n",
        "dyn_stripe_hint_bytes = 4096\n",                 /* not a unit multiple */
        "dyn_stripe_hint_bytes = 8388608\n",              /* not below T */
        "dyn_stripe_lead_bytes = 1048577\n",
        "dyn_stripe_trigger = birth\n",
        "dyn_stripe_ahead = prepare\n",
        "dyn_stripe_stream = maybe\n",
        "dyn_stripe_ahead_workers = 9\n",
        "dyn_stripe_ahead_wait_ms = 1001\n",
        "dyn_stripe_pool_batch = 0\n",
        "dyn_stripe_scrub_interval_sec = 10\n",
        "dyn_stripe_nosuchkey = 1\n",
    };
    char path[128];
    struct mds_config cfg;

    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        ASSERT_EQ(write_tmp_ini(bad[i], path), 0);
        if (mds_config_load(path, &cfg) != MDS_ERR_INVAL) {
            fprintf(stderr, "  accepted: %s", bad[i]);
            test_failed = 1;
            unlink(path);
            return;
        }
    }
    /* A single transition (first == max) needs no increment, and a
     * threshold equal to the unit is allowed. */
    ASSERT_EQ(write_tmp_ini(
        "dyn_stripe_schedule = 8/0/8/2\n"
        "dyn_stripe_threshold_bytes = 1048576\n"
        "dyn_stripe_hint_bytes = 0\n",
        path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    unlink(path);
}

/* -------------------------------------------------------------------
 * 64-bit stripe unit keys: stripe_unit_bytes against the ceiling
 * stripe_unit_max_bytes, in either order, with every refusal.
 * ------------------------------------------------------------------- */

static void test_stripe_unit_keys(void)
{
    static const char *const bad[] = {
        "stripe_unit_bytes = 0\n",
        "stripe_unit_bytes = 64k\n",                     /* digits only */
        "stripe_unit_bytes = 18446744073709551616\n",    /* beyond 64 bits */
        "stripe_unit_bytes = 2147483649\n",              /* above the default ceiling */
        "stripe_unit_bytes = 68719476736\n",             /* 64 GiB, ceiling not raised */
        "stripe_unit_max_bytes = 0\n",
        "stripe_unit_max_bytes = 1073741824\n",          /* below 2 GiB */
        "stripe_unit_max_bytes = 3221225472\n",          /* not a power of two */
        "stripe_unit_max_bytes = 2199023255552\n",       /* above 1 TiB */
        "stripe_unit_max_bytes = 68719476736\n"
        "stripe_unit_bytes = 6442450944\n",              /* 6 GiB: not a power of two */
        "stripe_unit_max_bytes = 68719476736\n"
        "stripe_unit_bytes = 137438953472\n",            /* 128 GiB above the raised ceiling */
        "stripe_unit_max_bytes = 68719476736\n"
        "stripe_unit_bytes = 68719476736\n"
        "default_mirror_count = 2\n",                    /* a wide unit needs one mirror */
        "stripe_unit_max_bytes = 68719476736\n"
        "stripe_unit_bytes = 68719476736\n"
        "catalogue_backend = fdb\n",                     /* 32-bit back end */
        "stripe_unit_max_bytes = 4294967296\n"
        "dyn_stripe_threshold_bytes = 8589934592\n"
        "dyn_stripe_unit_bytes = 8589934592\n"
        "dyn_stripe_hint_bytes = 0\n"
        "dyn_stripe_lead_bytes = 0\n",                  /* dynamic unit above the ceiling */
    };
    char path[128];
    struct mds_config cfg;

    /* Defaults: 64 KiB unit, 2 GiB ceiling. */
    ASSERT_EQ(write_tmp_ini("", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_TRUE(cfg.stripe_unit_bytes == 65536ULL);
    ASSERT_TRUE(cfg.stripe_unit_max_bytes == (1ULL << 31));

    /* Every value accepted before the change still is: the old 1 GiB
     * maximum, and the alias. */
    ASSERT_EQ(write_tmp_ini("stripe_unit_bytes = 1073741824\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_TRUE(cfg.stripe_unit_bytes == (1ULL << 30));
    ASSERT_EQ(write_tmp_ini("stripe_unit = 131072\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_TRUE(cfg.stripe_unit_bytes == 131072ULL);

    /* Exactly the default ceiling. */
    ASSERT_EQ(write_tmp_ini("stripe_unit_bytes = 2147483648\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_TRUE(cfg.stripe_unit_bytes == (1ULL << 31));

    /* 64 GiB with the ceiling raised, in either key order. */
    ASSERT_EQ(write_tmp_ini(
        "stripe_unit_bytes = 68719476736\n"
        "stripe_unit_max_bytes = 68719476736\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_TRUE(cfg.stripe_unit_bytes == (64ULL << 30));
    ASSERT_TRUE(cfg.stripe_unit_max_bytes == (64ULL << 30));
    ASSERT_EQ(write_tmp_ini(
        "stripe_unit_max_bytes = 68719476736\n"
        "stripe_unit_bytes = 68719476736\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_TRUE(cfg.stripe_unit_bytes == (64ULL << 30));

    /* The build limit, 1 TiB, is the largest ceiling and unit. */
    ASSERT_EQ(write_tmp_ini(
        "stripe_unit_max_bytes = 1099511627776\n"
        "stripe_unit_bytes = 1099511627776\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_TRUE(cfg.stripe_unit_bytes == (1ULL << 40));

    /* A dynamic 64 GiB unit (T = U, hint 0, lead 0) under a raised
     * ceiling. */
    ASSERT_EQ(write_tmp_ini(
        "stripe_unit_max_bytes = 68719476736\n"
        "dyn_stripe_threshold_bytes = 68719476736\n"
        "dyn_stripe_unit_bytes = 68719476736\n"
        "dyn_stripe_hint_bytes = 0\n"
        "dyn_stripe_lead_bytes = 0\n", path), 0);
    ASSERT_EQ(mds_config_load(path, &cfg), MDS_OK);
    ASSERT_TRUE(cfg.dyn_stripe.unit_bytes == (64ULL << 30));

    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        ASSERT_EQ(write_tmp_ini(bad[i], path), 0);
        if (mds_config_load(path, &cfg) != MDS_ERR_INVAL) {
            fprintf(stderr, "  accepted: %s", bad[i]);
            test_failed = 1;
            unlink(path);
            return;
        }
    }
    unlink(path);
}

int main(void)
{
    fprintf(stdout, "test_config (RonDB-native)\n");

    RUN_TEST(test_defaults);
    RUN_TEST(test_null_args);
    RUN_TEST(test_missing_file);
    RUN_TEST(test_backend_default_is_rondb);
    RUN_TEST(test_version_constants);
    RUN_TEST(test_workload_profiles_distinct);
    RUN_TEST(test_image_replay_defaults);

    /* C1: config completeness coverage. */
    RUN_TEST(test_parse_new_cache_keys);
    RUN_TEST(test_parse_promoted_knobs);
    RUN_TEST(test_promoted_knob_defaults);
    RUN_TEST(test_out_of_range_rejected);
    RUN_TEST(test_rpc_listener_threads_key);
    RUN_TEST(test_hpc_pending_recovery_scan_key);
    RUN_TEST(test_object_length_sync_key);
    RUN_TEST(test_stripe_unit_keys);

    /* mountd_compat keys. */
    RUN_TEST(test_mountd_compat_defaults);
    RUN_TEST(test_mountd_compat_can_be_disabled);
    RUN_TEST(test_mountd_compat_parse);
    RUN_TEST(test_mountd_compat_export_overflow);
    RUN_TEST(test_mountd_compat_port_out_of_range);

    /* admin_allowed_hosts. */
    RUN_TEST(test_admin_allowed_hosts_default_empty);
    RUN_TEST(test_admin_allowed_hosts_parse);
    RUN_TEST(test_admin_allowed_hosts_overflow);

    /* Logging keys. */
    RUN_TEST(test_log_defaults);
    RUN_TEST(test_log_keys_parse);
    RUN_TEST(test_log_unknown_tokens_ignored);

    /* Dynamic striping keys. */
    RUN_TEST(test_dyn_stripe_defaults);
    RUN_TEST(test_dyn_stripe_parse);
    RUN_TEST(test_dyn_stripe_rejects);

    fprintf(stdout, "\n  %d/%d tests passed\n", tests_passed, tests_run);
    return (tests_passed == tests_run) ? 0 : 1;
}
