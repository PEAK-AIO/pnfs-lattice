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
#include <sched.h>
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
 * NDB connection pool size
 * ------------------------------------------------------------------- */

/* Load @ini and return the resulting ndb_conn_pool_size, or -1 when the
 * file cannot be written or parsed. */
static int pool_size_for(const char *ini)
{
    char path[128];
    struct mds_config cfg;
    enum mds_status st;

    if (write_tmp_ini(ini, path) != 0) {
        return -1;
    }
    st = mds_config_load(path, &cfg);
    unlink(path);
    return (st == MDS_OK) ? (int)cfg.ndb_conn_pool_size : -1;
}

/* The automatic rule with fixed inputs, so the result does not depend
 * on the CPUs of the machine running the test. */
static void test_ndb_conn_pool_auto_rule(void)
{
    /* Synchronous path: one per worker, at most one per usable CPU. */
    ASSERT_EQ((int)mds_config_ndb_pool_auto(16, 8, false), 8);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(64, 8, false), 8);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(4, 8, false), 4);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(16, 1, false), 1);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(16, 64, false), 16);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(64, 64, false), 64);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(64, 32, false), 32);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(128, 256, false), 64);
    /* CPU count unknown (0): no CPU limit, still at most 64. */
    ASSERT_EQ((int)mds_config_ndb_pool_auto(16, 0, false), 16);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(128, 0, false), 64);
    /* worker_threads 0 is treated as 4. */
    ASSERT_EQ((int)mds_config_ndb_pool_auto(0, 8, false), 4);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(0, 2, false), 2);
    /* ndb_async_writes: one per worker whatever the CPUs, at most 64. */
    ASSERT_EQ((int)mds_config_ndb_pool_auto(32, 8, true), 32);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(128, 8, true), 64);
    ASSERT_EQ((int)mds_config_ndb_pool_auto(0, 1, true), 4);
}

/* Through mds_config_load(): without ndb_conn_pool_size the pool is the
 * automatic rule for this process's usable CPUs; an explicit value in
 * 1..64 always wins; an out-of-range value is ignored. */
static void test_ndb_conn_pool_config(void)
{
    uint32_t cpus = mds_usable_cpus();
    int auto_w16 = (int)mds_config_ndb_pool_auto(16, cpus, false);
    int auto_w32 = (int)mds_config_ndb_pool_auto(32, cpus, false);
    int auto_w64 = (int)mds_config_ndb_pool_auto(64, cpus, false);

    ASSERT_TRUE(cpus > 0);
    ASSERT_EQ(pool_size_for(""), auto_w16);              /* 16 workers */
    ASSERT_EQ(pool_size_for("worker_threads = 64\n"), auto_w64);
    ASSERT_EQ(pool_size_for("workload_profile = hpc\n"), auto_w32);
    ASSERT_EQ(pool_size_for("worker_threads = 32\n"
                            "ndb_async_writes = true\n"), 32);
    ASSERT_EQ(pool_size_for("ndb_async_writes = true\n"
                            "worker_threads = 4\n"), 4);

    /* An explicit value in 1..64 always wins. */
    ASSERT_EQ(pool_size_for("worker_threads = 64\n"
                            "ndb_conn_pool_size = 32\n"), 32);
    ASSERT_EQ(pool_size_for("worker_threads = 4\n"
                            "ndb_conn_pool_size = 16\n"), 16);
    ASSERT_EQ(pool_size_for("ndb_conn_pool_size = 1\n"), 1);
    ASSERT_EQ(pool_size_for("ndb_conn_pool_size = 64\n"), 64);

    /* Out of range: ignored, so the automatic size is used. */
    ASSERT_EQ(pool_size_for("worker_threads = 64\n"
                            "ndb_conn_pool_size = 65\n"), auto_w64);
    ASSERT_EQ(pool_size_for("worker_threads = 64\n"
                            "ndb_conn_pool_size = 0\n"), auto_w64);
}

/* mds_usable_cpus() follows the affinity mask (taskset, cpusets,
 * systemd CPUAffinity=), and so does the automatic pool. */
static void test_ndb_conn_pool_follows_affinity(void)
{
    cpu_set_t saved;
    cpu_set_t one;
    size_t first = CPU_SETSIZE;
    int cpus_one;
    int pool_one;

    CPU_ZERO(&saved);
    ASSERT_EQ(sched_getaffinity(0, sizeof(saved), &saved), 0);
    ASSERT_EQ((int)mds_usable_cpus(), CPU_COUNT(&saved));
    for (size_t cpu = 0; cpu < CPU_SETSIZE; cpu++) {
        if (CPU_ISSET(cpu, &saved)) {
            first = cpu;
            break;
        }
    }
    ASSERT_TRUE(first < CPU_SETSIZE);

    /* Run on one CPU, take the readings, and restore the mask before
     * any check so a failure cannot affect later tests. */
    CPU_ZERO(&one);
    CPU_SET(first, &one);
    ASSERT_EQ(sched_setaffinity(0, sizeof(one), &one), 0);
    cpus_one = (int)mds_usable_cpus();
    pool_one = pool_size_for("");                       /* 16 workers */
    ASSERT_EQ(sched_setaffinity(0, sizeof(saved), &saved), 0);

    ASSERT_EQ(cpus_one, 1);
    ASSERT_EQ(pool_one, 1);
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

    /* NDB connection pool size. */
    RUN_TEST(test_ndb_conn_pool_auto_rule);
    RUN_TEST(test_ndb_conn_pool_config);
    RUN_TEST(test_ndb_conn_pool_follows_affinity);

    /* Logging keys. */
    RUN_TEST(test_log_defaults);
    RUN_TEST(test_log_keys_parse);
    RUN_TEST(test_log_unknown_tokens_ignored);

    fprintf(stdout, "\n  %d/%d tests passed\n", tests_passed, tests_run);
    return (tests_passed == tests_run) ? 0 : 1;
}
