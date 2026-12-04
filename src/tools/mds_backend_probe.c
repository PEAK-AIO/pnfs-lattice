/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * mds_backend_probe.c -- Backend connectivity and health probe tool.
 *
 * MDS-local tool for validating catalogue backend runtime:
 *   --probe      Health check (canary read/write)
 *   --bootstrap  One-time schema/subspace creation
 *   --cleanup    Explicit teardown (lab reset)
 *   --wide-units-rollback
 *                Undo the wide-stripe-unit schema guard (refused while a
 *                file with a unit above 4 GiB - 1 remains)
 *
 * No compound dispatch, no DS dependency, no NFS semantics.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <getopt.h>

/* RonDB-specific tool (CMake builds it only with ENABLE_RONDB=ON); the
 * HAVE_RONDB gate keeps a stray non-RonDB compile honest, in the same
 * way as bench_rondb_create.c. */
#ifdef HAVE_RONDB

#include "pnfs_mds.h"
#include "mds_catalogue.h"
#include "catalogue_rondb.h"

static void usage(const char *prog)
{
    (void)fprintf(stderr,
        "Usage: %s --config <path> [--probe] [--bootstrap] [--cleanup]\n"
        "       [--wide-units-rollback]\n"
        "\n"
        "  --config <path>   MDS config file (required)\n"
        "  --probe           Run health probe against selected backend\n"
        "  --bootstrap       One-time schema/subspace creation\n"
        "  --cleanup         Teardown backend schema (lab reset)\n"
        "  --wide-units-rollback\n"
        "                    Set the schema version back from the\n"
        "                    wide-stripe-unit guard; refused while a\n"
        "                    file with a unit above 4 GiB - 1 remains\n"
        "\n"
        "Backend is selected by CatalogueBackend in the config file.\n",
        prog);
}

/*
 * Run the one-time schema bootstrap for the configured backend.
 * Backends without a bootstrap entry point report MDS_ERR_INVAL.
 */
static enum mds_status run_bootstrap(const struct mds_config *cfg,
                                     struct mds_catalogue *cat)
{
    if (cfg->catalogue_backend == MDS_BACKEND_RONDB) {
        enum mds_status st = mds_rondb_bootstrap(cat);

        (void)fprintf(stdout, "RonDB bootstrap: %s\n",
                      st == MDS_OK ? "OK" : mds_status_str(st));
        return st;
    }
    (void)fprintf(stdout, "Bootstrap: unsupported backend.\n");
    return MDS_ERR_INVAL;
}

/* Undo the wide-stripe-unit guard; same backend gating. */
static enum mds_status run_wide_units_rollback(const struct mds_config *cfg,
                                               struct mds_catalogue *cat)
{
    if (cfg->catalogue_backend == MDS_BACKEND_RONDB) {
        enum mds_status st = mds_rondb_wide_units_rollback(cat);

        (void)fprintf(stdout, "RonDB wide-units rollback: %s\n",
                      st == MDS_OK ? "OK" : mds_status_str(st));
        return st;
    }
    (void)fprintf(stdout, "Wide-units rollback: unsupported backend.\n");
    return MDS_ERR_INVAL;
}

/* Tear the backend schema down (lab reset); same backend gating. */
static enum mds_status run_cleanup(const struct mds_config *cfg,
                                   struct mds_catalogue *cat)
{
    if (cfg->catalogue_backend == MDS_BACKEND_RONDB) {
        enum mds_status st = mds_rondb_cleanup(cat);

        (void)fprintf(stdout, "RonDB cleanup: %s\n",
                      st == MDS_OK ? "OK" : mds_status_str(st));
        return st;
    }
    (void)fprintf(stdout, "Cleanup: unsupported backend.\n");
    return MDS_ERR_INVAL;
}

/* NOLINTNEXTLINE(readability-function-cognitive-complexity) */
int main(int argc, char *argv[])
{
    const char *config_path = NULL;
    bool do_probe = false;
    bool do_bootstrap = false;
    bool do_cleanup = false;
    bool do_wide_rollback = false;
    struct mds_config cfg;
    struct mds_catalogue *cat = NULL;
    enum mds_status st;
    enum mds_status final_st = MDS_OK;

    static struct option long_opts[] = {
        {"config",    required_argument, NULL, 'c'},
        {"probe",     no_argument,       NULL, 'p'},
        {"bootstrap", no_argument,       NULL, 'b'},
        {"cleanup",   no_argument,       NULL, 'x'},
        {"wide-units-rollback", no_argument, NULL, 'w'},
        {"help",      no_argument,       NULL, 'h'},
        {NULL, 0, NULL, 0}
    };

    int opt;
    /* NOLINTNEXTLINE(concurrency-mt-unsafe) */
    while ((opt = getopt_long(argc, argv, "c:pbxwh", long_opts, NULL)) != -1) {
        switch (opt) {
        case 'c': config_path = optarg; break;
        case 'p': do_probe = true; break;
        case 'b': do_bootstrap = true; break;
        case 'x': do_cleanup = true; break;
        case 'w': do_wide_rollback = true; break;
        case 'h':
        default:
            usage(argv[0]);
            return (opt == 'h') ? 0 : 1;
        }
    }

    if (config_path == NULL) {
        (void)fprintf(stderr, "ERROR: --config is required\n");
        usage(argv[0]);
        return 1;
    }

    if (!do_probe && !do_bootstrap && !do_cleanup && !do_wide_rollback) {
        (void)fprintf(stderr, "ERROR: specify at least one of "
                "--probe, --bootstrap, --cleanup, --wide-units-rollback\n");
        return 1;
    }

    /* Load config. */
    st = mds_config_load(config_path, &cfg);
    if (st != MDS_OK) {
        (void)fprintf(stderr, "ERROR: config load failed: %d\n", (int)st);
        return 1;
    }

    (void)fprintf(stdout, "Backend: %s\n",
        /* removed */
        cfg.catalogue_backend == MDS_BACKEND_RONDB ? "rondb" :
        "unknown");

    /* Open catalogue. */
    st = mds_catalogue_open(&cfg, &cat);
    if (st != MDS_OK) {
        (void)fprintf(stderr, "ERROR: catalogue open failed: %d (%s)\n",
                (int)st, mds_status_str(st));
        return 1;
    }
    (void)fprintf(stdout, "Catalogue opened successfully.\n");

    /* Bootstrap. */
    if (do_bootstrap) {
        enum mds_status cmd_st;

        (void)fprintf(stdout, "Running bootstrap...\n");
        cmd_st = run_bootstrap(&cfg, cat);
        if (cmd_st != MDS_OK) {
            final_st = cmd_st;
        }
    }

    /* Probe. */
    if (do_probe) {
        struct timespec t0, t1;
        double latency_ms;

        (void)fprintf(stdout, "Running probe...\n");
        clock_gettime(CLOCK_MONOTONIC, &t0);

        st = mds_catalogue_probe(cat);

        clock_gettime(CLOCK_MONOTONIC, &t1);
        latency_ms = (double)(t1.tv_sec - t0.tv_sec) * 1000.0 +
                     (double)(t1.tv_nsec - t0.tv_nsec) / 1e6;

        (void)fprintf(stdout, "Probe result: %s (%.3f ms)\n",
                st == MDS_OK ? "OK" : mds_status_str(st),
                latency_ms);
        if (st != MDS_OK) {
            final_st = st;
        }
    }

    /* Wide-stripe-unit guard rollback. */
    if (do_wide_rollback) {
        enum mds_status cmd_st;

        (void)fprintf(stdout, "Running wide-units rollback...\n");
        cmd_st = run_wide_units_rollback(&cfg, cat);
        if (cmd_st != MDS_OK) {
            final_st = cmd_st;
        }
    }

    /* Cleanup. */
    if (do_cleanup) {
        enum mds_status cmd_st;

        (void)fprintf(stdout, "Running cleanup...\n");
        cmd_st = run_cleanup(&cfg, cat);
        if (cmd_st != MDS_OK) {
            final_st = cmd_st;
        }
    }

    mds_catalogue_close(cat);
    (void)fprintf(stdout, "Done.\n");
    return (final_st == MDS_OK) ? 0 : 1;
}

#else /* !HAVE_RONDB */

int main(void)
{
    (void)fprintf(stderr, "This tool requires ENABLE_RONDB=ON\n");
    return 1;
}

#endif
