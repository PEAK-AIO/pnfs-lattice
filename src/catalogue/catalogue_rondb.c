/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: MIT
 *
 * catalogue_rondb.c -- RonDB catalogue backend C wrapper.
 *
 * Implements the mds_cat_* API for the RonDB backend by calling
 * through to catalogue_rondb_shim.cpp via the extern "C" ABI.
 * All NDB API usage is contained in the shim; this file is pure C.
 *
 * Inode data crosses the C/C++ boundary as a fixed 137-byte buffer
 * (rondb_inode_serialize/deserialize from rondb_schema.h).
 *
 * See docs/architecture.md S4.4.3 and the RonDB catalogue plan.
 */

#ifdef HAVE_RONDB

#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <time.h>
#include <pthread.h>
#include <stdatomic.h>
#include <unistd.h>

#include "mds_catalogue.h"
#include "mds_log.h"
#include "mds_metrics.h"
#include "catalogue_internal.h"
#include "catalogue_rondb.h"
#include "catalog_image.h"
#include "catalog_delta.h"
#include "endian_helpers.h"
#include "rondb_schema.h"
#include "ds_prealloc.h"
#include "quota.h"
#include "open_state.h"
#include "stripe_unit_fleet.h"

#include <time.h>

struct mds_rondb_state {
	struct mds_rondb_config cfg;
	void                   *handle;
	/* stripe_unit_max_bytes above 2 GiB: this head may store stripe
	 * units above 4 GiB - 1, so the bootstrap raises the schema
	 * version row to RONDB_SCHEMA_VERSION_WIDE_UNIT (rondb_schema.h). */
	bool                    wide_units;
	/* Phase 9B: multi-MDS locking state. */
	bool                    multi_mds;
	uint32_t                lock_ttl_ms;
	uint32_t                mds_id;
	uint64_t                boot_epoch;
	/* Phase 9C: changefeed delta emission. */
	bool                    changefeed_enabled;
	uint64_t                delta_seqno;
	uint64_t                delta_persist_counter; /**< Persist seqno every 64 mutations. */
	pthread_mutex_t         delta_mu; /**< Guards delta_seqno + delta_persist_counter. */
	/* Phase 9C: background image poller. */
	struct catalog_image   *poller_image;
	pthread_t               poller_thread;
	_Atomic bool            poller_running;
	uint32_t                poller_interval_ms;
	uint32_t                poller_self_mds_id;
};

/* The backend-neutral partition states (mds_cluster.h) ARE the RonDB
 * column encoding: a map written through either name must read back
 * identically. */
_Static_assert(MDS_PARTITION_STATE_ACTIVE == RONDB_PM_STATE_ACTIVE,
	       "partition state ACTIVE encoding differs from RonDB");
_Static_assert(MDS_PARTITION_STATE_MIGRATING == RONDB_PM_STATE_MIGRATING,
	       "partition state MIGRATING encoding differs from RonDB");
_Static_assert(MDS_PARTITION_STATE_FROZEN == RONDB_PM_STATE_FROZEN,
	       "partition state FROZEN encoding differs from RonDB");

/** Persist the changefeed seqno counter every N mutations. */
#define DELTA_PERSIST_INTERVAL 64

/** Retries for rondb_shim rc==-2 (lock contention / transient NDB). */
#define RONDB_TRANSIENT_RETRIES 8

static void rondb_transient_backoff(int attempt)
{
	/* 500us .. 16ms exponential; mdtest parallel bursts need headroom. */
	uint32_t us = 500U << (uint32_t)(attempt > 5 ? 5 : attempt);

	/* Wave 6 T6.3: retry tuning is data-driven only.  Count every
	 * backoff and the time slept so retry pressure is readable
	 * from /metrics deltas under contention workloads. */
	atomic_fetch_add_explicit(&g_branch_metrics.cat_transient_retries,
				  1, memory_order_relaxed);
	atomic_fetch_add_explicit(&g_branch_metrics.cat_transient_backoff_us,
				  us, memory_order_relaxed);
	usleep(us);
}

/** Wave 6 T6.3: a retry loop surrendered with the error still
 *  transient -- the client-visible outcome (DELAY or IO per call
 *  site) is unchanged; this only records the give-up. */
static void rondb_transient_note_exhausted(int rc)
{
	if (rc == -2) {
		atomic_fetch_add_explicit(
			&g_branch_metrics.cat_transient_retry_exhausted,
			1, memory_order_relaxed);
	}
}

static void catalogue_rondb_close_backend(struct mds_catalogue *cat);

/*
 * Typed access to the backend-private state.
 *
 * backend_private is a void* owned by whichever backend opened the
 * handle, so the cast is only valid when the handle really is ours.
 * Checking cat->backend first turns a foreign handle (in-memory test
 * backend, or any future backend linked into the same binary) into a
 * NULL that every wrapper below already maps to MDS_ERR_INVAL /
 * MDS_ERR_NOSUPPORT, instead of a type-confused read.
 */
static struct mds_rondb_state *rondb_state(const struct mds_catalogue *cat)
{
    if (cat == NULL || cat->backend != MDS_BACKEND_RONDB ||
        cat->backend_private == NULL) {
        return NULL;
    }
    return (struct mds_rondb_state *)cat->backend_private;
}

/* Lifecycle slot: the NDB shim handle for RonDB-specific tools. */
static void *catalogue_rondb_backend_handle(const struct mds_catalogue *cat)
{
    struct mds_rondb_state *state = rondb_state(cat);

    return (state != NULL) ? state->handle : NULL;
}

/* This MDS's id, used to tag/partition per-MDS catalogue rows (e.g. the
 * GC queue).  Returns 0 when unavailable, which the backends treat as
 * "unpartitioned" (drain everything). */
static uint32_t rondb_self_mds_id(struct mds_catalogue *cat)
{
    struct mds_rondb_state *state = rondb_state(cat);

    return (state != NULL) ? state->mds_id : 0U;
}
static enum mds_status catalogue_rondb_probe_backend(struct mds_catalogue *cat);

/* Forward declarations for vtables defined at end of file. */
static const struct mds_authority_ops rondb_authority_ops;
static const struct mds_authority_ops rondb_locked_authority_ops;
static const struct mds_coordination_ops rondb_coordination_ops;
static const struct mds_cluster_ops rondb_cluster_ops;

/* Lifecycle slot adapter for the changefeed poller (defined next to
 * catalogue_rondb_poller_start). */
static enum mds_status rondb_image_feed_start(struct mds_catalogue *cat,
                                              struct catalog_image *img,
                                              uint32_t self_mds_id,
                                              uint32_t poll_interval_ms);

static const struct mds_catalogue_ops catalogue_rondb_ops = {
    .close            = catalogue_rondb_close_backend,
    .probe            = catalogue_rondb_probe_backend,
    .bootstrap        = mds_rondb_bootstrap,
    .backend_handle   = catalogue_rondb_backend_handle,
    /* Changefeed poller feeding a catalog_image (image mode). */
    .image_feed_start = rondb_image_feed_start,
    .image_feed_stop  = catalogue_rondb_poller_stop,
};


/**
 * Split one "key = value" config line in place.
 *
 * Trims blanks around the key, leading blanks before the value and the
 * trailing newline.  Comments, blank lines and lines without '=' are
 * skipped.
 *
 * @param line     Mutable line buffer (modified in place).
 * @param key_out  Receives the NUL-terminated key.
 * @param val_out  Receives the NUL-terminated value (may be empty).
 * @return true when *key_out / *val_out are set, false for a skipped line.
 */
static bool rondb_config_split_line(char *line, char **key_out,
                                    char **val_out)
{
    char *s = line;
    char *eq;
    char *val;
    size_t vlen;

    while (*s == ' ' || *s == '\t') {
        s++;
    }
    if (*s == '#' || *s == '\0' || *s == '\n') {
        return false;
    }

    eq = strchr(s, '=');
    if (eq == NULL) {
        return false;
    }
    *eq = '\0';

    {
        char *end = eq - 1;
        while (end > s && (*end == ' ' || *end == '\t')) {
            *end-- = '\0';
        }
    }

    val = eq + 1;
    while (*val == ' ' || *val == '\t') {
        val++;
    }
    vlen = strlen(val);
    if (vlen > 0 && val[vlen - 1] == '\n') {
        val[vlen - 1] = '\0';
    }

    *key_out = s;
    *val_out = val;
    return true;
}

enum mds_status mds_rondb_config_load(const char *path,
                                      struct mds_rondb_config *out)
{
    FILE *fp;
    char line[1024];

    if (path == NULL || out == NULL) {
        return MDS_ERR_INVAL;
    }

    memset(out, 0, sizeof(*out));
    (void)snprintf(out->schema_name, sizeof(out->schema_name), "pnfs_mds");

    fp = fopen(path, "r");
    if (fp == NULL) {
        return MDS_ERR_IO;
    }

    while (fgets(line, sizeof(line), fp) != NULL) {
        char *key;
        char *val;

        if (!rondb_config_split_line(line, &key, &val)) {
            continue;
        }
        if (strcmp(key, "connect_string") == 0) {
            (void)snprintf(out->connect_string,
                           sizeof(out->connect_string), "%s", val);
        } else if (strcmp(key, "schema_name") == 0) {
            (void)snprintf(out->schema_name,
                           sizeof(out->schema_name), "%s", val);
        }
    }

    /* Read-only stream drained to EOF: nothing is buffered for
     * writing, so a failed close cannot lose data. */
    (void)fclose(fp);

    if (out->connect_string[0] == '\0') {
        MDS_LOG_ERROR(LOG_COMP_CAT,
            "RonDB config missing connect_string");
        return MDS_ERR_INVAL;
    }
    if (out->schema_name[0] == '\0') {
        MDS_LOG_ERROR(LOG_COMP_CAT,
            "RonDB config missing schema_name");
        return MDS_ERR_INVAL;
    }

    return MDS_OK;
}

/* Backend-specific config validation belongs to the backend. */
static enum mds_status rondb_open_check_cfg(const struct mds_config *cfg)
{
    if (cfg->catalog_replay_mode == MDS_REPLAY_JOURNAL) {
        MDS_LOG_ERROR(LOG_COMP_CAT,
            "catalogue_backend=rondb with "
            "catalog_replay_mode=journal is not supported until a "
            "RonDB-native replay journal exists");
        return MDS_ERR_INVAL;
    }
    /* The RonDB inode row has no inline payload column, so inline
     * data cannot be served from this store. */
    if (cfg->inline_enabled) {
        MDS_LOG_ERROR(LOG_COMP_CAT,
            "catalogue_backend=rondb requires "
            "inline_enabled=false.");
        return MDS_ERR_INVAL;
    }
    if (cfg->catalogue_backend_conf[0] == '\0') {
        MDS_LOG_ERROR(LOG_COMP_CAT,
            "catalogue_backend=rondb requires "
            "catalogue_backend_conf");
        return MDS_ERR_INVAL;
    }
    return MDS_OK;
}

/* Load the backend config file and connect the NDB connection pool.
 * On failure the caller frees state; a failed connect leaves no
 * usable handle behind, so there is nothing to disconnect. */
static enum mds_status rondb_open_connect(struct mds_rondb_state *state,
                                          const struct mds_config *cfg)
{
    enum mds_status st;
    int pool = (int)cfg->ndb_conn_pool_size;
    int rc;

    st = mds_rondb_config_load(cfg->catalogue_backend_conf, &state->cfg);
    if (st != MDS_OK) {
        return st;
    }

    if (pool <= 0) { pool = 2; }
    rc = rondb_shim_connect_pool(state->cfg.connect_string,
                                 state->cfg.schema_name,
                                 pool,
                                 &state->handle);
    if (rc != 0 || state->handle == NULL) {
        MDS_LOG_ERROR(LOG_COMP_CAT,
            "rondb_shim_connect() failed for schema %s",
            state->cfg.schema_name);
        return MDS_ERR_IO;
    }

    /*
     * Phase 4: propagate the ndb_async_writes feature flag to the
     * shim.  When true this arms the per-connection flush threads
     * and routes single-Commit creates (ns_create and the fused
     * create+layout) through the async batch pipeline; when false
     * (default) no flush threads are started and every write uses
     * the plain synchronous execute() path.
     */
    rondb_shim_set_async_writes(state->handle, cfg->ndb_async_writes);
    MDS_LOG_INFO(LOG_COMP_CAT,
        "RonDB ndb_async_writes=%s (async batch pipeline for "
        "single-commit creates)",
        cfg->ndb_async_writes ? "true" : "false");
    return MDS_OK;
}

/* Phase 9C: resume the changefeed seqno past the persisted counter. */
static void rondb_open_load_delta_seqno(struct mds_rondb_state *state)
{
	uint64_t loaded = 0;

	if (!state->changefeed_enabled || state->handle == NULL) {
		return;
	}
	if (rondb_shim_delta_seqno_load(state->handle, state->mds_id,
					&loaded) == 0 && loaded > 0) {
		/* The counter is only persisted every
		 * DELTA_PERSIST_INTERVAL mutations (and on clean
		 * shutdown), so after a crash up to that many
		 * seqnos beyond the persisted value may already
		 * exist in mds_delta_broadcast.  Skip the whole
		 * window so restarted emission does not collide
		 * with already-used keys. */
		state->delta_seqno = loaded + DELTA_PERSIST_INTERVAL;
	}
}

enum mds_status catalogue_rondb_open(const struct mds_config *cfg,
                                     struct mds_catalogue **out)
{
    struct mds_catalogue *cat;
    struct mds_rondb_state *state;
    enum mds_status st;

    if (cfg == NULL || out == NULL) {
        return MDS_ERR_INVAL;
    }
    st = rondb_open_check_cfg(cfg);
    if (st != MDS_OK) {
        return st;
    }

    state = calloc(1, sizeof(*state));
    cat = calloc(1, sizeof(*cat));
    if (state == NULL || cat == NULL) {
        free(state);
        free(cat);
        return MDS_ERR_NOMEM;
    }

    st = rondb_open_connect(state, cfg);
    if (st != MDS_OK) {
        free(state);
        free(cat);
        return st;
    }

	cat->backend = MDS_BACKEND_RONDB;
	/* One NDB cluster is the single authority for every MDS node, and
	 * it is reachable from every MDS process (registry / heartbeat /
	 * partition rows written by one daemon are seen by the others). */
	cat->caps = MDS_CAT_CAP_SHARED_AUTHORITY | MDS_CAT_CAP_MULTI_PROCESS;
	cat->ops = &catalogue_rondb_ops;
	cat->coord_ops = &rondb_coordination_ops;
	cat->cluster_ops = &rondb_cluster_ops;
	cat->backend_private = state;

	state->wide_units =
		cfg->stripe_unit_max_bytes > MDS_STRIPE_UNIT_MAX_DEFAULT;
	/* Phase 9B: multi-MDS config. */
	state->multi_mds = (cfg->cluster_size > 1);
	state->lock_ttl_ms = 30000; /* 30s default */
	state->mds_id = cfg->self.id;
	/* Stamped by the node_register cluster slot
	 * (rondb_cluster_node_register) on a successful registration;
	 * stays 0 on a single-node daemon that never registers. */
	state->boot_epoch = 0;

	/* Phase 9C: changefeed enabled when multi-MDS + image mode != OFF. */
	state->changefeed_enabled = (state->multi_mds &&
		cfg->catalog_image_mode != MDS_IMAGE_OFF);
	state->delta_seqno = 1;
	state->delta_persist_counter = 0;
	if (pthread_mutex_init(&state->delta_mu, NULL) != 0) {
		rondb_shim_disconnect(state->handle);
		free(state);
		free(cat);
		return MDS_ERR_IO;
	}
	rondb_open_load_delta_seqno(state);

	cat->auth_ops = state->multi_mds
	              ? &rondb_locked_authority_ops
	              : &rondb_authority_ops;


	*out = cat;
	return MDS_OK;
}

static void catalogue_rondb_close_backend(struct mds_catalogue *cat)
{
	struct mds_rondb_state *state;

	if (cat == NULL) {
		return;
	}

	/* Stop the poller before tearing down the handle: the poller
	 * thread dereferences state->handle on every iteration, so
	 * disconnecting/freeing first would be a use-after-free.
	 * poller_stop joins the thread; close_backend is never called
	 * from the poller itself, so this cannot self-deadlock. */
	catalogue_rondb_poller_stop(cat);

	state = cat->backend_private;
	if (state != NULL) {
		if (state->handle != NULL) {
			rondb_shim_disconnect(state->handle);
			state->handle = NULL;
		}
		pthread_mutex_destroy(&state->delta_mu);
		free(state);
		cat->backend_private = NULL;
	}
}

/*
 * Whether this cluster can store stripe units above 4 GiB - 1: the
 * stripe_unit_hi column exists and the version row carries the guard.
 * Checked by the probe when the ceiling is raised, so a head that
 * cannot store what its configuration allows does not start (main.c
 * gives up after the bootstrap/probe retries).
 */
static bool rondb_wide_units_ready(struct mds_rondb_state *state)
{
	uint64_t version = 0;

	if (rondb_shim_stripe_unit_hi_present(state->handle) != 1) {
		return false;
	}
	if (rondb_shim_schema_version_get(state->handle, &version) != 0) {
		return false;
	}
	return version >= RONDB_SCHEMA_VERSION_WIDE_UNIT;
}

static enum mds_status catalogue_rondb_probe_backend(struct mds_catalogue *cat)
{
    struct mds_rondb_state *state = rondb_state(cat);
    uint64_t version = 0;

    if (state == NULL) {
        return MDS_ERR_INVAL;
    }
    if (rondb_shim_probe(state->handle) != 0) {
        return MDS_ERR_IO;
    }
    /* A version row above what this build knows was written by a
     * newer build (the bootstrap refuses it as a downgrade).  The
     * start-up loop in main.c retries the probe after a failed
     * bootstrap and continues once it succeeds, so the probe must
     * fail too, or this build would serve rows it does not fully
     * read; builds before this check log the refusal and continue. */
    if (rondb_shim_schema_version_get(state->handle, &version) == 0 &&
        version > RONDB_SCHEMA_VERSION_WIDE_UNIT) {
        MDS_LOG_ERROR(LOG_COMP_CAT,
            "RonDB schema version %llu is newer than this build (%u): "
            "not serving it", (unsigned long long)version,
            (unsigned)RONDB_SCHEMA_VERSION_WIDE_UNIT);
        return MDS_ERR_NOSUPPORT;
    }
    if (state->wide_units && !rondb_wide_units_ready(state)) {
        MDS_LOG_WARN(LOG_COMP_CAT,
            "stripe_unit_max_bytes is above 2 GiB but this cluster is "
            "not ready to store wide stripe units (see the bootstrap "
            "messages)");
        return MDS_ERR_NOSUPPORT;
    }
    return MDS_OK;
}

/*
 * The fleet gate (stripe_unit_fleet.h): the version row is raised only
 * while every other registered head has published the marker that
 * proves it runs a build with the 64-bit stripe unit.  A build from
 * before the guard would log the refusal and serve a wide file with
 * the low word of its unit; this is the one moment it can be kept
 * from that.  Fails closed on any read failure.
 */
static enum mds_status rondb_wide_units_fleet_gate(struct mds_catalogue *cat,
						   struct mds_rondb_state *state)
{
	struct stripe_unit_fleet_result fleet;
	enum mds_status st;

	st = stripe_unit_fleet_check(cat, state->mds_id, &fleet);
	if (st != MDS_OK) {
		MDS_LOG_ERROR(LOG_COMP_CAT,
			"stripe_unit_max_bytes is above 2 GiB but the node "
			"registry or its markers could not be read (%s): the "
			"schema guard is not raised and this head does not "
			"start", mds_status_str(st));
		return st;
	}
	if (!fleet.all_aware) {
		MDS_LOG_ERROR(LOG_COMP_CAT,
			"stripe_unit_max_bytes is above 2 GiB but head %u (%s, "
			"boot_epoch=%llu, last heartbeat %llu) has not published "
			"the 64-bit stripe-unit marker: it runs a build without "
			"it, or has not started with this release yet.  The "
			"schema guard is not raised and this head does not "
			"start.  Upgrade and restart that head first, remove its "
			"registry row if it is decommissioned, or lower "
			"stripe_unit_max_bytes",
			(unsigned)fleet.blocking_id, fleet.blocking_host,
			(unsigned long long)fleet.blocking_epoch,
			(unsigned long long)fleet.blocking_heartbeat_ns);
		return MDS_ERR_NOSUPPORT;
	}
	MDS_LOG_INFO(LOG_COMP_CAT,
		"stripe_unit_max_bytes is above 2 GiB: %u other registered "
		"head(s) carry the 64-bit stripe-unit marker",
		(unsigned)fleet.checked);
	return MDS_OK;
}

/*
 * Wide-stripe-unit guard (rondb_schema.h, v11): raise the version row
 * once, before the first wide unit can be stored, so a build without the
 * 64-bit stripe unit refuses to start against this cluster from now on.
 * A head that cannot set the guard must not run with the ceiling raised.
 */
static enum mds_status rondb_bootstrap_wide_units_guard(
	struct mds_catalogue *cat, struct mds_rondb_state *state)
{
	uint64_t version = 0;
	enum mds_status st;

	if (rondb_shim_stripe_unit_hi_present(state->handle) != 1) {
		/* The online ALTER was refused (the table predates the
		 * column and has no variable-size part): without the
		 * column no wide unit can be stored, so the guard is not
		 * set and the probe keeps this head from starting. */
		MDS_LOG_ERROR(LOG_COMP_CAT,
			"stripe_unit_max_bytes is above 2 GiB but "
			"mds_stripe_maps has no stripe_unit_hi column: add "
			"it with a copying ALTER through a MySQL server "
			"attached to the cluster (ALTER TABLE "
			"mds_stripe_maps ADD COLUMN stripe_unit_hi INT "
			"UNSIGNED NULL COLUMN_FORMAT DYNAMIC, "
			"ALGORITHM=COPY) or recreate the table with the "
			"heads stopped, then start this head again");
		return MDS_ERR_NOSUPPORT;
	}
	if (rondb_shim_schema_version_get(state->handle, &version) != 0) {
		return MDS_ERR_IO;
	}
	if (version >= RONDB_SCHEMA_VERSION_WIDE_UNIT) {
		return MDS_OK;
	}
	st = rondb_wide_units_fleet_gate(cat, state);
	if (st != MDS_OK) {
		return st;
	}
	if (rondb_shim_schema_version_set(state->handle,
					  RONDB_SCHEMA_VERSION_WIDE_UNIT) != 0) {
		MDS_LOG_ERROR(LOG_COMP_CAT,
			"stripe_unit_max_bytes is above 2 GiB but the RonDB "
			"schema version could not be raised to %u",
			(unsigned)RONDB_SCHEMA_VERSION_WIDE_UNIT);
		return MDS_ERR_IO;
	}
	MDS_LOG_WARN(LOG_COMP_CAT,
		"stripe_unit_max_bytes is above 2 GiB: RonDB schema version "
		"raised %llu -> %u; builds without the 64-bit stripe unit "
		"refuse to start against this cluster from now on (rollback: "
		"mds_backend_probe --wide-units-rollback once no wide file "
		"remains)",
		(unsigned long long)version,
		(unsigned)RONDB_SCHEMA_VERSION_WIDE_UNIT);
	return MDS_OK;
}

enum mds_status mds_rondb_bootstrap(struct mds_catalogue *cat)
{
	struct mds_rondb_state *state = rondb_state(cat);

	if (state == NULL) {
		return MDS_ERR_INVAL;
	}

	/* Bootstrap metadata tables (all 8) + seed rows. */
	if (rondb_shim_bootstrap_metadata(state->handle,
					  state->cfg.schema_name) != 0) {
		return MDS_ERR_IO;
	}

	/* Also bootstrap legacy probe table for backward compat. */
	if (rondb_shim_bootstrap(state->handle,
				 state->cfg.schema_name) != 0) {
		return MDS_ERR_IO;
	}

	if (state->wide_units) {
		return rondb_bootstrap_wide_units_guard(cat, state);
	}
	return MDS_OK;
}

/* Counts the stripe-map headers whose unit does not fit 32 bits. */
static int rondb_wide_unit_count_cb(uint64_t fileid, uint32_t stripe_count,
				    uint64_t stripe_unit, uint32_t mirror_count,
				    const struct mds_ds_map_entry *entries,
				    void *ctx)
{
	uint64_t *count = ctx;

	(void)stripe_count;
	(void)mirror_count;
	(void)entries;
	if (stripe_unit > (uint64_t)UINT32_MAX) {
		(*count)++;
		MDS_LOG_INFO(LOG_COMP_CAT,
			"wide stripe unit still stored: fileid=%llu unit=%llu",
			(unsigned long long)fileid,
			(unsigned long long)stripe_unit);
	}
	return 0;
}

enum mds_status mds_rondb_wide_units_rollback(struct mds_catalogue *cat)
{
	struct mds_rondb_state *state = rondb_state(cat);
	uint64_t wide_count = 0;
	uint64_t version = 0;
	enum mds_status st;

	if (state == NULL) {
		return MDS_ERR_INVAL;
	}
	st = mds_cat_stripe_map_scan(cat, rondb_wide_unit_count_cb, &wide_count);
	if (st != MDS_OK) {
		return st;
	}
	if (wide_count > 0) {
		MDS_LOG_ERROR(LOG_COMP_CAT,
			"wide-units rollback refused: %llu stripe-map header(s) "
			"still carry a unit above 4 GiB - 1; remove those files "
			"with this build first",
			(unsigned long long)wide_count);
		return MDS_ERR_NOTEMPTY;
	}
	if (rondb_shim_schema_version_get(state->handle, &version) != 0) {
		return MDS_ERR_IO;
	}
	if (version != RONDB_SCHEMA_VERSION_WIDE_UNIT) {
		MDS_LOG_INFO(LOG_COMP_CAT,
			"wide-units rollback: schema version is %llu, nothing "
			"to do", (unsigned long long)version);
		return MDS_OK;
	}
	if (rondb_shim_schema_version_set(state->handle,
					  RONDB_SCHEMA_VERSION) != 0) {
		return MDS_ERR_IO;
	}
	MDS_LOG_WARN(LOG_COMP_CAT,
		"wide-units rollback: RonDB schema version set back %u -> %u; "
		"builds without the 64-bit stripe unit may start again",
		(unsigned)RONDB_SCHEMA_VERSION_WIDE_UNIT,
		(unsigned)RONDB_SCHEMA_VERSION);
	return MDS_OK;
}

enum mds_status mds_rondb_cleanup(struct mds_catalogue *cat)
{
	struct mds_rondb_state *state = rondb_state(cat);

	if (state == NULL) {
		return MDS_ERR_INVAL;
	}

	/* Drop metadata tables first, then legacy probe table. */
	(void)rondb_shim_cleanup_metadata(state->handle,
					  state->cfg.schema_name);
	(void)rondb_shim_cleanup(state->handle, state->cfg.schema_name);

	return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Stage C -- Catalogue operations
 *
 * Each function validates inputs, calls the shim, and translates
 * return codes to mds_status.  Inode data is exchanged as 137-byte
 * buffers via rondb_inode_serialize/deserialize.
 * ----------------------------------------------------------------------- */

static void *rondb_handle(const struct mds_catalogue *cat)
{
	struct mds_rondb_state *state = rondb_state(cat);

	return (state != NULL) ? state->handle : NULL;
}

/*
 * Per-thread fileid pool.  Each NFS worker thread maintains its own
 * batch of pre-allocated fileids, eliminating all contention on the
 * create hot path.  Refills hit RonDB only when the local batch is
 * exhausted (~once per 1024 creates per thread).
 */
static _Thread_local uint64_t tl_fileid_base      = 0;
static _Thread_local uint32_t tl_fileid_remaining  = 0;

static enum mds_status catalogue_rondb_alloc_fileid(struct mds_catalogue *cat,
					     uint64_t *fileid)
{
	struct mds_rondb_state *state;

	if (cat == NULL || fileid == NULL ||
	    cat->backend_private == NULL) {
		return MDS_ERR_INVAL;
	}
	state = cat->backend_private;

	/* Thread-local batch exhausted -- refill from RonDB. */
	if (tl_fileid_remaining == 0) {
		uint64_t base = 0;
		uint32_t count = 0;
		int rc;

		rc = rondb_shim_fileid_batch_alloc(
			state->handle, MDS_FILEID_BATCH,
			&base, &count);
		if (rc != 0 || count == 0) {
			return MDS_ERR_IO;
		}
		tl_fileid_base = base;
		tl_fileid_remaining = count;
	}

	*fileid = tl_fileid_base;
	tl_fileid_base++;
	tl_fileid_remaining--;
	return MDS_OK;
}

static enum mds_status catalogue_rondb_ns_getattr(struct mds_catalogue *cat,
					   uint64_t fileid,
					   struct mds_inode *inode)
{
	void *h = rondb_handle(cat);
	uint8_t buf[RONDB_INODE_MAX_SIZE];
	uint32_t outlen = 0;
	uint32_t shard = 0;
	int rc;

	if (h == NULL || inode == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_inode_get(h, fileid, buf, sizeof(buf),
				  &outlen, 0 /* COMMITTED */);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}
	if (rondb_inode_deserialize(buf, outlen, inode, &shard) != 0) {
		return MDS_ERR_IO;
	}

	return MDS_OK;
}

static enum mds_status catalogue_rondb_ns_lookup(struct mds_catalogue *cat,
					  uint64_t parent_fileid,
					  const char *name,
					  struct mds_inode *child)
{
	void *h = rondb_handle(cat);
	uint64_t child_fid = 0;
	uint8_t child_type = 0;
	uint8_t buf[RONDB_INODE_MAX_SIZE];
	uint32_t outlen = 0;
	uint32_t shard = 0;
	int rc;

	if (h == NULL || name == NULL || child == NULL) {
		return MDS_ERR_INVAL;
	}

	/* Fused dirent + inode read in one NDB transaction.
	 * NoCommit after dirent read, Commit with inode read.
	 * Saves one NDB round-trip vs two separate transactions. */
	rc = rondb_shim_ns_lookup(h, parent_fileid, name,
				  &child_fid, &child_type,
				  buf, sizeof(buf), &outlen);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	if (rc == -2) {
		return MDS_ERR_DELAY;
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}
	if (rondb_inode_deserialize(buf, outlen, child, &shard) != 0) {
		return MDS_ERR_IO;
	}

	return MDS_OK;
}

/*
 * Placement popped from the DS prealloc ring for a regular-file create:
 * the 1x1 stripe wire blob ([ds_id u32][fh_len u32][fh bytes]) the shim
 * consumes, the pre-minted fileid (0 = allocate one) and the v8
 * synthetic DS owner carried onto the child inode.  popped == false
 * (all zero) when there was nothing to pop.
 */
struct rondb_create_pop {
	bool     popped;
	/* The slot has a persisted mds_prealloc_pool row, left for the
	 * caller to delete (rondb_create_pop_prealloc's
	 * defer_pool_delete).  False for the ring-empty synchronous
	 * fallback, which allocates its fileid inline and never writes
	 * a pool row. */
	bool     has_pool_row;
	struct mds_ds_map_entry entry;
	uint32_t stripe_unit;       /* ring's configured unit (may be 0) */
	uint64_t fileid;
	uint32_t stripe_count;      /* 1 when popped, else 0 */
	uint32_t stripe_buf_len;
	uint8_t  stripe_buf[8 + MDS_NFS_FH_MAX];
};

/*
 * Pop ONCE and derive every placement input from that one entry.  A
 * peek followed by a separate pop could select different entries under
 * concurrent CREATEs and persist one DS in the stripe map while
 * granting a layout for another.
 *
 * With defer_pool_delete the slot's mds_prealloc_pool row, if it has
 * one (pop->has_pool_row), is left for the caller to delete inside its
 * own create transaction; otherwise ds_prealloc_pop_ex() deletes it
 * here, in a transaction of its own.
 */
static void rondb_create_pop_prealloc(struct ds_prealloc_ctx *prealloc,
				      enum mds_file_type type,
				      bool defer_pool_delete,
				      struct rondb_create_pop *pop)
{
	memset(pop, 0, sizeof(*pop));
	if (type != MDS_FTYPE_REG || prealloc == NULL) {
		return;
	}
	if (ds_prealloc_pop_ex(prealloc, &pop->entry, &pop->stripe_unit,
			       &pop->fileid,
			       defer_pool_delete ? &pop->has_pool_row
						 : NULL) != 0) {
		memset(pop, 0, sizeof(*pop));
		return;
	}
	pop->popped = true;
	/* The FH lives in a MDS_NFS_FH_MAX array; never trust the length
	 * field past it. */
	if (pop->entry.nfs_fh_len > MDS_NFS_FH_MAX) {
		pop->entry.nfs_fh_len = MDS_NFS_FH_MAX;
	}
	fdb_put_u32(pop->stripe_buf, pop->entry.ds_id);
	fdb_put_u32(pop->stripe_buf + 4, pop->entry.nfs_fh_len);
	if (pop->entry.nfs_fh_len > 0) {
		memcpy(pop->stripe_buf + 8, pop->entry.nfs_fh,
		       pop->entry.nfs_fh_len);
	}
	pop->stripe_buf_len = 8 + pop->entry.nfs_fh_len;
	pop->stripe_count = 1;
}

/* Build the child inode of a create; DS_PENDING when the popped stripe
 * carries no FH yet (pre-Phase-12 / proxy-less prealloc). */
static void rondb_create_build_child(struct mds_inode *child,
				     uint64_t fileid, uint64_t parent_fileid,
				     enum mds_file_type type, uint32_t mode,
				     uint64_t uid, uint64_t gid,
				     uint32_t inode_flags,
				     const struct rondb_create_pop *pop)
{
	struct timespec now;

	clock_gettime(CLOCK_REALTIME, &now);
	memset(child, 0, sizeof(*child));
	child->fileid = fileid;
	child->type = type;
	child->mode = mode;
	child->uid = uid;
	child->gid = gid;
	/* Caller-supplied bits (the dynamic striping geometry word) land
	 * in the same create transaction as the inode row. */
	child->flags = inode_flags;
	/* v8 stored synthetic DS owner, carried out of the pop. */
	child->synth_suid = pop->entry.synth_suid;
	child->synth_sgid = pop->entry.synth_sgid;
	child->atime = now;
	child->mtime = now;
	child->ctime = now;
	child->change = 1;
	child->generation = 1;
	child->parent_fileid = parent_fileid;
	child->nlink = (type == MDS_FTYPE_DIR) ? 2 : 1;
	if (pop->stripe_count > 0 && pop->stripe_buf_len <= 8) {
		child->flags |= MDS_IFLAG_DS_PENDING;
	}
	/*
	 * v9: a popped 1x1 entry with a captured handle is persisted
	 * INLINE on the inode row by the shim (rondb_inode_try_inline_stripe,
	 * same rule as here).  Reflect it on the child handed back to the
	 * caller too: op_open seeds the per-compound and global inode caches
	 * with this struct, and a copy without MDS_IFLAG_INLINE_STRIPE made
	 * the next LAYOUTGET miss the inline fast path and, on a still-empty
	 * file, take the placement fallback -- a second object on another DS
	 * plus a stripe-map row that disagrees with the inline entry.
	 */
	if (pop->stripe_count == 1U && pop->entry.ds_id < 65536U &&
	    pop->entry.nfs_fh_len > 0U &&
	    pop->entry.nfs_fh_len <= MDS_NFS_FH_MAX) {
		child->flags |= MDS_IFLAG_INLINE_STRIPE;
		child->stripe_count = 1;
		child->mirror_count = 1;
		child->stripe_unit = 65536U;
		child->inline_ds_id = pop->entry.ds_id;
		child->inline_fh_len = pop->entry.nfs_fh_len;
		memcpy(child->inline_fh, pop->entry.nfs_fh, pop->entry.nfs_fh_len);
	}
}

static enum mds_status catalogue_rondb_ns_create(
	struct mds_catalogue *cat,
	uint64_t parent_fileid,
	const char *name,
	enum mds_file_type type,
	uint32_t mode, uint64_t uid, uint64_t gid,
	uint32_t inode_flags,
	struct ds_prealloc_ctx *prealloc,
	struct mds_inode *out)
{
	void *h = rondb_handle(cat);
	struct mds_inode child;
	struct rondb_create_pop pop;
	uint8_t child_buf[RONDB_INODE_MAX_SIZE];
	uint64_t child_fid;
	int32_t parent_nlink_delta;
	int rc = -1;

	if (h == NULL || name == NULL || out == NULL) {
		return MDS_ERR_INVAL;
	}

	/* Pre-validation of parent type and dirent non-existence is
	 * SKIPPED for performance.  The compound OPEN handler already
	 * validated the parent via compound_inode_get() (cached), and
	 * the T2 rondb_shim_ns_create() returns EXISTS (rc==1) if the
	 * dirent already exists.  This eliminates 2 NDB round trips
	 * from the create hot path.
	 *
	 * Safety: the NDB insertTuple for the dirent is the
	 * authoritative uniqueness check (ConstraintViolation).
	 * Parent type is validated by the NFS protocol layer before
	 * we reach this function. */

	/* Pre-alloc stripe map + fileid for regular files.  The pool row,
	 * if any, is deleted by the pop in its own transaction. */
	rondb_create_pop_prealloc(prealloc, type, false, &pop);

	/* Allocate fileid (skip if pre-allocated from pool). */
	child_fid = pop.fileid;
	if (child_fid == 0) {
		enum mds_status st = catalogue_rondb_alloc_fileid(cat, &child_fid);

		if (st != MDS_OK) {
			return st;
		}
	}

	rondb_create_build_child(&child, child_fid, parent_fileid, type, mode,
				 uid, gid, inode_flags, &pop);
	parent_nlink_delta = (type == MDS_FTYPE_DIR) ? 1 : 0;

	if (rondb_inode_serialize(&child, 0, child_buf,
				  sizeof(child_buf)) < 0) {
		return MDS_ERR_IO;
	}

	/* Atomic create via shim (T2 transaction).
	 * Parent nlink/change/mtime updated atomically at NDB data node
	 * via interpretedUpdateTuple -- immune to read-modify-write race.
	 *
	 * Retry on transient NDB errors (rc == -2): lock contention,
	 * temporary resource exhaustion, node recovery. */
	for (int attempt = 0; attempt < RONDB_TRANSIENT_RETRIES; attempt++) {
		rc = rondb_shim_ns_create(h, parent_fileid, name,
					  child_buf, RONDB_INODE_FIXED_SIZE,
					  parent_nlink_delta,
					  pop.stripe_count > 0
					      ? pop.stripe_buf : NULL,
					  pop.stripe_buf_len,
					  pop.stripe_count);
		if (rc != -2) {
			break; /* Success, EXISTS, or permanent error. */
		}
		rondb_transient_backoff(attempt);
	}
	rondb_transient_note_exhausted(rc);
	if (rc == 1) {
		return MDS_ERR_EXISTS;
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	*out = child;
	catalog_stat_inc(&cat->stats.authority_writes);
	return MDS_OK;
}

/* Tell the caller whether its DS bundle may be reclaimed (NULL-safe). */
static void rondb_set_safe_to_discard(bool *safe_to_discard, bool value)
{
	if (safe_to_discard != NULL) {
		*safe_to_discard = value;
	}
}

/*
 * Serialise wide-stripe entries into the shim's variable-length wire
 * form ([ds_id u32][fh_len u32][fh bytes] per stripe).  *buf_out is
 * heap-allocated (caller frees).  MDS_ERR_INVAL for an oversized entry
 * or a total that does not fit uint32_t, MDS_ERR_NOMEM on allocation
 * failure; nothing is allocated on error.
 */
static enum mds_status rondb_serialize_wide_stripes(
	const struct mds_ds_map_entry *entries, uint32_t stripe_count,
	uint8_t **buf_out, uint32_t *len_out)
{
	size_t stripe_buf_len = 0;
	size_t stripe_offset = 0;
	uint8_t *stripe_buf;

	for (uint32_t stripe_index = 0; stripe_index < stripe_count;
	     stripe_index++) {
		if (entries[stripe_index].nfs_fh_len > MDS_NFS_FH_MAX ||
		    entries[stripe_index].nfs_fh_len >
		    SIZE_MAX - stripe_buf_len - 8U) {
			return MDS_ERR_INVAL;
		}
		stripe_buf_len += 8U + entries[stripe_index].nfs_fh_len;
	}
	if (stripe_buf_len > UINT32_MAX) {
		return MDS_ERR_INVAL;
	}

	stripe_buf = malloc(stripe_buf_len);
	if (stripe_buf == NULL) {
		return MDS_ERR_NOMEM;
	}
	for (uint32_t stripe_index = 0; stripe_index < stripe_count;
	     stripe_index++) {
		const struct mds_ds_map_entry *entry = &entries[stripe_index];

		fdb_put_u32(stripe_buf + stripe_offset, entry->ds_id);
		fdb_put_u32(stripe_buf + stripe_offset + 4U, entry->nfs_fh_len);
		if (entry->nfs_fh_len > 0) {
			memcpy(stripe_buf + stripe_offset + 8U, entry->nfs_fh,
			       entry->nfs_fh_len);
		}
		stripe_offset += 8U + entry->nfs_fh_len;
	}
	*buf_out = stripe_buf;
	*len_out = (uint32_t)stripe_buf_len;
	return MDS_OK;
}

/*
 * Non-success (ConstraintViolation, permanent error, or transient-
 * retry exhaustion, rc).  ns_create_wide commits inode + dirent +
 * parent + stripe map in ONE NDB transaction, but a lost reply after a
 * successful commit is indistinguishable from a real failure here.
 * Resolve with a committed lookup of (parent, name):
 *   dirent -> our child fileid : our txn committed (idempotent success
 *       on a lost-reply retry) -> MDS_OK, do NOT reclaim (LIVE).
 *   dirent -> a different fileid : genuine foreign collision ->
 *       MDS_ERR_EXISTS, reclaim our orphaned DS bundle.
 *   dirent absent + ConstraintViolation : a non-namespace integrity
 *       violation aborted the txn atomically -> MDS_ERR_IO, reclaim.
 *   dirent absent + transient exhaustion, or the lookup itself is
 *       indeterminate -> MDS_ERR_DELAY, do NOT reclaim (commit may have
 *       landed / be in flight).
 */
static enum mds_status rondb_create_wide_resolve_failure(
	struct mds_catalogue *cat, uint64_t parent_fileid, const char *name,
	uint64_t child_fileid, int rc, bool *safe_to_discard)
{
	uint64_t found_fid = 0;
	uint8_t found_type = 0;
	uint8_t lbuf[RONDB_INODE_MAX_SIZE];
	uint32_t lout = 0;
	int lrc;

	lrc = rondb_shim_ns_lookup(rondb_handle(cat), parent_fileid, name,
				   &found_fid, &found_type,
				   lbuf, sizeof(lbuf), &lout);
	if (lrc == 0) {
		if (found_fid == child_fileid) {
			catalog_stat_inc(&cat->stats.authority_writes);
			rondb_set_safe_to_discard(safe_to_discard, false);
			return MDS_OK;
		}
		rondb_set_safe_to_discard(safe_to_discard, true);
		return MDS_ERR_EXISTS;
	}
	if (lrc == 1) {
		if (rc == -2) {
			/* Transient exhaustion; write may still be
			 * resolving.  Do not reclaim. */
			rondb_set_safe_to_discard(safe_to_discard, false);
			return MDS_ERR_DELAY;
		}
		/* Permanent / ConstraintViolation with no published
		 * dirent: txn aborted atomically -> orphaned DS bundle. */
		rondb_set_safe_to_discard(safe_to_discard, true);
		return MDS_ERR_IO;
	}
	/* Lookup itself transient (-2) or errored: indeterminate. */
	rondb_set_safe_to_discard(safe_to_discard, false);
	return MDS_ERR_DELAY;
}

static enum mds_status catalogue_rondb_ns_create_wide(
	struct mds_catalogue *cat,
	uint64_t parent_fileid,
	const char *name,
	const struct mds_inode *child,
	uint32_t stripe_count,
	uint64_t stripe_unit,
	uint32_t mirror_count,
	const struct mds_ds_map_entry *entries,
	bool *safe_to_discard)
{
	void *handle = rondb_handle(cat);
	uint8_t child_buf[RONDB_INODE_MAX_SIZE];
	uint8_t *stripe_buf = NULL;
	uint32_t stripe_buf_len = 0;
	enum mds_status st;
	int rc = -1;

	/* Default: never let the caller reclaim the DS bundle unless we PROVE
	 * the create did not publish a live file at child->fileid. */
	rondb_set_safe_to_discard(safe_to_discard, false);

	if (handle == NULL || name == NULL || child == NULL || entries == NULL ||
	    child->fileid == 0 || child->parent_fileid != parent_fileid ||
	    child->type != MDS_FTYPE_REG || stripe_count == 0 ||
	    stripe_count > MDS_MAX_STRIPES || stripe_unit == 0 ||
	    mirror_count != 1 ||
	    (child->flags & MDS_IFLAG_HPC_CREATE_PENDING) != 0) {
		/* Nothing attempted; any captured DS files are orphaned. */
		rondb_set_safe_to_discard(safe_to_discard, true);
		return MDS_ERR_INVAL;
	}
	if (rondb_inode_serialize(child, 0, child_buf, sizeof(child_buf)) < 0) {
		rondb_set_safe_to_discard(safe_to_discard, true);
		return MDS_ERR_IO;
	}

	st = rondb_serialize_wide_stripes(entries, stripe_count,
					  &stripe_buf, &stripe_buf_len);
	if (st != MDS_OK) {
		/* Nothing attempted (bad entry or no memory). */
		rondb_set_safe_to_discard(safe_to_discard, true);
		return st;
	}

	for (int attempt = 0; attempt < RONDB_TRANSIENT_RETRIES; attempt++) {
		rc = rondb_shim_ns_create_wide(
			handle, parent_fileid, name, child_buf,
			RONDB_INODE_FIXED_SIZE, stripe_count, stripe_unit,
			mirror_count, stripe_buf, stripe_buf_len);
		if (rc != -2) {
			break;
		}
		rondb_transient_backoff(attempt);
	}
	rondb_transient_note_exhausted(rc);
	free(stripe_buf);

	if (rc == 0) {
		/* Committed and live; the DS bundle is now owned by the file. */
		catalog_stat_inc(&cat->stats.authority_writes);
		rondb_set_safe_to_discard(safe_to_discard, false);
		return MDS_OK;
	}
	return rondb_create_wide_resolve_failure(cat, parent_fileid, name,
						 child->fileid, rc,
						 safe_to_discard);
}

static enum mds_status catalogue_rondb_ns_remove_known(struct mds_catalogue *cat,
						uint64_t parent_fileid,
						const char *name,
						const struct mds_inode *child,
						uint32_t stripe_count);

/*
 * Shim verdicts of the remove transaction -> mds_status.
 *
 * 4 / 5 are the data-node snapshot guards: the name no longer resolves
 * to the caller's child (4) or its live nlink contradicts the
 * final/non-final shape the caller derived from its snapshot (5).
 * Nothing was mutated.  Both surface as MDS_ERR_STALE: the caller's
 * final-unlink bookkeeping (GC rows, quota, layout recall) was derived
 * from that same snapshot, so the remove must not silently retarget
 * itself -- the caller re-resolves and decides again.
 */
static enum mds_status rondb_ns_remove_rc_status(int rc)
{
	switch (rc) {
	case 0:
		return MDS_OK;
	case 1:
		/* TOCTOU: concurrent remove beat us; row already gone. */
		return MDS_ERR_NOTFOUND;
	case 3:
		/* Directory target still has entries; decided inside the
		 * removing transaction (C3), nothing was mutated. */
		return MDS_ERR_NOTEMPTY;
	case 4:
	case 5:
		return MDS_ERR_STALE;
	case -2:
		/* Transient NDB contention (lock-wait timeouts) survived
		 * every retry.  Surface as DELAY so the client backs off
		 * and resends the REMOVE instead of failing the unlink
		 * with EIO. */
		return MDS_ERR_DELAY;
	default:
		return MDS_ERR_IO;
	}
}

/* Bound on lookup -> guarded remove rounds in the plain ns_remove: a
 * STALE verdict means a link/unlink/replace of the same name landed
 * between our own lookup and our transaction; re-resolving once or
 * twice covers any realistic race without an unbounded loop. */
#define RONDB_REMOVE_RESOLVE_ATTEMPTS 3

static enum mds_status catalogue_rondb_ns_remove(struct mds_catalogue *cat,
					  uint64_t parent_fileid,
					  const char *name)
{
	void *h = rondb_handle(cat);
	struct mds_inode child_ino;
	uint64_t child_fid = 0;
	uint8_t child_type = 0;
	uint8_t child_buf[RONDB_INODE_MAX_SIZE];
	uint32_t outlen = 0;
	enum mds_status st = MDS_ERR_STALE;
	int rc;

	if (h == NULL || name == NULL) {
		return MDS_ERR_INVAL;
	}

	/* The snapshot is our own and a moment old, so a STALE verdict is
	 * safe to answer by re-resolving and deciding again: there is no
	 * caller-side bookkeeping tied to the previous snapshot. */
	for (int attempt = 0;
	     attempt < RONDB_REMOVE_RESOLVE_ATTEMPTS && st == MDS_ERR_STALE;
	     attempt++) {
		rc = rondb_shim_ns_lookup(h, parent_fileid, name,
					  &child_fid, &child_type,
					  child_buf, sizeof(child_buf),
					  &outlen);
		if (rc == 1) {
			return MDS_ERR_NOTFOUND;
		}
		if (rc == -2) {
			return MDS_ERR_DELAY;
		}
		if (rc != 0) {
			return MDS_ERR_IO;
		}
		if (rondb_inode_deserialize(child_buf, outlen,
					   &child_ino, NULL) != 0) {
			return MDS_ERR_IO;
		}
		st = catalogue_rondb_ns_remove_known(cat, parent_fileid, name,
						     &child_ino, 0);
	}
	/* Still racing after every round: let the client resend. */
	return (st == MDS_ERR_STALE) ? MDS_ERR_DELAY : st;
}

static enum mds_status catalogue_rondb_ns_remove_known(struct mds_catalogue *cat,
						uint64_t parent_fileid,
						const char *name,
						const struct mds_inode *child,
						uint32_t stripe_count)
{
	void *h = rondb_handle(cat);
	struct mds_inode child_ino;
	uint8_t child_buf[RONDB_INODE_MAX_SIZE];
	int delete_child;
	int32_t parent_nlink_delta;
	struct timespec now;
	int rc;

	if (h == NULL || name == NULL || child == NULL) {
		return MDS_ERR_INVAL;
	}

	child_ino = *child;

	/* Prepare updated child inode (nlink decrement). */
	clock_gettime(CLOCK_REALTIME, &now);
	if (child_ino.nlink > 0) {
		child_ino.nlink--;
	}
	child_ino.ctime = now;
	child_ino.change++;
	delete_child = (child_ino.nlink == 0) ? 1 : 0;

	parent_nlink_delta =
		(child_ino.type == MDS_FTYPE_DIR) ? -1 : 0;

	if (rondb_inode_serialize(&child_ino, 0,
				  child_buf, sizeof(child_buf)) < 0) {
		return MDS_ERR_IO;
	}

	for (int attempt = 0; attempt < RONDB_TRANSIENT_RETRIES; attempt++) {
		rc = rondb_shim_ns_remove(h, parent_fileid, name,
					  child_ino.fileid,
					  child_buf, RONDB_INODE_FIXED_SIZE,
					  delete_child,
					  parent_nlink_delta,
					  stripe_count);
		if (rc != -2) { break; }
		rondb_transient_backoff(attempt);
	}
	rondb_transient_note_exhausted(rc);
	if (rc != 0) {
		return rondb_ns_remove_rc_status(rc);
	}

	catalog_stat_inc(&cat->stats.authority_writes);
	return MDS_OK;
}

enum mds_status catalogue_rondb_ns_remove_known_gc(
	struct mds_catalogue *cat,
	uint64_t parent_fileid, const char *name,
	const struct mds_inode *child, uint32_t stripe_count,
	const struct mds_ds_map_entry *gc_entries,
	uint32_t gc_entry_count,
	uint32_t gc_sweep_hint,
	bool *gc_folded)
{
	void *h = rondb_handle(cat);
	struct mds_inode child_ino;
	uint8_t child_buf[RONDB_INODE_MAX_SIZE];
	struct rondb_gc_row *rows;
	int delete_child;
	int32_t parent_nlink_delta;
	struct timespec now;
	int rc;

	if (gc_folded != NULL) {
		*gc_folded = false;
	}
	if (h == NULL || name == NULL || child == NULL ||
	    gc_folded == NULL ||
	    (gc_entry_count > 0 && gc_entries == NULL)) {
		return MDS_ERR_INVAL;
	}

	/* Same nlink/timestamp preparation as the plain known-remove. */
	child_ino = *child;
	clock_gettime(CLOCK_REALTIME, &now);
	if (child_ino.nlink > 0) {
		child_ino.nlink--;
	}
	child_ino.ctime = now;
	child_ino.change++;
	delete_child = (child_ino.nlink == 0) ? 1 : 0;
	parent_nlink_delta =
		(child_ino.type == MDS_FTYPE_DIR) ? -1 : 0;

	/* A fold is only meaningful on a final unlink with DS objects
	 * to reclaim; otherwise the plain known-remove is exactly
	 * equivalent (and skips the row plumbing). */
	if (!delete_child || gc_entry_count == 0) {
		return catalogue_rondb_ns_remove_known(cat, parent_fileid,
						       name, child,
						       stripe_count);
	}

	if (rondb_inode_serialize(&child_ino, 0,
				  child_buf, sizeof(child_buf)) < 0) {
		return MDS_ERR_IO;
	}

	rows = calloc(gc_entry_count, sizeof(*rows));
	if (rows == NULL) {
		return MDS_ERR_NOMEM;
	}
	for (uint32_t i = 0; i < gc_entry_count; i++) {
		uint64_t seq = 0;

		if (rondb_shim_gc_seq_alloc(h, &seq) != 0) {
			/* Seq minting failed (block refill hit the
			 * counter row and errored).  Report NOSUPPORT so
			 * the caller transparently degrades to the legacy
			 * split path -- the remove itself must not fail
			 * because the fold was unavailable. */
			free(rows);
			return MDS_ERR_NOSUPPORT;
		}
		rows[i].gc_seq = seq;
		rows[i].ds_id = gc_entries[i].ds_id;
		rows[i].fh_len =
			(gc_entries[i].nfs_fh_len > MDS_NFS_FH_MAX)
			? MDS_NFS_FH_MAX : gc_entries[i].nfs_fh_len;
		rows[i].nfs_fh = gc_entries[i].nfs_fh;
		rows[i].sweep_hint = gc_sweep_hint;
	}

	for (int attempt = 0; attempt < RONDB_TRANSIENT_RETRIES; attempt++) {
		rc = rondb_shim_ns_remove_gc(h, parent_fileid, name,
					     child_ino.fileid,
					     child_buf,
					     RONDB_INODE_FIXED_SIZE,
					     delete_child,
					     parent_nlink_delta,
					     stripe_count,
					     rows, gc_entry_count,
					     rondb_self_mds_id(cat));
		if (rc != -2) { break; }
		rondb_transient_backoff(attempt);
	}
	rondb_transient_note_exhausted(rc);
	free(rows);
	if (rc != 0) {
		/* Includes the STALE verdicts the header contract promises
		 * (dirent no longer resolves to @child, or its live nlink
		 * says this is not the final link): nothing was committed,
		 * *gc_folded stays false, the caller re-resolves. */
		return rondb_ns_remove_rc_status(rc);
	}

	*gc_folded = true;
	catalog_stat_inc(&cat->stats.authority_writes);
	return MDS_OK;
}

static enum mds_status catalogue_rondb_ns_setattr(struct mds_catalogue *cat,
					   uint64_t fileid,
					   const struct mds_inode *attrs,
					   uint32_t mask)
{
	void *h = rondb_handle(cat);
	uint8_t buf[RONDB_INODE_MAX_SIZE];
	int rc;

	if (h == NULL || attrs == NULL) {
		return MDS_ERR_INVAL;
	}

	/*
	 * Fold the read, merge, and write into a single NDB transaction
	 * via rondb_shim_inode_setattr_rmw.  The shim holds the
	 * exclusive row lock from the read through the update, so the
	 * lost-update window the legacy two-call sequence had between
	 * its committed read and its later locked write is closed; the
	 * caller's masked attributes always merge with the most recent
	 * committed state.  This also saves the startTransaction /
	 * closeTransaction pair the old unlocked read paid for.
	 *
	 * The shim consumes the caller's `attrs` only through the
	 * `mask` bits, exactly as the pre-fold C code did, so semantics
	 * for callers are unchanged.  We serialise `attrs` into a
	 * scratch buffer because the shim's interface is the same byte
	 * format the rest of the codebase uses for inode I/O.
	 */
	if (rondb_inode_serialize(attrs, 0, buf, sizeof(buf)) < 0) {
		return MDS_ERR_IO;
	}
	rc = rondb_shim_inode_setattr_rmw(h, fileid, mask, buf,
					  RONDB_INODE_FIXED_SIZE);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	catalog_stat_inc(&cat->stats.authority_writes);
	return MDS_OK;
}

/**
 * Full inode write -- direct serialize + atomic write.
 *
 * Unlike ns_setattr (read-modify-write with mask), this replaces
 * the entire inode record atomically.  Used by mds_cat_inode_put()
 * for unconditional inode persistence (insert-or-update).
 *
 * Implementation note: routes through rondb_shim_inode_put (writeTuple)
 * rather than rondb_shim_inode_setattr_atomic (exclusive-read +
 * updateTuple).  setattr_atomic returns NOT_FOUND on a fresh inode and
 * therefore cannot be used here -- wide-stripe CREATE persists a brand
 * new inode through this path before any LOOKUP is possible.
 */
static enum mds_status catalogue_rondb_dirent_put(struct mds_catalogue *cat,
					   struct mds_cat_txn *txn,
					   uint64_t parent,
					   const char *name,
					   uint64_t child_fileid,
					   uint8_t child_type)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn; /* RonDB writes are self-contained. */
	if (h == NULL || name == NULL) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_dirent_put(h, parent, name,
				   child_fileid, child_type);
	if (rc != 0) {
		return MDS_ERR_IO;
	}
	catalog_stat_inc(&cat->stats.authority_writes);
	return MDS_OK;
}

static enum mds_status catalogue_rondb_dirent_insert(struct mds_catalogue *cat,
					      struct mds_cat_txn *txn,
					      uint64_t parent,
					      const char *name,
					      uint64_t child_fileid,
					      uint8_t child_type)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn; /* RonDB writes are self-contained. */
	if (h == NULL || name == NULL) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_dirent_insert(h, parent, name,
				      child_fileid, child_type);
	if (rc == 1) {
		return MDS_ERR_EXISTS;
	}
	if (rc == -2) {
		return MDS_ERR_DELAY;
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}
	catalog_stat_inc(&cat->stats.authority_writes);
	return MDS_OK;
}

static enum mds_status catalogue_rondb_dirent_del(struct mds_catalogue *cat,
					   struct mds_cat_txn *txn,
					   uint64_t parent,
					   const char *name)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn; /* RonDB writes are self-contained. */
	if (h == NULL || name == NULL) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_dirent_del(h, parent, name);
	if (rc != 0) {
		return MDS_ERR_IO;
	}
	catalog_stat_inc(&cat->stats.authority_writes);
	return MDS_OK;
}

/**
 * Delete an inode record by fileid (RonDB backend).
 *
 * @param cat    Catalogue handle.
 * @param txn    Unused (RonDB writes are self-contained).
 * @param fileid Inode to delete.
 * @return MDS_OK, MDS_ERR_NOTFOUND, or MDS_ERR_IO.
 */
static enum mds_status catalogue_rondb_inode_del(
	struct mds_catalogue *cat,
	struct mds_cat_txn *txn,
	uint64_t fileid)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn; /* RonDB writes are self-contained. */
	if (h == NULL) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_inode_del(h, fileid);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}
	catalog_stat_inc(&cat->stats.authority_writes);
	return MDS_OK;
}

static enum mds_status catalogue_rondb_inode_put(struct mds_catalogue *cat,
					  struct mds_cat_txn *txn,
					  const struct mds_inode *inode)
{
	void *h = rondb_handle(cat);
	uint8_t buf[RONDB_INODE_MAX_SIZE];
	int rc;

	(void)txn; /* RonDB writes are self-contained. */
	if (h == NULL || inode == NULL) {
		return MDS_ERR_INVAL;
	}

	if (rondb_inode_serialize(inode, 0, buf, sizeof(buf)) < 0) {
		return MDS_ERR_IO;
	}

	/* writeTuple semantics: insert-or-update.  Required for HPC
	 * wide-stripe CREATE which persists a freshly minted inode that
	 * has no prior row in mds_inodes.  Update-only paths (e.g.
	 * rondb_shim_inode_setattr_atomic) cannot be used here -- they
	 * return NOT_FOUND on a brand-new fileid and surface as ENOENT
	 * to the client. */
	rc = rondb_shim_inode_put(h, inode->fileid, buf,
				  RONDB_INODE_FIXED_SIZE);
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	catalog_stat_inc(&cat->stats.authority_writes);
	return MDS_OK;
}

/*
 * Operands of one rename as resolved by the read prologue below.  The
 * destination fields are meaningful only when dst_exists; same_file
 * marks the POSIX no-op where the destination already names the source
 * inode.
 */
struct rondb_rename_plan {
	uint64_t src_fid;
	uint8_t  src_type;
	struct mds_inode sc;
	uint32_t sc_shard;
	int      dst_exists;
	int      same_file;
	uint64_t dst_fid;
	uint8_t  dst_type;
	struct mds_inode dc;
	uint32_t dc_shard;
	int      delete_dst;
};

/* A rename parent must exist and be a directory (validation only). */
static enum mds_status rondb_rename_check_parent(void *h, uint64_t fileid)
{
	struct mds_inode parent;
	uint8_t buf[RONDB_INODE_MAX_SIZE];
	uint32_t outlen = 0;
	int rc;

	rc = rondb_shim_inode_get(h, fileid, buf, sizeof(buf), &outlen, 0);
	if (rc != 0) {
		return (rc == 1) ? MDS_ERR_NOTFOUND : MDS_ERR_IO;
	}
	if (rondb_inode_deserialize(buf, outlen, &parent, NULL) != 0) {
		return MDS_ERR_IO;
	}
	if (parent.type != MDS_FTYPE_DIR) {
		return MDS_ERR_NOTDIR;
	}
	return MDS_OK;
}

/* Read the source dirent and the source child inode. */
static enum mds_status rondb_rename_read_src(void *h, uint64_t src_parent,
					     const char *src_name,
					     struct rondb_rename_plan *p)
{
	uint8_t sc_buf[RONDB_INODE_MAX_SIZE];
	uint32_t outlen = 0;
	int rc;

	/* Read src dirent. */
	rc = rondb_shim_dirent_get(h, src_parent, src_name,
				   &p->src_fid, &p->src_type, 0);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	/* Read src child inode. */
	rc = rondb_shim_inode_get(h, p->src_fid, sc_buf,
				  sizeof(sc_buf), &outlen, 0);
	if (rc != 0) {
		return (rc == 1) ? MDS_ERR_NOTFOUND : MDS_ERR_IO;
	}
	if (rondb_inode_deserialize(sc_buf, outlen, &p->sc, &p->sc_shard) != 0) {
		return MDS_ERR_IO;
	}
	return MDS_OK;
}

/*
 * Check the destination dirent (overwrite case): type compatibility,
 * the same-inode no-op, and the victim's link accounting.  Requires
 * rondb_rename_read_src to have filled p->src_fid / p->sc.
 */
static enum mds_status rondb_rename_read_dst(void *h, uint64_t dst_parent,
					     const char *dst_name,
					     uint32_t rn_flags,
					     struct rondb_rename_plan *p)
{
	uint8_t dc_buf[RONDB_INODE_MAX_SIZE];
	uint32_t outlen = 0;
	int rc;

	rc = rondb_shim_dirent_get(h, dst_parent, dst_name,
				   &p->dst_fid, &p->dst_type, 0);
	if (rc == 1) {
		return MDS_OK;   /* no destination entry */
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	/* Destination exists -- check type compatibility. */
	p->dst_exists = 1;
	if (p->dst_fid == p->src_fid) {
		/* Same file -- no-op. */
		p->same_file = 1;
		return MDS_OK;
	}

	/* Type checks: dir->file = NOTDIR, file->dir = ISDIR. */
	if (p->sc.type == MDS_FTYPE_DIR && p->dst_type != MDS_FTYPE_DIR) {
		return MDS_ERR_NOTDIR;
	}
	if (p->sc.type != MDS_FTYPE_DIR && p->dst_type == MDS_FTYPE_DIR) {
		return MDS_ERR_ISDIR;
	}

	/* Read dst child for nlink update. */
	rc = rondb_shim_inode_get(h, p->dst_fid, dc_buf,
				  sizeof(dc_buf), &outlen, 0);
	if (rc != 0) {
		return (rc == 1) ? MDS_ERR_NOTFOUND : MDS_ERR_IO;
	}
	if (rondb_inode_deserialize(dc_buf, outlen, &p->dc, &p->dc_shard) != 0) {
		return MDS_ERR_IO;
	}

	/* A directory victim has exactly one name: replacing it deletes
	 * it.  Its emptiness is decided by the shim inside the rename
	 * transaction (C3), never by a read here. */
	if (p->dc.type == MDS_FTYPE_DIR) {
		p->delete_dst = 1;
		return MDS_OK;
	}

	if (p->dc.nlink > 0) {
		p->dc.nlink--;
	}
	p->delete_dst = (p->dc.nlink == 0) ? 1 : 0;
	/*
	 * Keep-orphan overwrite (pynfs RNM21 / POSIX unlink-of-
	 * open): when the caller knows live opens reference the
	 * overwritten regular file, keep its inode row in the
	 * SAME rename transaction — nlink 0 + UNLINK_ORPHAN flag
	 * — instead of deleting it.  The row keeps resolving for
	 * the holder's PUTFH+CLOSE; the last CLOSE finalizes
	 * (compound_orphan_finalize).  The ctime/change bump and
	 * serialisation below run because delete_dst is 0.
	 */
	if (p->delete_dst != 0 &&
	    (rn_flags & MDS_CAT_RNF_KEEP_DST_ORPHAN) != 0U &&
	    p->dc.type == MDS_FTYPE_REG) {
		p->dc.flags |= MDS_IFLAG_UNLINK_ORPHAN;
		p->delete_dst = 0;
	}
	return MDS_OK;
}

/*
 * Stamp and serialise the child inodes the shim writes: the source
 * child (parent_fileid rebinds on a cross-directory move) and, when an
 * existing destination survives as a link or an orphan, the victim.
 */
static enum mds_status rondb_rename_serialize_children(
	struct rondb_rename_plan *p, int cross_dir, uint64_t dst_parent,
	uint8_t *sc_buf, size_t sc_cap, uint8_t *dc_buf, size_t dc_cap)
{
	struct timespec now;

	/* Prepare updated child inodes. */
	clock_gettime(CLOCK_REALTIME, &now);

	/* Src child: update parent_fileid if cross-dir. */
	if (cross_dir) {
		p->sc.parent_fileid = dst_parent;
	}
	p->sc.ctime = now;
	p->sc.change++;

	/* Dst child: timestamps if not being deleted. */
	if (p->dst_exists && !p->delete_dst) {
		p->dc.ctime = now;
		p->dc.change++;
	}

	/* Serialize child inodes only (parents updated atomically by shim). */
	if (rondb_inode_serialize(&p->sc, p->sc_shard, sc_buf, sc_cap) < 0) {
		return MDS_ERR_IO;
	}
	if (p->dst_exists && !p->delete_dst &&
	    rondb_inode_serialize(&p->dc, p->dc_shard, dc_buf, dc_cap) < 0) {
		return MDS_ERR_IO;
	}
	return MDS_OK;
}

/*
 * Parent nlink deltas the shim applies atomically.  A directory's
 * ".." link counts on its parent: a directory moving between parents
 * takes one link from the source parent to the destination parent,
 * and a replaced directory's link leaves the destination parent.  On
 * a same-directory rename the shim updates only the source parent
 * row, so the victim's link is charged there.
 */
static void rondb_rename_parent_deltas(const struct rondb_rename_plan *p,
				       int cross_dir,
				       int32_t *sp_nlink_delta,
				       int32_t *dp_nlink_delta)
{
	*sp_nlink_delta = 0;
	*dp_nlink_delta = 0;
	if (cross_dir && p->sc.type == MDS_FTYPE_DIR) {
		*sp_nlink_delta -= 1;
		*dp_nlink_delta += 1;
	}
	if (p->dst_exists && p->dc.type == MDS_FTYPE_DIR) {
		if (cross_dir) {
			*dp_nlink_delta -= 1;
		} else {
			*sp_nlink_delta -= 1;
		}
	}
}

/*
 * One rename attempt: resolve the operands (reads outside the
 * transaction), then hand the plan to the shim's single transaction.
 * Returns MDS_ERR_DELAY when the shim asks for a re-resolve (transient
 * NDB error, or a directory victim that vanished under a concurrent
 * remove); rondb_ns_rename_resolved retries that.
 */
static enum mds_status rondb_ns_rename_attempt(
	struct mds_catalogue *cat,
	uint64_t src_parent,
	const char *src_name,
	uint64_t dst_parent,
	const char *dst_name,
	uint64_t *src_fid_out,
	uint8_t *src_type_out,
	uint32_t rn_flags)
{
	void *h = rondb_handle(cat);
	struct rondb_rename_plan p;
	uint8_t sc_buf[RONDB_INODE_MAX_SIZE], dc_buf[RONDB_INODE_MAX_SIZE];
	int32_t sp_nlink_delta;
	int32_t dp_nlink_delta;
	enum mds_status st;
	int cross_dir;
	int dst_kept;
	int rc;

	if (h == NULL || src_name == NULL || dst_name == NULL) {
		return MDS_ERR_INVAL;
	}

	cross_dir = (src_parent != dst_parent) ? 1 : 0;

	/* Read src parent (validation only: must exist and be a dir). */
	st = rondb_rename_check_parent(h, src_parent);
	if (st != MDS_OK) {
		return st;
	}
	/* Read dst parent (validation only: must exist and be a dir). */
	if (cross_dir) {
		st = rondb_rename_check_parent(h, dst_parent);
		if (st != MDS_OK) {
			return st;
		}
	}

	memset(&p, 0, sizeof(p));
	st = rondb_rename_read_src(h, src_parent, src_name, &p);
	if (st != MDS_OK) {
		return st;
	}
	/* Check dst dirent (overwrite case). */
	st = rondb_rename_read_dst(h, dst_parent, dst_name, rn_flags, &p);
	if (st != MDS_OK) {
		return st;
	}
	if (p.same_file) {
		/* Same file -- no-op. */
		if (src_fid_out != NULL) { *src_fid_out = p.src_fid; }
		if (src_type_out != NULL) { *src_type_out = p.src_type; }
		return MDS_OK;
	}

	rondb_rename_parent_deltas(&p, cross_dir, &sp_nlink_delta,
				   &dp_nlink_delta);

	st = rondb_rename_serialize_children(&p, cross_dir, dst_parent,
					     sc_buf, sizeof(sc_buf),
					     dc_buf, sizeof(dc_buf));
	if (st != MDS_OK) {
		return st;
	}

	/* Atomic rename via shim (T2 transaction).
	 * Parent nlink/change/mtime updated atomically at NDB data node.
	 * dc_buf is only serialised (and only read by the shim) when the
	 * victim survives as a link or an orphan. */
	dst_kept = (p.dst_exists && !p.delete_dst) ? 1 : 0;
	rc = rondb_shim_rename(h, src_parent, src_name,
			       dst_parent, dst_name,
			       sp_nlink_delta, dp_nlink_delta,
			       sc_buf, RONDB_INODE_FIXED_SIZE,
			       p.src_fid, p.src_type,
			       p.dst_exists,
			       dst_kept ? dc_buf : NULL,
			       dst_kept ? RONDB_INODE_FIXED_SIZE : 0,
			       p.dst_fid, p.dc.type, p.delete_dst);
	switch (rc) {
	case 0:
		break;
	case 3:
		return MDS_ERR_NOTEMPTY;
	case 4:
		/* The store refused the plan (its data-node guards saw a
		 * name repointed, a victim replaced or a link count that
		 * moved since the reads above); nothing was mutated.  The
		 * next attempt re-resolves from scratch. */
		return MDS_ERR_STALE;
	case -2:
		return MDS_ERR_DELAY;
	default:
		return MDS_ERR_IO;
	}

	if (src_fid_out != NULL) { *src_fid_out = p.src_fid; }
	if (src_type_out != NULL) { *src_type_out = p.src_type; }
	return MDS_OK;
}

/**
 * Rename implementation.  On success, *src_fid_out / *src_type_out
 * (when non-NULL) receive the renamed child's fileid and type as
 * resolved from the source dirent.  The changefeed wrapper needs them
 * to emit a DIRENT_PUT delta that maps the destination name to the
 * real child instead of fileid 0.
 *
 * A rename over a non-empty directory is MDS_ERR_NOTEMPTY, decided by
 * the shim inside the rename transaction.  Attempts the shim reports
 * as stale (its snapshot guards refused the plan; retried at once with
 * fresh reads) or transient (retried after a backoff) are re-resolved a
 * bounded number of times; exhaustion of either surfaces as
 * MDS_ERR_DELAY so the client backs off and resends the RENAME.
 */
static enum mds_status rondb_ns_rename_resolved(
	struct mds_catalogue *cat,
	uint64_t src_parent,
	const char *src_name,
	uint64_t dst_parent,
	const char *dst_name,
	uint64_t *src_fid_out,
	uint8_t *src_type_out,
	uint32_t rn_flags)
{
	enum mds_status st = MDS_ERR_DELAY;

	for (int attempt = 0; attempt < RONDB_TRANSIENT_RETRIES; attempt++) {
		st = rondb_ns_rename_attempt(cat, src_parent, src_name,
					     dst_parent, dst_name,
					     src_fid_out, src_type_out,
					     rn_flags);
		if (st != MDS_ERR_DELAY && st != MDS_ERR_STALE) {
			break;
		}
		if (st == MDS_ERR_DELAY) {
			rondb_transient_backoff(attempt);
		}
	}
	if (st == MDS_ERR_DELAY || st == MDS_ERR_STALE) {
		rondb_transient_note_exhausted(-2);
		return MDS_ERR_DELAY;
	}
	return st;
}

static enum mds_status catalogue_rondb_ns_rename(
	struct mds_catalogue *cat,
	uint64_t src_parent,
	const char *src_name,
	uint64_t dst_parent,
	const char *dst_name)
{
	return rondb_ns_rename_resolved(cat, src_parent, src_name,
					dst_parent, dst_name, NULL, NULL,
					0U);
}

/* -----------------------------------------------------------------------
 * Readdir -- shim scan adapter
 * ----------------------------------------------------------------------- */

struct rondb_readdir_adapt {
	mds_readdir_cb  cat_cb;
	void           *cat_ctx;
};

static int rondb_readdir_shim_cb(uint64_t child_fid, uint8_t child_type,
				 const char *name, uint32_t name_len,
				 void *arg)
{
	struct rondb_readdir_adapt *a = arg;
	struct mds_cat_dirent ent;

	memset(&ent, 0, sizeof(ent));
	ent.fileid = child_fid;
	/* RonDB cookie = child fileid (see ns_readdir_plus_from in
	 * catalogue_internal.h for the hard-link caveat). */
	ent.cookie = child_fid;
	ent.type = child_type;
	if (name_len > MDS_MAX_NAME) {
		name_len = MDS_MAX_NAME;
	}
	memcpy(ent.name, name, name_len);
	ent.name[name_len] = '\0';

	return a->cat_cb(&ent, a->cat_ctx);
}

static enum mds_status catalogue_rondb_ns_readdir(
	struct mds_catalogue *cat,
	uint64_t parent_fileid,
	const char *start_after,
	uint32_t max_entries,
	mds_readdir_cb cb, void *ctx)
{
	void *h = rondb_handle(cat);
	struct rondb_readdir_adapt adapt;
	int rc;

	if (h == NULL || cb == NULL) {
		return MDS_ERR_INVAL;
	}

	adapt.cat_cb  = cb;
	adapt.cat_ctx = ctx;

	rc = rondb_shim_ns_readdir(h, parent_fileid, start_after,
				   max_entries,
				   rondb_readdir_shim_cb, &adapt);
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	return MDS_OK;
}

static enum mds_status catalogue_rondb_dirent_name_for_child(
	struct mds_catalogue *cat,
	uint64_t parent_fileid,
	uint64_t child_fileid,
	char *name_out,
	size_t name_out_len)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || name_out == NULL || name_out_len == 0) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_dirent_name_for_child(h, parent_fileid,
					      child_fileid,
					      name_out, name_out_len);
	if (rc == 0) {
		return MDS_OK;
	}
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Readdir_plus -- fused shim adapter (single NDB transaction).
 * Delivers dirent + per-entry inode attrs through mds_readdir_plus_cb
 * without issuing a separate ns_getattr per entry.
 * ----------------------------------------------------------------------- */

struct rondb_readdir_plus_adapt {
	mds_readdir_plus_cb  cat_cb;
	void                *cat_ctx;
	enum mds_status      cb_status;
};

static int rondb_readdir_plus_shim_cb(uint64_t child_fid,
				      uint8_t child_type,
				      const char *name,
				      uint32_t name_len,
				      const uint8_t *inode_buf,
				      uint32_t inode_len,
				      int inode_valid,
				      void *arg)
{
	struct rondb_readdir_plus_adapt *a = arg;
	struct mds_cat_dirent ent;
	struct mds_inode inode;
	bool valid = inode_valid != 0;

	memset(&ent, 0, sizeof(ent));
	ent.fileid = child_fid;
	/* RonDB cookie = child fileid; ns_readdir_plus_from resumes over
	 * ix_dirents_parent_child in this same order. */
	ent.cookie = child_fid;
	ent.type = child_type;
	if (name_len > MDS_MAX_NAME) {
		name_len = MDS_MAX_NAME;
	}
	memcpy(ent.name, name, name_len);
	ent.name[name_len] = '\0';

	memset(&inode, 0, sizeof(inode));
	if (valid) {
		if (inode_buf == NULL ||
		    inode_len < RONDB_INODE_FIXED_SIZE ||
		    rondb_inode_deserialize(inode_buf, inode_len,
					    &inode, NULL) != 0) {
			/* Treat a malformed inode buffer as invalid rather
			 * than stopping the whole scan. */
			valid = false;
		}
	}

	return a->cat_cb(&ent, valid ? &inode : NULL, valid, a->cat_ctx);
}

static enum mds_status catalogue_rondb_ns_readdir_plus(
	struct mds_catalogue *cat,
	uint64_t parent_fileid,
	const char *start_after,
	uint32_t max_entries,
	mds_readdir_plus_cb cb, void *ctx)
{
	void *h = rondb_handle(cat);
	struct rondb_readdir_plus_adapt adapt;
	int rc;

	if (h == NULL || cb == NULL) {
		return MDS_ERR_INVAL;
	}

	adapt.cat_cb    = cb;
	adapt.cat_ctx   = ctx;
	adapt.cb_status = MDS_OK;

	rc = rondb_shim_ns_readdir_plus(h, parent_fileid, start_after,
					max_entries,
					rondb_readdir_plus_shim_cb,
					&adapt);
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	return MDS_OK;
}

/* Fused readdir_plus resumed by a child-fileid cursor (ascending
 * fileid order, O(log N + page) on RonDB).  Reuses the same shim
 * adapter as the name-order variant. */
static enum mds_status catalogue_rondb_ns_readdir_plus_from(
	struct mds_catalogue *cat,
	uint64_t parent_fileid,
	uint64_t start_after_fileid,
	uint32_t max_entries,
	mds_readdir_plus_cb cb, void *ctx)
{
	void *h = rondb_handle(cat);
	struct rondb_readdir_plus_adapt adapt;
	int rc;

	if (h == NULL || cb == NULL) {
		return MDS_ERR_INVAL;
	}

	adapt.cat_cb    = cb;
	adapt.cat_ctx   = ctx;
	adapt.cb_status = MDS_OK;

	rc = rondb_shim_ns_readdir_plus_from(h, parent_fileid,
					     start_after_fileid,
					     max_entries,
					     rondb_readdir_plus_shim_cb,
					     &adapt);
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	return MDS_OK;
}

/* -----------------------------------------------------------------------
 * Link -- dirent insert + target nlink bump + parent touch in ONE NDB
 * transaction (rondb_shim_ns_link).  Parent/target validation happens
 * under the shim's row locks, so there is no read outside the
 * transaction and no full-row write of the target.
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_ns_link(
	struct mds_catalogue *cat,
	uint64_t parent_fileid,
	const char *name,
	uint64_t target_fileid)
{
	void *h = rondb_handle(cat);
	int rc = -1;

	if (h == NULL || name == NULL) {
		return MDS_ERR_INVAL;
	}

	for (int attempt = 0; attempt < RONDB_TRANSIENT_RETRIES; attempt++) {
		rc = rondb_shim_ns_link(h, parent_fileid, name, target_fileid);
		if (rc != -2) {
			break;
		}
		rondb_transient_backoff(attempt);
	}
	rondb_transient_note_exhausted(rc);
	switch (rc) {
	case 0:
		catalog_stat_inc(&cat->stats.authority_writes);
		return MDS_OK;
	case 1:
		return MDS_ERR_EXISTS;
	case 2:
		return MDS_ERR_NOTFOUND;
	case 3:
		return MDS_ERR_ISDIR;
	case 4:
		return MDS_ERR_NOTDIR;
	case -2:
		return MDS_ERR_DELAY;
	default:
		return MDS_ERR_IO;
	}
}

/* -----------------------------------------------------------------------
 * nlink_adjust -- standalone atomic shim helper
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_ns_nlink_adjust(
	struct mds_catalogue *cat,
	uint64_t fileid,
	int32_t delta)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_ns_nlink_adjust(h, fileid, delta);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_stripe_map_scan(
	struct mds_catalogue *cat,
	mds_cat_stripe_map_scan_cb cb, void *ctx)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || cb == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_stripe_map_scan(h,
		(rondb_stripe_map_scan_cb)cb, ctx);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/*
 * stripe_map serialization layout (RonDB shim contract).
 *
 * The buffer is a flat array of `stripe_count` RONDB_STRIPE_ENTRY_SIZE
 * records.  mirror_count is stored as a separate scalar in the
 * stripe_map row but the per-mirror DS entries are NOT serialized
 * here -- the buffer length is sized strictly by stripe_count.  This
 * matches today's HPC-Shared usage (mirror_count == 1, enforced by
 * hpc_shared_create_wide_layout's NOSUPPORT guard at
 * src/mds/hpc_shared.c:368) and the pre-HPC legacy 1x1 placement.
 *
 * QA review Blocker 6: future support for mirror_count > 1 wide
 * layouts will need to widen this serialization to
 * stripe_count * mirror_count entries (and corresponding shim
 * changes), or migrate to a row-per-(stripe, mirror) layout.  The
 * mirror_count > 1 NOSUPPORT guard at the helper layer is the only
 * thing keeping this in sync today; do NOT remove the guard until
 * this serialization is widened and tested.
 */

/* -----------------------------------------------------------------------
 * Thread-local stripe-entry scratch buffer.
 *
 * catalogue_rondb_stripe_map_get and catalogue_rondb_layoutget_fused
 * must hand the shim a worst-case serialisation buffer (~136 KiB and
 * ~544 KiB respectively; MDS_MAX_STRIPES [* MDS_MAX_MIRRORS] entries
 * of RONDB_STRIPE_ENTRY_SIZE).  Both sizes exceed glibc's default
 * 128 KiB mmap threshold, so a per-call malloc/free paid an mmap +
 * page-fault + munmap cycle on the LAYOUTGET hot path.  Each worker
 * thread instead keeps ONE grow-once buffer for its lifetime,
 * released by a pthread key destructor at thread exit (keeps
 * valgrind clean for short-lived test threads).
 *
 * Usage contract: the returned buffer stays valid until the SAME
 * thread calls stripe_scratch_get() again, so callers must finish
 * consuming it before returning.  Both call sites deserialize into a
 * separately-allocated result array, satisfying that trivially.
 * ----------------------------------------------------------------------- */
static pthread_key_t  stripe_scratch_key;
static pthread_once_t stripe_scratch_once = PTHREAD_ONCE_INIT;
static __thread uint8_t *stripe_scratch_buf;
static __thread size_t   stripe_scratch_cap;

static void stripe_scratch_dtor(void *p)
{
	free(p);
}

static void stripe_scratch_key_init(void)
{
	(void)pthread_key_create(&stripe_scratch_key, stripe_scratch_dtor);
}

/**
 * Return this thread's scratch buffer, grown to at least @need bytes.
 * NULL on allocation failure (caller maps to MDS_ERR_NOMEM).  If the
 * one-time key creation failed, the buffer still works; only the
 * exit-time cleanup is lost (leak bounded to one buffer per thread).
 */
static uint8_t *stripe_scratch_get(size_t need)
{
	(void)pthread_once(&stripe_scratch_once, stripe_scratch_key_init);
	if (stripe_scratch_cap < need) {
		uint8_t *nb = realloc(stripe_scratch_buf, need);

		if (nb == NULL) {
			return NULL;
		}
		stripe_scratch_buf = nb;
		stripe_scratch_cap = need;
		(void)pthread_setspecific(stripe_scratch_key,
					  stripe_scratch_buf);
	}
	return stripe_scratch_buf;
}

static enum mds_status catalogue_rondb_stripe_map_get(
	struct mds_catalogue *cat, uint64_t fileid,
	uint32_t *stripe_count, uint64_t *stripe_unit,
	uint32_t *mirror_count,
	struct mds_ds_map_entry **entries)
{
	void *h = rondb_handle(cat);
	uint8_t *buf = NULL;
	uint32_t buflen;
	uint32_t outlen = 0;
	uint32_t sc = 0, mc = 0;
	uint64_t su = 0;
	int rc;

	if (h == NULL || stripe_count == NULL || stripe_unit == NULL ||
	    mirror_count == NULL || entries == NULL) {
		return MDS_ERR_INVAL;
	}

	/* Worst-case buffer (MDS_MAX_STRIPES entries) from the
	 * thread-local scratch -- ~136 KiB, previously an mmap-backed
	 * malloc/free per call.  stripe_count entries, NOT
	 * stripe_count * mirror_count -- see the file-level note above
	 * (QA review Blocker 6). */
	buflen = MDS_MAX_STRIPES * RONDB_STRIPE_ENTRY_SIZE;
	buf = stripe_scratch_get(buflen);
	if (buf == NULL) {
		return MDS_ERR_NOMEM;
	}

	rc = rondb_shim_stripe_get(h, fileid, &sc, &su, &mc,
				   buf, buflen, &outlen);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	*stripe_count = sc;
	*stripe_unit  = su;
	*mirror_count = mc;

	if (sc == 0) {
		*entries = NULL;
		return MDS_OK;
	}

	/* Deserialize entries from flat buffer into mds_ds_map_entry array. */
	{
		struct mds_ds_map_entry *ents;
		uint32_t i;

		ents = calloc(sc, sizeof(*ents));
		if (ents == NULL) {
			return MDS_ERR_NOMEM;
		}

		for (i = 0; i < sc; i++) {
			if (rondb_stripe_entry_deserialize(
				buf + ((size_t)i * RONDB_STRIPE_ENTRY_SIZE),
				RONDB_STRIPE_ENTRY_SIZE, &ents[i]) != 0) {
				free(ents);
				return MDS_ERR_IO;
			}
		}

		*entries = ents;
	}

	return MDS_OK;
}

static enum mds_status catalogue_rondb_stripe_map_put(
	struct mds_catalogue *cat, uint64_t fileid,
	uint32_t stripe_count, uint64_t stripe_unit,
	uint32_t mirror_count,
	const struct mds_ds_map_entry *entries)
{
	void *h = rondb_handle(cat);
	uint8_t *buf = NULL;
	uint32_t buflen;
	int rc;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}
	if (stripe_count > 0 && entries == NULL) {
		return MDS_ERR_INVAL;
	}
	if (stripe_count > MDS_MAX_STRIPES) {
		return MDS_ERR_INVAL;
	}

	/* Serialize entries into flat buffer for the shim. */
	buflen = stripe_count * RONDB_STRIPE_ENTRY_SIZE;
	if (buflen > 0) {
		uint32_t i;

		buf = malloc(buflen);
		if (buf == NULL) {
			return MDS_ERR_NOMEM;
		}

		for (i = 0; i < stripe_count; i++) {
			if (rondb_stripe_entry_serialize(
				&entries[i],
				buf + ((size_t)i * RONDB_STRIPE_ENTRY_SIZE),
				RONDB_STRIPE_ENTRY_SIZE) < 0) {
				free(buf);
				return MDS_ERR_IO;
			}
		}
	}

	/* Retry on transient NDB errors (lock contention / deadlock).
	 * Same pattern as catalogue_rondb_ns_create. */
	for (int attempt = 0; attempt < 3; attempt++) {
		rc = rondb_shim_stripe_put(h, fileid, stripe_count,
					   stripe_unit, mirror_count,
					   buf, buflen);
		if (rc != -2) {
			break;
		}
		usleep(500 * (uint32_t)(attempt + 1));
	}
	free(buf);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_stripe_map_del(
	struct mds_catalogue *cat, uint64_t fileid)
{
	void *h = rondb_handle(cat);
	int rc = -1;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	/*
	 * Retry on transient NDB errors (lock contention).  The shim uses
	 * batched PK deletes instead of an exclusive scan.  stripe_map_del
	 * is idempotent; ds_gc may call it after ns_remove already removed
	 * the rows in the same transaction as the namespace delete.
	 *
	 * max_entries 0 = header-driven: the shim reads the stripe_maps
	 * header and deletes exactly stripe_count rows, returning
	 * immediately when no header exists.  Passing MDS_MAX_STRIPES
	 * here queued 1024 blind PK deletes per call (~4 ms each, per
	 * removed file, from both ds_gc and the remove drainer), which
	 * dominated catalogue time under mass delete.
	 */
	for (int attempt = 0; attempt < 3; attempt++) {
		rc = rondb_shim_stripe_del(h, fileid, 0);
		if (rc == 0) {
			break;
		}
		usleep(500 * (uint32_t)(attempt + 1));
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Extended attributes (composite PK: fileid + attr_name)
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_xattr_get(
	struct mds_catalogue *cat, uint64_t fileid, const char *name,
	void **val, uint32_t *vallen)
{
	void *h = rondb_handle(cat);
	uint8_t *buf = NULL;
	uint32_t outlen = 0;
	int rc;

	if (h == NULL || name == NULL || val == NULL || vallen == NULL) {
		return MDS_ERR_INVAL;
	}

	buf = malloc(MDS_XATTR_VAL_MAX);
	if (buf == NULL) {
		return MDS_ERR_NOMEM;
	}

	rc = rondb_shim_xattr_get(h, fileid, name,
				  buf, MDS_XATTR_VAL_MAX, &outlen);
	if (rc == 1) {
		free(buf);
		return MDS_ERR_NOTFOUND;
	}
	if (rc != 0) {
		free(buf);
		return MDS_ERR_IO;
	}

	/* Shrink allocation to actual size. */
	if (outlen < MDS_XATTR_VAL_MAX) {
		uint8_t *trimmed = realloc(buf, outlen > 0 ? outlen : 1);
		if (trimmed != NULL) {
			buf = trimmed;
		}
	}
	*val = buf;
	*vallen = outlen;
	return MDS_OK;
}

/* xattr_put / xattr_del are served by rondb_auth_xattr_put /
 * rondb_auth_xattr_del (Stage 7: xattr row + inode ctime/change touch in
 * one NDB transaction); the plain per-row wrappers were dead code. */

struct rondb_xattr_list_adapter {
	mds_xattr_list_cb cb;
	void             *ctx;
};

static int rondb_xattr_list_trampoline(const char *name, uint32_t name_len,
				       void *arg)
{
	struct rondb_xattr_list_adapter *a = arg;
	return a->cb(name, (size_t)name_len, a->ctx);
}

static enum mds_status catalogue_rondb_xattr_list(
	struct mds_catalogue *cat, uint64_t fileid,
	mds_xattr_list_cb cb, void *ctx)
{
	void *h = rondb_handle(cat);
	struct rondb_xattr_list_adapter adapter;
	int rc;

	if (h == NULL || cb == NULL) {
		return MDS_ERR_INVAL;
	}

	adapter.cb  = cb;
	adapter.ctx = ctx;
	rc = rondb_shim_xattr_list(h, fileid,
				   rondb_xattr_list_trampoline, &adapter);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_xattr_exists(
	struct mds_catalogue *cat, uint64_t fileid, const char *name)
{
	void *h = rondb_handle(cat);
	uint8_t tmp[1];
	uint32_t outlen = 0;
	int rc;

	if (h == NULL || name == NULL) {
		return MDS_ERR_INVAL;
	}

	/* exists = try to read; NOTFOUND means doesn't exist. */
	rc = rondb_shim_xattr_get(h, fileid, name, tmp, 0, &outlen);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * DS registry (typed columns, no blob serialisation)
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_ds_get(
	struct mds_catalogue *cat, uint32_t ds_id,
	struct mds_ds_info *info)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || info == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_ds_registry_get(h, ds_id, info);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_ds_put(
	struct mds_catalogue *cat,
	const struct mds_ds_info *info)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || info == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_ds_registry_put(h, info);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_ds_del(
	struct mds_catalogue *cat, uint32_t ds_id)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_ds_registry_del(h, ds_id);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_ds_list(
	struct mds_catalogue *cat,
	struct mds_ds_info **list, uint32_t *count)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || list == NULL || count == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_ds_registry_list(h, list, count);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Phase 8A C wrappers -- DS provisioning
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_ds_provision_get(
	struct mds_catalogue *cat, uint32_t ds_id,
	uint8_t *secret, uint32_t secret_len, uint64_t *epoch)
{
	void *h = rondb_handle(cat);
	uint32_t outlen = 0;
	int rc;

	if (h == NULL || epoch == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_ds_provision_get(h, ds_id, secret, secret_len,
					 &outlen, epoch);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_ds_provision_put(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint32_t ds_id, const uint8_t *secret,
	uint32_t secret_len, uint64_t epoch)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_ds_provision_put(h, ds_id, secret, secret_len, epoch);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_ds_provision_del(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint32_t ds_id)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_ds_provision_del(h, ds_id);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Phase 8A C wrappers -- Quota
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_quota_rule_get(
	struct mds_catalogue *cat, uint8_t scope_type,
	uint64_t scope_id, struct mds_quota_rule *rule)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || rule == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_quota_rule_get(h, scope_type, scope_id, rule);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_quota_rule_put(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint8_t scope_type, uint64_t scope_id,
	const struct mds_quota_rule *rule)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL || rule == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_quota_rule_put(h, scope_type, scope_id, rule);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_quota_usage_get(
	struct mds_catalogue *cat, uint8_t usage_type,
	uint64_t scope_id, struct mds_quota_usage *usage)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || usage == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_quota_usage_get(h, usage_type, scope_id, usage);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_quota_usage_put(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint8_t usage_type, uint64_t scope_id,
	const struct mds_quota_usage *usage)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL || usage == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_quota_usage_put(h, usage_type, scope_id, usage);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Phase 8A C wrappers -- GC queue
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_gc_enqueue(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t fileid, uint32_t ds_id,
	const uint8_t *nfs_fh, uint32_t fh_len,
	uint32_t sweep_hint)
{
	void *h = rondb_handle(cat);
	uint64_t seq = 0;
	int rc;

	(void)txn;
	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_gc_seq_alloc(h, &seq);
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	rc = rondb_shim_gc_enqueue(h, seq, fileid, ds_id, nfs_fh, fh_len,
				   rondb_self_mds_id(cat), sweep_hint);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_gc_peek(
	struct mds_catalogue *cat, struct mds_gc_entry *entry)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || entry == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_gc_peek(h, entry);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_gc_dequeue(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t gc_seq)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_gc_dequeue(h, gc_seq);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_gc_count(
	struct mds_catalogue *cat, uint32_t *count)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || count == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_gc_count(h, count, rondb_self_mds_id(cat));
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_gc_peek_batch(
	struct mds_catalogue *cat, struct mds_gc_entry *entries,
	uint32_t cap, uint32_t *n_out)
{
	void *h = rondb_handle(cat);
	int rc;

	if (n_out != NULL) {
		*n_out = 0;
	}
	if (h == NULL || entries == NULL || cap == 0 || n_out == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_gc_peek_batch(h, entries, cap, n_out,
				      rondb_self_mds_id(cat));
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* Backend client-side counters: 1:1 copy from the NDB API per-object
 * statistics summed by the shim.  Zero hot-path cost -- the client
 * library maintains the counters on every operation anyway. */
static enum mds_status catalogue_rondb_backend_client_stats(
	struct mds_catalogue *cat,
	struct mds_cat_backend_client_stats *out)
{
	void *h = rondb_handle(cat);
	struct rondb_client_stats cs;

	if (h == NULL || out == NULL) {
		return MDS_ERR_INVAL;
	}
	if (rondb_shim_client_stats(h, &cs) != 0) {
		return MDS_ERR_IO;
	}
	out->exec_waits     = cs.exec_waits;
	out->scan_waits     = cs.scan_waits;
	out->meta_waits     = cs.meta_waits;
	out->wait_nanos     = cs.wait_nanos;
	out->bytes_sent     = cs.bytes_sent;
	out->bytes_recvd    = cs.bytes_recvd;
	out->txn_started    = cs.txn_started;
	out->txn_committed  = cs.txn_committed;
	out->txn_aborted    = cs.txn_aborted;
	out->txn_closed     = cs.txn_closed;
	out->pk_ops         = cs.pk_ops;
	out->uk_ops         = cs.uk_ops;
	out->table_scans    = cs.table_scans;
	out->range_scans    = cs.range_scans;
	out->read_rows      = cs.read_rows;
	out->client_objects = cs.client_objects;
	return MDS_OK;
}

/* -----------------------------------------------------------------------
 * DS prealloc pool wrappers
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_prealloc_pool_insert(
	struct mds_catalogue *cat, uint64_t fileid, uint32_t ds_id,
	const uint8_t *nfs_fh, uint32_t fh_len, uint32_t owner_mds_id,
	uint32_t stripe_unit)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_prealloc_pool_insert(h, fileid, ds_id, nfs_fh,
					     fh_len, owner_mds_id, stripe_unit);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_prealloc_pool_delete(
	struct mds_catalogue *cat, uint64_t fileid)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_prealloc_pool_delete(h, fileid);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_prealloc_pool_scan(
	struct mds_catalogue *cat, uint32_t owner_mds_id,
	struct mds_prealloc_pool_row **rows_out, uint32_t *n_out)
{
	void *h = rondb_handle(cat);
	int rc;

	if (n_out != NULL) {
		*n_out = 0;
	}
	if (rows_out != NULL) {
		*rows_out = NULL;
	}
	if (h == NULL || rows_out == NULL || n_out == NULL) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_prealloc_pool_scan(h, owner_mds_id, rows_out, n_out);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* The GC sequence number is allocated first; if the reclaim transaction
 * then finds the pool row gone, that number is simply never used. */
static enum mds_status catalogue_rondb_prealloc_pool_reclaim(
	struct mds_catalogue *cat, uint64_t fileid, uint32_t ds_id,
	const uint8_t *nfs_fh, uint32_t fh_len, uint32_t sweep_hint)
{
	void *h = rondb_handle(cat);
	uint64_t seq = 0;
	int rc;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}
	if (rondb_shim_gc_seq_alloc(h, &seq) != 0) {
		return MDS_ERR_IO;
	}
	rc = rondb_shim_prealloc_pool_reclaim(h, seq, fileid, ds_id, nfs_fh,
					      fh_len, rondb_self_mds_id(cat),
					      sweep_hint);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_ns_fileids_exist(
	struct mds_catalogue *cat, const uint64_t *fileids, uint32_t count,
	uint8_t *exists_out)
{
	void *h = rondb_handle(cat);

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}
	return (rondb_shim_inodes_exist(h, fileids, count, exists_out) == 0)
		? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Phase 8A C wrappers -- Inline data via xattr table
 *
 * Symlink targets and other small metadata blobs are stored in the
 * mds_xattrs table under a reserved key that cannot collide with
 * user-visible xattrs (NFS user xattrs are prefixed "user.").
 * This avoids adding a separate inline_data table to the RonDB schema.
 * ----------------------------------------------------------------------- */

/** Reserved xattr key for inline data (symlink targets). */
#define RONDB_INLINE_XATTR_KEY  "__inline_data"

static enum mds_status catalogue_rondb_inline_get(
	struct mds_catalogue *cat, uint64_t fileid,
	void *buf, uint32_t buflen, uint32_t *outlen)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || buf == NULL || outlen == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_xattr_get(h, fileid, RONDB_INLINE_XATTR_KEY,
				  buf, buflen, outlen);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_inline_put(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t fileid, const void *buf, uint32_t len)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_xattr_put(h, fileid, RONDB_INLINE_XATTR_KEY,
				  buf, len);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_inline_del(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t fileid)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_xattr_del(h, fileid, RONDB_INLINE_XATTR_KEY);
	/* Ignore NOTFOUND -- deleting non-existent inline data is fine. */
	if (rc == 1) {
		return MDS_OK;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Phase 8A C wrappers -- Shared 2PC journal (coordination ops)
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_journal_put(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	const struct mds_coord_journal_record *record)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL || record == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_journal_put(h, record);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_journal_get(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t txn_id, uint8_t role,
	struct mds_coord_journal_record *record)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL || record == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_journal_get(h, txn_id, role, record);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_journal_del(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t txn_id, uint8_t role)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_journal_del(h, txn_id, role);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_journal_scan(
	struct mds_catalogue *cat,
	mds_coord_journal_scan_cb cb, void *ctx)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || cb == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_journal_scan(h, cb, ctx);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Phase 8A C wrappers -- Layout state (coordination ops)
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_layout_grant(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t clientid, uint64_t fileid, uint32_t iomode,
	uint64_t offset, uint64_t length,
	const struct nfs4_stateid *stateid,
	const uint32_t *ds_ids, uint32_t ds_count)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL || stateid == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_layout_state_put(h, stateid->other,
					 clientid, fileid,
					 iomode, offset, length,
					 stateid->seqid,
					 ds_ids, ds_count);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* Renewal union-put: keeps the persisted row a superset of every
 * range granted under the stateid (recall-coverage invariant).  See
 * rondb_shim_layout_state_union_put for the transaction shape. */
static enum mds_status catalogue_rondb_layout_grant_union(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t clientid, uint64_t fileid, uint32_t iomode,
	uint64_t offset, uint64_t length,
	const struct nfs4_stateid *stateid,
	const uint32_t *ds_ids, uint32_t ds_count)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL || stateid == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_layout_state_union_put(h, stateid->other,
					       clientid, fileid,
					       iomode, offset, length,
					       stateid->seqid,
					       ds_ids, ds_count);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/**
 * Phase 2: Fused stripe_get + layout_grant in one NDB txn.
 * Saves 1 NDB round-trip compared to separate calls.
 *
 * Coordination vtable slot (layoutget_fused); reached only through
 * mds_coord_layoutget_fused().
 */
static enum mds_status catalogue_rondb_layoutget_fused(
	struct mds_catalogue *cat, uint64_t fileid,
	uint32_t *stripe_count, uint64_t *stripe_unit,
	uint32_t *mirror_count, struct mds_ds_map_entry **entries,
	const struct nfs4_stateid *stateid,
	uint64_t clientid, uint32_t iomode, uint64_t offset,
	uint64_t length, uint32_t mds_id)
{
	void *h = rondb_handle(cat);
	/* Phase 2 of the QA plan -- heap-back the stripe entry buffer.
	 * The legacy stack array `uint8_t buf[MDS_MAX_LAYOUT_DS *
	 * RONDB_STRIPE_ENTRY_SIZE]` only provisioned 16 entries; for a
	 * 1024-stripe HPC layout the shim could not return the full map.
	 * Worst case is MDS_MAX_STRIPES * MDS_MAX_MIRRORS *
	 * RONDB_STRIPE_ENTRY_SIZE bytes (~544 KiB), served from the
	 * thread-local scratch (see stripe_scratch_get) -- previously a
	 * per-call mmap-backed malloc/free on the LAYOUTGET hot path.
	 * Allocation failure surfaces as MDS_ERR_NOMEM. */
	uint8_t *buf = NULL;
	size_t buf_cap = (size_t)MDS_MAX_STRIPES *
			 (size_t)MDS_MAX_MIRRORS *
			 RONDB_STRIPE_ENTRY_SIZE;
	uint32_t outlen = 0;
	uint32_t sc, mc, i, total;
	uint64_t su;
	int rc;

	if (h == NULL || stateid == NULL || stripe_count == NULL ||
	    stripe_unit == NULL || mirror_count == NULL ||
	    entries == NULL) {
		return MDS_ERR_INVAL;
	}

	buf = stripe_scratch_get(buf_cap);
	if (buf == NULL) {
		return MDS_ERR_NOMEM;
	}

	/* Retry up to 3 times on transient NDB errors (lock contention,
	 * temporary resource exhaustion from concurrent multi-MDS ops). */
	for (int attempt = 0; attempt < 3; attempt++) {
		rc = rondb_shim_stripe_get_and_layout_grant(
			h, fileid, &sc, &su, &mc, buf, (uint32_t)buf_cap, &outlen,
			stateid->other, clientid, iomode, offset, length,
			stateid->seqid, mds_id);
		if (rc != -2) {
			break;
		}
		usleep(500 * (uint32_t)(attempt + 1));
	}
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	if (rc == -2) {
		return MDS_ERR_DELAY; /* caller falls back to non-fused path */
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	*stripe_count = sc;
	*stripe_unit  = su;
	*mirror_count = mc;

	total = sc * mc;
	if (total == 0) {
		*entries = NULL;
		return MDS_OK;
	}

	*entries = calloc(total, sizeof(struct mds_ds_map_entry));
	if (*entries == NULL) {
		return MDS_ERR_NOMEM;
	}

	for (i = 0; i < total && i * RONDB_STRIPE_ENTRY_SIZE < outlen; i++) {
		if (rondb_stripe_entry_deserialize(
			    buf + ((size_t)i * RONDB_STRIPE_ENTRY_SIZE),
			    RONDB_STRIPE_ENTRY_SIZE,
			    &(*entries)[i]) != 0) {
			free(*entries);
			*entries = NULL;
			return MDS_ERR_IO;
		}
	}

	return MDS_OK;
}

/* Every fused-create out-param starts in its documented "nothing
 * happened" state so callers never read stale data. */
static void rondb_create_wl_reset_outputs(
	bool *layout_ok, struct mds_ds_map_entry *layout_entry_out,
	uint64_t *layout_pop_stripe_unit_out)
{
	if (layout_ok != NULL) {
		*layout_ok = false;
	}
	if (layout_entry_out != NULL) {
		memset(layout_entry_out, 0, sizeof(*layout_entry_out));
	}
	if (layout_pop_stripe_unit_out != NULL) {
		*layout_pop_stripe_unit_out = 0;
	}
}

/*
 * Placement derived from the ONE popped entry: the layout DS, the
 * stripe unit persisted with the 1x1 map, and the caller-facing
 * placement outputs.
 *
 * Persist the ring's configured unit, not the 65536 fallback: the
 * durable stripe-map header must match the popped entry's geometry.
 * (The fallback previously applied unconditionally -- a latent header
 * mismatch whenever stripe_unit_bytes != 64 KiB.)
 *
 * Surface the popped entry to the caller so a follow-up LAYOUTGET in
 * the same compound can skip stripe_map_get's NDB read.  Only
 * meaningful when an FH was captured by ds_prealloc_pop --
 * pre-Phase-12 / proxy-less paths leave nfs_fh_len at zero and the
 * caller falls back to the legacy DS_PENDING flow.
 */
static void rondb_create_wl_apply_pop(
	const struct rondb_create_pop *pop,
	uint32_t *layout_ds_id, uint32_t *layout_ds_count,
	uint32_t *create_stripe_unit,
	struct mds_ds_map_entry *layout_entry_out,
	uint64_t *layout_pop_stripe_unit_out)
{
	if (!pop->popped) {
		return;
	}
	*layout_ds_id = pop->entry.ds_id;
	*layout_ds_count = 1;
	*create_stripe_unit =
		(pop->stripe_unit != 0U) ? pop->stripe_unit : 65536U;
	if (layout_entry_out != NULL) {
		*layout_entry_out = pop->entry;
	}
	/* Pop-once indicator + authoritative unit for the caller's
	 * stripe cache (always nonzero on pop). */
	if (layout_pop_stripe_unit_out != NULL) {
		*layout_pop_stripe_unit_out = *create_stripe_unit;
	}
}

/**
 * Phase 3: ns_create with layout pre-grant (single NDB transaction).
 *
 * Uses rondb_shim_ns_create_with_layout which embeds CREATE +
 * stripe + layout_state + layout indexes all in one NDB transaction
 * (NoCommit flush + Commit = 2 NDB internal RTs, but 1 user-visible
 * wall-clock NDB transaction).  LAYOUTGET becomes 0 NDB RTs.
 *
 * Authority vtable slot (ns_create_with_layout); reached only through
 * mds_cat_ns_create_with_layout().
 */
static enum mds_status catalogue_rondb_ns_create_with_layout(
	struct mds_catalogue *cat,
	uint64_t parent_fileid,
	const char *name,
	enum mds_file_type type,
	uint32_t mode, uint64_t uid, uint64_t gid,
	uint32_t inode_flags,
	struct ds_prealloc_ctx *prealloc,
	struct mds_inode *out,
	uint64_t layout_clientid, uint32_t layout_iomode,
	uint64_t layout_offset, uint64_t layout_length,
	const struct nfs4_stateid *layout_stateid,
	uint32_t layout_mds_id,
	bool *layout_ok,
	struct mds_ds_map_entry *layout_entry_out,
	uint64_t *layout_pop_stripe_unit_out)
{
	void *h = rondb_handle(cat);
	struct mds_inode child;
	struct rondb_create_pop pop;
	uint8_t child_buf[RONDB_INODE_MAX_SIZE];
	int32_t parent_nlink_delta;
	uint32_t layout_ds_id = 0;
	uint32_t layout_ds_count = 0;
	/* Stripe unit persisted with the 1x1 map.  Defaults to the
	 * historical 65536 and is replaced by the popped prealloc
	 * entry's configured unit, so the durable header matches the
	 * ring's (config-derived) geometry. */
	uint32_t create_stripe_unit = 65536;
	uint64_t child_fid;
	int rc = -1;

	rondb_create_wl_reset_outputs(layout_ok, layout_entry_out,
				      layout_pop_stripe_unit_out);
	if (h == NULL || name == NULL || out == NULL) {
		return MDS_ERR_INVAL;
	}

	/*
	 * Pop FIRST and derive every placement input (layout DS id,
	 * stripe blob, fileid, synth owner) from the ONE popped entry.
	 * The previous peek-then-pop pair made two independent placement
	 * picks: with empty prealloc rings both calls fall back to the
	 * placement policy and can select DIFFERENT DSes, and the fused
	 * transaction then commits a split-brain file (layout row pinned
	 * to one DS, stripe map to another).  Every small-file create
	 * from a client that fuses OPEN+LAYOUTGET then reads back EIO
	 * because the fused map never becomes FH-ready on the layout DS.
	 * One pop, one placement decision, used everywhere below.
	 *
	 * The slot's pool row, if any, is left for the fused shim below
	 * to delete inside the create commit.
	 */
	rondb_create_pop_prealloc(prealloc, type, true, &pop);
	rondb_create_wl_apply_pop(&pop, &layout_ds_id, &layout_ds_count,
				  &create_stripe_unit, layout_entry_out,
				  layout_pop_stripe_unit_out);

	/* Allocate fileid (skip if pre-allocated from pool). */
	child_fid = pop.fileid;
	if (child_fid == 0) {
		enum mds_status st = catalogue_rondb_alloc_fileid(cat, &child_fid);

		if (st != MDS_OK) {
			return st;
		}
	}

	/* Build child inode (DS_PENDING only when the stripe has no
	 * pre-captured FH). */
	rondb_create_build_child(&child, child_fid, parent_fileid, type, mode,
				 uid, gid, inode_flags, &pop);
	parent_nlink_delta = (type == MDS_FTYPE_DIR) ? 1 : 0;

	if (rondb_inode_serialize(&child, 0, child_buf,
				  sizeof(child_buf)) < 0) {
		return MDS_ERR_IO;
	}

	/* Single fused NDB transaction: create + stripe + layout. */
	for (int attempt = 0; attempt < RONDB_TRANSIENT_RETRIES; attempt++) {
		rc = rondb_shim_ns_create_with_layout(
			h, parent_fileid, name,
			child_buf, RONDB_INODE_FIXED_SIZE,
			parent_nlink_delta,
			pop.stripe_count > 0 ? pop.stripe_buf : NULL,
			pop.stripe_buf_len, pop.stripe_count,
			create_stripe_unit, 1,
			layout_clientid, layout_iomode,
			layout_offset, layout_length,
			layout_stateid ? layout_stateid->other : NULL,
			layout_stateid ? layout_stateid->seqid : 0,
			layout_ds_count > 0 ? &layout_ds_id : NULL,
			layout_ds_count, layout_mds_id,
			/* Delete the pre-alloc pool row in this same
			 * commit.  It is keyed by the fileid the popped
			 * slot carried, which is also child_fid.  0 tells
			 * the shim to skip the delete: no slot was popped,
			 * or it came from the synchronous fallback, which
			 * never persisted a row. */
			pop.has_pool_row ? pop.fileid : 0);
		if (rc != -2) {
			break;
		}
		rondb_transient_backoff(attempt);
	}
	rondb_transient_note_exhausted(rc);
	if (rc == 1) {
		return MDS_ERR_EXISTS;
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	*out = child;
	if (layout_ok != NULL && layout_clientid != 0) {
		*layout_ok = true;
	}
	catalog_stat_inc(&cat->stats.authority_writes);
	return MDS_OK;
}

static enum mds_status catalogue_rondb_layout_return(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	const uint8_t stateid_other[12],
	uint64_t clientid, uint64_t fileid,
	const uint32_t *ds_ids, uint32_t ds_count)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL || stateid_other == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_layout_state_del(h, stateid_other,
					 clientid, fileid,
					 ds_ids, ds_count);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_layout_get_by_stateid(
	struct mds_catalogue *cat,
	const uint8_t stateid_other[12],
	uint64_t *clientid, uint64_t *fileid,
	uint32_t *iomode, uint64_t *offset,
	uint64_t *length, uint32_t *seqid)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || stateid_other == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_layout_get_by_stateid(h, stateid_other,
					      clientid, fileid,
					      iomode, offset,
					      length, seqid);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_layout_scan_for_file(
	struct mds_catalogue *cat, uint64_t fileid, bool *has_layout)
{
	void *h = rondb_handle(cat);
	int found = 0;
	int rc;

	if (h == NULL || has_layout == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_layout_scan_for_file(h, fileid, &found);
	if (rc != 0) {
		return MDS_ERR_IO;
	}
	*has_layout = (found != 0);
	return MDS_OK;
}

static enum mds_status catalogue_rondb_layout_del_all_for_client(
	struct mds_catalogue *cat, uint64_t clientid)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_layout_del_all_for_client(h, clientid);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Phase 8A+ C wrappers -- ds_layout_idx_scan, layout_iter_file
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_ds_layout_idx_scan(
	struct mds_catalogue *cat, uint32_t ds_id,
	mds_coord_ds_layout_cb cb, void *ctx)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || cb == NULL) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_ds_layout_idx_scan(h, ds_id, cb, ctx);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/**
 * Adapter: the RonDB shim callback delivers raw stateid_other + seqid;
 * construct a transient nfs4_stateid for the coordination-layer callback.
 */
struct rondb_layout_iter_adapt {
	mds_coord_layout_file_iter_cb cb;
	void *ctx;
};

static int rondb_layout_iter_adapt_cb(uint64_t clientid,
				      const uint8_t *stateid_other,
				      uint32_t seqid, uint32_t iomode,
				      void *arg)
{
	struct rondb_layout_iter_adapt *a = arg;
	struct nfs4_stateid sid;

	memset(&sid, 0, sizeof(sid));
	memcpy(sid.other, stateid_other, 12);
	sid.seqid = seqid;
	return a->cb(clientid, &sid, iomode, a->ctx);
}

static enum mds_status catalogue_rondb_layout_iter_file(
	struct mds_catalogue *cat, uint64_t fileid,
	mds_coord_layout_file_iter_cb cb, void *ctx)
{
	void *h = rondb_handle(cat);
	struct rondb_layout_iter_adapt adapt;
	int rc;

	if (h == NULL || cb == NULL) {
		return MDS_ERR_INVAL;
	}
	adapt.cb = cb;
	adapt.ctx = ctx;
	rc = rondb_shim_layout_iter_file(h, fileid,
					 rondb_layout_iter_adapt_cb,
					 &adapt);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Phase 8A C wrappers -- Client recovery (coordination ops)
 *
 * A recovery row is owned by the MDS whose handle wrote it: session.c
 * persists it on CREATE_SESSION through the serving MDS's own catalogue
 * handle (directly or via its commit queue), so the owner is this
 * backend's identity.  recovery_list(owner) returns that owner's rows
 * (plus unassigned owner-0 legacy rows, never another owner's);
 * failover_promote lists the dead partner's rows and a restarted MDS
 * lists its own.  state->boot_epoch is stamped as the owner epoch; it
 * is 0 until the node_register cluster slot records the daemon's epoch
 * on this handle.
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_recovery_put(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t clientid, const uint8_t *co_ownerid,
	uint32_t co_ownerid_len, const uint8_t verifier[8])
{
	struct mds_rondb_state *state = rondb_state(cat);
	int rc;

	(void)txn;
	if (state == NULL || state->handle == NULL || verifier == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_recovery_put(state->handle, clientid, co_ownerid,
				     co_ownerid_len, verifier,
				     state->mds_id, state->boot_epoch);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_recovery_del(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t clientid)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_recovery_del(h, clientid);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_recovery_get(
	struct mds_catalogue *cat, uint64_t clientid,
	uint8_t *co_ownerid, uint32_t *co_ownerid_len,
	uint8_t verifier[8])
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || co_ownerid_len == NULL || verifier == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_recovery_get(h, clientid, co_ownerid,
				     co_ownerid_len, verifier);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Phase 8B -- Vtable wrappers matching authority_ops signature conventions
 *
 * The authority_ops vtable passes struct mds_cat_txn *txn as an extra
 * parameter.  For the RonDB backend each operation is self-contained
 * (atomicity via NDB transaction), so txn is unused.
 * ----------------------------------------------------------------------- */

static enum mds_status rondb_auth_ns_create(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t parent, const char *name, enum mds_file_type type,
	uint32_t mode, uint64_t uid, uint64_t gid, uint32_t inode_flags,
	struct ds_prealloc_ctx *prealloc, struct mds_inode *out)
{
	(void)txn;
	return catalogue_rondb_ns_create(cat, parent, name, type,
					mode, uid, gid, inode_flags,
					prealloc, out);
}

static enum mds_status rondb_auth_ns_create_wide(
	struct mds_catalogue *cat,
	uint64_t parent,
	const char *name,
	const struct mds_inode *child,
	uint32_t stripe_count,
	uint64_t stripe_unit,
	uint32_t mirror_count,
	const struct mds_ds_map_entry *entries,
	bool *safe_to_discard)
{
	return catalogue_rondb_ns_create_wide(
		cat, parent, name, child, stripe_count, stripe_unit,
		mirror_count, entries, safe_to_discard);
}

static enum mds_status rondb_auth_ns_remove(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t parent, const char *name)
{
	(void)txn;
	return catalogue_rondb_ns_remove(cat, parent, name);
}

static enum mds_status rondb_auth_ns_remove_known(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t parent, const char *name,
	const struct mds_inode *child, uint32_t stripe_count)
{
	(void)txn;
	return catalogue_rondb_ns_remove_known(cat, parent, name, child,
					       stripe_count);
}

static enum mds_status rondb_auth_ns_remove_known_gc(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t parent, const char *name,
	const struct mds_inode *child, uint32_t stripe_count,
	const struct mds_ds_map_entry *gc_entries,
	uint32_t gc_entry_count, uint32_t gc_sweep_hint,
	bool *gc_folded)
{
	(void)txn;
	return catalogue_rondb_ns_remove_known_gc(cat, parent, name, child,
						  stripe_count, gc_entries,
						  gc_entry_count,
						  gc_sweep_hint, gc_folded);
}


/* parent_touch flush: one interpreted update on the parent inode row
 * (change += delta, mtime/ctime = stamp).  rc==1 (row gone: the
 * directory was already removed) counts as success so the aggregator
 * drops the delta; failures return IO and the aggregator retries on
 * its next tick. */
static enum mds_status catalogue_rondb_remove_pending_enqueue(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t dir_fileid, const char *name,
	uint64_t child_fileid, uint64_t child_generation,
	uint64_t *seq_out)
{
	void *h = rondb_handle(cat);
	uint64_t seq = 0;
	uint64_t now_ns = 0;
	struct timespec ts;
	int rc;

	(void)txn;
	if (h == NULL || name == NULL || seq_out == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_remove_pending_seq_alloc(h, &seq);
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	if (clock_gettime(CLOCK_REALTIME, &ts) == 0) {
		now_ns = (uint64_t)ts.tv_sec * 1000000000ULL +
			 (uint64_t)ts.tv_nsec;
	}

	rc = rondb_shim_remove_pending_enqueue(h, seq, dir_fileid, name,
					       child_fileid,
					       child_generation, now_ns);
	if (rc != 0) {
		return MDS_ERR_IO;
	}
	*seq_out = seq;
	return MDS_OK;
}

static enum mds_status catalogue_rondb_remove_pending_enqueue_unlink(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t dir_fileid, const char *name,
	uint64_t child_fileid, uint64_t child_generation,
	uint64_t *seq_out)
{
	void *h = rondb_handle(cat);
	uint64_t seq = 0;
	uint64_t now_ns = 0;
	struct timespec ts;
	int rc;

	(void)txn;
	if (h == NULL || name == NULL || seq_out == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_remove_pending_seq_alloc(h, &seq);
	if (rc != 0) {
		return MDS_ERR_IO;
	}

	if (clock_gettime(CLOCK_REALTIME, &ts) == 0) {
		now_ns = (uint64_t)ts.tv_sec * 1000000000ULL +
			 (uint64_t)ts.tv_nsec;
	}

	rc = rondb_shim_remove_pending_enqueue_unlink(h, seq, dir_fileid,
						      name,
					       child_fileid,
					       child_generation, now_ns);
	if (rc == 1) {
		return MDS_ERR_STALE; /* guard mismatch: sync fallback */
	}
	if (rc != 0) {
		return MDS_ERR_IO;
	}
	*seq_out = seq;
	return MDS_OK;
}

static enum mds_status catalogue_rondb_remove_pending_peek_batch(
	struct mds_catalogue *cat, uint64_t now_ns,
	struct mds_remove_pending_entry *entries,
	uint32_t cap, uint32_t *n_out)
{
	void *h = rondb_handle(cat);
	int rc;

	if (n_out != NULL) {
		*n_out = 0;
	}
	if (h == NULL || entries == NULL || cap == 0 || n_out == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_remove_pending_peek_batch(h, now_ns, entries,
						  cap, n_out);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_remove_pending_claim(
	struct mds_catalogue *cat, uint64_t remove_seq,
	uint32_t mds_id, uint64_t boot_epoch,
	uint64_t now_ns, uint64_t claim_ttl_ns)
{
	void *h = rondb_handle(cat);
	uint64_t expires_ns;
	int rc;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	expires_ns = now_ns + claim_ttl_ns;

	rc = rondb_shim_remove_pending_claim(h, remove_seq, mds_id,
					     boot_epoch, now_ns, expires_ns);
	if (rc == 1) {
		return MDS_ERR_NOTFOUND;
	}
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_remove_pending_complete(
	struct mds_catalogue *cat, uint64_t remove_seq)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_remove_pending_complete(h, remove_seq);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_remove_pending_bump_retry(
	struct mds_catalogue *cat, uint64_t remove_seq)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_remove_pending_bump_retry(h, remove_seq);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_remove_pending_count(
	struct mds_catalogue *cat, uint32_t *count)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || count == NULL) {
		return MDS_ERR_INVAL;
	}

	rc = rondb_shim_remove_pending_count(h, count);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_remove_pending_scan_all(
	struct mds_catalogue *cat,
	mds_cat_remove_pending_scan_cb cb, void *ctx)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || cb == NULL) {
		return MDS_ERR_INVAL;
	}

	/* The shim callback signature matches the dispatch callback
	 * byte-for-byte (const entry pointer + ctx), so pass through. */
	rc = rondb_shim_remove_pending_scan_all(h, cb, ctx);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status rondb_auth_ns_parent_touch(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t fileid, uint64_t change_delta, struct timespec stamp)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL || change_delta == 0) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_ns_parent_touch(h, fileid, change_delta,
					(int64_t)stamp.tv_sec,
					(uint32_t)stamp.tv_nsec);
	if (rc == 1 || rc == 0) {
		return MDS_OK;
	}
	return MDS_ERR_IO;
}

static enum mds_status rondb_auth_ns_rename(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t src_parent, const char *src_name,
	uint64_t dst_parent, const char *dst_name)
{
	(void)txn;
	return catalogue_rondb_ns_rename(cat, src_parent, src_name,
					dst_parent, dst_name);
}

/* Flags-aware rename for the single-MDS (unlocked) vtable. */
static enum mds_status rondb_auth_ns_rename_flags(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t src_parent, const char *src_name,
	uint64_t dst_parent, const char *dst_name,
	uint32_t ns_flags)
{
	(void)txn;
	return rondb_ns_rename_resolved(cat, src_parent, src_name,
					dst_parent, dst_name, NULL, NULL,
					ns_flags);
}

static enum mds_status rondb_auth_ns_link(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t parent, const char *name, uint64_t target)
{
	(void)txn;
	return catalogue_rondb_ns_link(cat, parent, name, target);
}

static enum mds_status rondb_auth_ns_setattr(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t fileid, const struct mds_inode *attrs, uint32_t mask)
{
	(void)txn;
	return catalogue_rondb_ns_setattr(cat, fileid, attrs, mask);
}

static enum mds_status rondb_auth_ns_readdir(
	struct mds_catalogue *cat, uint64_t parent,
	const char *start_after, uint32_t max_entries,
	struct mds_cat_txn *txn,
	mds_readdir_cb cb, void *ctx)
{
	(void)txn;
	return catalogue_rondb_ns_readdir(cat, parent, start_after,
					 max_entries, cb, ctx);
}

static enum mds_status rondb_auth_dirent_name_for_child(
	struct mds_catalogue *cat, uint64_t parent,
	uint64_t child_fileid, char *name_out, size_t name_out_len)
{
	return catalogue_rondb_dirent_name_for_child(cat, parent,
						     child_fileid,
						     name_out, name_out_len);
}

static enum mds_status rondb_auth_ns_readdir_plus(
	struct mds_catalogue *cat, uint64_t parent,
	const char *start_after, uint32_t max_entries,
	struct mds_cat_txn *txn,
	mds_readdir_plus_cb cb, void *ctx)
{
	(void)txn;
	return catalogue_rondb_ns_readdir_plus(cat, parent, start_after,
					       max_entries, cb, ctx);
}

static enum mds_status rondb_auth_ns_readdir_plus_from(
	struct mds_catalogue *cat, uint64_t parent,
	uint64_t start_after_fileid, uint32_t max_entries,
	struct mds_cat_txn *txn,
	mds_readdir_plus_cb cb, void *ctx)
{
	(void)txn;
	return catalogue_rondb_ns_readdir_plus_from(cat, parent,
						    start_after_fileid,
						    max_entries, cb, ctx);
}

static enum mds_status rondb_auth_alloc_fileid(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t *fileid)
{
	(void)txn;
	return catalogue_rondb_alloc_fileid(cat, fileid);
}

static enum mds_status rondb_auth_stripe_map_put(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t fileid, uint32_t sc, uint64_t su,
	uint32_t mc, const struct mds_ds_map_entry *entries)
{
	(void)txn;
	return catalogue_rondb_stripe_map_put(cat, fileid, sc, su,
					     mc, entries);
}

static enum mds_status rondb_auth_stripe_map_del(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t fileid)
{
	(void)txn;
	return catalogue_rondb_stripe_map_del(cat, fileid);
}

static enum mds_status rondb_auth_xattr_put(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t fileid, const char *name,
	const void *val, uint32_t vallen)
{
	void *h = rondb_handle(cat);
	(void)txn;
	if (h == NULL || name == NULL) {
		return MDS_ERR_INVAL;
	}
	/* Stage 7: atomic xattr + inode ctime/change touch. */
	int rc = rondb_shim_xattr_put_atomic(h, fileid, name, val, vallen);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/*
 * Guarded insert-if-absent: one NDB transaction (inode row LM_Read +
 * xattr insertTuple) in the shim.  Shim verdicts: 0 inserted, 1 the row
 * exists, 2 guard failed / inode missing, -2 transient (the commit may
 * have landed: INDOUBT, the caller re-sends the identical row), -1 I/O.
 */
static enum mds_status rondb_auth_xattr_insert_if_absent(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t fileid, const char *name,
	const void *val, uint32_t vallen,
	const struct mds_xattr_guard *guard)
{
	void *h = rondb_handle(cat);
	int rc;

	(void)txn;
	if (h == NULL || name == NULL || guard == NULL ||
	    (vallen > 0 && val == NULL)) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_xattr_insert_guarded(h, fileid, name, val, vallen,
					     guard->required_type,
					     guard->required_flags,
					     guard->forbidden_flags);
	switch (rc) {
	case 0:
		catalog_stat_inc(&cat->stats.authority_writes);
		return MDS_OK;
	case 1:
		return MDS_ERR_EXISTS;
	case 2:
		return MDS_ERR_STALE;
	case -2:
		return MDS_ERR_INDOUBT;
	default:
		return MDS_ERR_IO;
	}
}

static enum mds_status rondb_auth_xattr_del(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint64_t fileid, const char *name)
{
	void *h = rondb_handle(cat);
	(void)txn;
	if (h == NULL || name == NULL) {
		return MDS_ERR_INVAL;
	}
	/* Stage 7: atomic xattr + inode ctime/change touch. */
	int rc = rondb_shim_xattr_del_atomic(h, fileid, name);
	if (rc == 1) { return MDS_ERR_NOTFOUND; }
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status rondb_auth_ds_put(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	const struct mds_ds_info *info)
{
	(void)txn;
	return catalogue_rondb_ds_put(cat, info);
}

static enum mds_status rondb_auth_ds_del(
	struct mds_catalogue *cat, struct mds_cat_txn *txn,
	uint32_t ds_id)
{
	(void)txn;
	return catalogue_rondb_ds_del(cat, ds_id);
}

/* -----------------------------------------------------------------------
 * Phase 9B -- Lock-aware namespace mutation wrappers
 *
 * Each wrapper: build lock entries -> sort -> acquire in order ->
 * call underlying mutation -> release in reverse order.
 * On contention (acquire returns 1), return MDS_ERR_DELAY.
 * ----------------------------------------------------------------------- */

/** Acquire a single lock.  Returns MDS_OK, MDS_ERR_DELAY, or MDS_ERR_IO. */
static enum mds_status rondb_lock_one(
    void *h, const struct mds_rondb_state *st,
    const struct rondb_lock_entry *le, uint8_t mode)
{
    int rc = rondb_shim_lock_acquire(
        h, le->partition_hint, le->resource_class,
        le->key, (uint32_t)le->key_len, mode,
        st->mds_id, st->boot_epoch, st->boot_epoch,
        st->lock_ttl_ms);
    if (rc == 1) { return MDS_ERR_DELAY; }
    return rc == 0 ? MDS_OK : MDS_ERR_IO;
}

/** Release a single lock (best-effort; failure logged by shim). */
static void rondb_unlock_one(
    void *h, const struct mds_rondb_state *st,
    const struct rondb_lock_entry *le)
{
    (void)rondb_shim_lock_release(
        h, le->resource_class,
        le->key, (uint32_t)le->key_len,
        st->mds_id, st->boot_epoch);
}

/** Acquire N locks in order; on failure, release already-held locks. */
static enum mds_status rondb_lock_set(
    void *h, const struct mds_rondb_state *st,
    struct rondb_lock_entry *locks, int count, uint8_t mode)
{
    int i;

    /* Sort into canonical acquisition order. */
    for (int a = 0; a < count - 1; a++) {
        for (int b = a + 1; b < count; b++) {
            if (rondb_lock_order_cmp(&locks[a], &locks[b]) > 0) {
                struct rondb_lock_entry tmp = locks[a];
                locks[a] = locks[b];
                locks[b] = tmp;
            }
        }
    }

    for (i = 0; i < count; i++) {
        enum mds_status st2 = rondb_lock_one(h, st, &locks[i], mode);
        if (st2 != MDS_OK) {
            /* Release locks acquired so far, in reverse. */
            for (int j = i - 1; j >= 0; j--) {
                rondb_unlock_one(h, st, &locks[j]);
            }
            return st2;
        }
    }
    return MDS_OK;
}

/** Release N locks in reverse order. */
static void rondb_unlock_set(
    void *h, const struct mds_rondb_state *st,
    const struct rondb_lock_entry *locks, int count)
{
    for (int i = count - 1; i >= 0; i--) {
        rondb_unlock_one(h, st, &locks[i]);
    }
}

/* -----------------------------------------------------------------------
 * Phase 9C -- Delta emission helper
 *
 * Called by each locked mutation wrapper after a successful mutation.
 * Builds a delta record and inserts it into mds_delta_broadcast.
 * Returns 0 on success, -1 on failure.  When changefeed is enabled,
 * a failed delta insert means the mutation must be reported as failed
 * to the caller -- otherwise authority and image diverge permanently.
 * ----------------------------------------------------------------------- */

static int rondb_emit_delta(
    struct mds_rondb_state *st, void *h,
    uint8_t delta_type, const void *payload, uint32_t payload_len)
{
    struct timespec ts;
    uint64_t now_ns;
    uint64_t persist_seqno = 0;
    int rc = -1;

    if (!st->changefeed_enabled) { return 0; }

    clock_gettime(CLOCK_REALTIME, &ts);
    now_ns = (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;

    /* delta_seqno / delta_persist_counter are shared by every mutating
     * thread; serialise allocation + insert so two threads can never
     * claim the same seqno. */
    pthread_mutex_lock(&st->delta_mu);
    for (int attempt = 0; attempt < 128; attempt++) {
        st->delta_seqno++;
        rc = rondb_shim_delta_insert(
            h, st->mds_id, st->delta_seqno, st->boot_epoch,
            delta_type, payload, payload_len, now_ns);
        if (rc != 1) {
            break;
        }
        /* rc == 1: duplicate key.  A stale post-crash seqno collided
         * with a row from the previous incarnation; keep bumping so
         * the delta is emitted instead of silently dropped. */
    }
    if (rc != 0) {
        MDS_LOG_ERROR(LOG_COMP_CAT,
            "delta_insert failed for seqno=%llu type=%u rc=%d -- "
            "mutation will be reported as failed",
            (unsigned long long)st->delta_seqno, (unsigned)delta_type,
            rc);
        if (rc < 0) {
            /* Insert failed outright; the seqno was not consumed in
             * the table, so it is safe to reuse.  Duplicate-key
             * seqnos (rc == 1) stay consumed. */
            st->delta_seqno--;
        }
        pthread_mutex_unlock(&st->delta_mu);
        return -1;
    }

    /* Persist seqno counter periodically.  The save itself runs
     * outside the mutex: the startup load adds a
     * DELTA_PERSIST_INTERVAL safety margin, so persisting a slightly
     * stale value is harmless. */
    st->delta_persist_counter++;
    if (st->delta_persist_counter >= DELTA_PERSIST_INTERVAL) {
        persist_seqno = st->delta_seqno;
        st->delta_persist_counter = 0;
    }
    pthread_mutex_unlock(&st->delta_mu);

    if (persist_seqno != 0) {
        (void)rondb_shim_delta_seqno_save(h, st->mds_id, persist_seqno);
    }
    return 0;
}

/* --- Locked RENAME: TOPOLOGY + PARENT_NAME(src) + PARENT_NAME(dst) --- */

/*
 * Cross-MDS RENAME serialises on a single TOPOLOGY lock.  Prior
 * revisions also acquired PARENT_NAME(src) + PARENT_NAME(dst), but
 * those finer-grained locks were redundant: no other mutation path
 * (ns_create / ns_remove / ns_link / ns_setattr) acquires
 * PARENT_NAME, so the only writers they guarded against were other
 * renames, and the TOPOLOGY lock already serialises every rename
 * globally.  Dropping them eliminates 4 NDB round-trips per rename
 * (2 acquires + 2 releases) and keeps the correctness proof intact.
 *
 * NDB row locks on the dirent, child inode, and parent inode rows
 * acquired inside catalogue_rondb_ns_rename still protect against
 * concurrent non-rename mutations of the same rows.
 */
static enum mds_status rondb_locked_ns_rename_flags(
    struct mds_catalogue *cat, struct mds_cat_txn *txn,
    uint64_t src_parent, const char *src_name,
    uint64_t dst_parent, const char *dst_name,
    uint32_t ns_flags)
{
    struct mds_rondb_state *st = rondb_state(cat);
    void *h = rondb_handle(cat);
    struct rondb_lock_entry lock;
    enum mds_status rc;
    uint64_t child_fid = 0;
    uint8_t child_type = 0;

    (void)txn; /* RonDB writes are self-contained. */
    if (st == NULL || h == NULL ||
        src_name == NULL || dst_name == NULL) {
        return MDS_ERR_INVAL;
    }

    /* TOPOLOGY (global singleton): serialises all cross-MDS
     * renames while the multi-read prologue of
     * catalogue_rondb_ns_rename runs.  See comment above. */
    lock.resource_class = RONDB_LOCK_CLASS_TOPOLOGY;
    lock.key_len = rondb_lock_res_topology(
        lock.key, sizeof(lock.key), &lock.partition_hint);
    if (lock.key_len <= 0) { return MDS_ERR_INVAL; }

    rc = rondb_lock_set(h, st, &lock, 1, RONDB_LOCK_MODE_EXCLUSIVE);
    if (rc != MDS_OK) { return rc; }

    rc = rondb_ns_rename_resolved(cat, src_parent, src_name,
                                  dst_parent, dst_name,
                                  &child_fid, &child_type, ns_flags);
    if (rc == MDS_OK && st->changefeed_enabled) {
        /* Emit DIRENT_DELETE(src) + DIRENT_PUT(dst) carrying the
         * child fileid/type resolved by the rename prologue.
         * Emitting fileid 0 here would make peer images map the
         * renamed name to fileid 0. */
        size_t snlen = strlen(src_name);
        uint8_t sbuf[17 + MDS_MAX_NAME];
        fdb_put_u64(sbuf, src_parent);
        fdb_put_u64(sbuf + 8, child_fid);
        sbuf[16] = child_type;
        memcpy(sbuf + 17, src_name, snlen);
        if (rondb_emit_delta(st, h, CAT_DELTA_DIRENT_DELETE,
                             sbuf, (uint32_t)(17 + snlen)) != 0) {
            rc = MDS_ERR_IO;
        }

        if (rc == MDS_OK) {
            size_t dnlen = strlen(dst_name);
            uint8_t dbuf[17 + MDS_MAX_NAME];
            fdb_put_u64(dbuf, dst_parent);
            fdb_put_u64(dbuf + 8, child_fid);
            dbuf[16] = child_type;
            memcpy(dbuf + 17, dst_name, dnlen);
            if (rondb_emit_delta(st, h, CAT_DELTA_DIRENT_PUT,
                                 dbuf, (uint32_t)(17 + dnlen)) != 0) {
                rc = MDS_ERR_IO;
            }
        }
    }
    rondb_unlock_set(h, st, &lock, 1);
    return rc;
}

/* Legacy (flag-less) locked rename — vtable ns_rename slot. */
static enum mds_status rondb_locked_ns_rename(
    struct mds_catalogue *cat, struct mds_cat_txn *txn,
    uint64_t src_parent, const char *src_name,
    uint64_t dst_parent, const char *dst_name)
{
    return rondb_locked_ns_rename_flags(cat, txn, src_parent, src_name,
                                        dst_parent, dst_name, 0U);
}

/* -----------------------------------------------------------------------
 * Phase 9C -- Background delta broadcast poller thread
 *
 * Polls mds_delta_broadcast for foreign MDS streams and applies
 * INODE_UPSERT/DELETE + DIRENT_PUT/DELETE to the local catalog_image.
 * ----------------------------------------------------------------------- */

#define POLLER_MAX_FOREIGN 16
#define POLLER_BATCH       100
#define POLLER_TRIM_SEC    60

struct poller_apply_ctx {
    struct catalog_image *img;
    uint32_t              stream_id;
    uint64_t              max_applied;
};

static int poller_delta_cb(uint64_t seqno, uint64_t boot_epoch,
                           uint8_t delta_type,
                           const void *payload, uint32_t payload_len,
                           uint64_t timestamp_ns, void *ctx)
{
    struct poller_apply_ctx *pa = ctx;
    struct catalog_delta_record rec;

    (void)boot_epoch;
    (void)timestamp_ns;

    memset(&rec, 0, sizeof(rec));
    rec.type = delta_type;
    rec.stream_id = pa->stream_id;
    rec.seqno = seqno;
    rec.timestamp_ns = timestamp_ns;
    rec.payload_len = payload_len;
    rec.payload = payload;

    (void)catalog_image_apply(pa->img, &rec);
    if (seqno > pa->max_applied) {
        pa->max_applied = seqno;
    }
    return 0;
}

struct foreign_node {
    uint32_t mds_id;
    uint64_t boot_epoch;
    uint64_t last_applied;
};

/* Discovery scan state: the foreign nodes found so far. */
struct foreign_discover {
    struct foreign_node *nodes;
    uint32_t count;
    uint32_t self_id;
};

static int collect_foreign_cb(uint32_t mds_id, uint64_t boot_epoch,
                              uint64_t last_heartbeat_ns, void *ctx)
{
    struct foreign_discover *state = ctx;

    (void)last_heartbeat_ns;
    if (mds_id == state->self_id) { return 0; }
    if (state->count >= POLLER_MAX_FOREIGN) { return 0; }

    state->nodes[state->count].mds_id = mds_id;
    state->nodes[state->count].boot_epoch = boot_epoch;
    state->nodes[state->count].last_applied = 0;
    state->count++;
    return 0;
}

/* Discover foreign MDS IDs from the node registry, keeping the
 * last_applied cursor of every stream that is still present. */
static void poller_discover_foreign(struct mds_rondb_state *st,
                                    struct foreign_node *foreign,
                                    uint32_t *foreign_count)
{
    struct foreign_discover dc = { .nodes = foreign, .count = 0,
                                   .self_id = st->poller_self_mds_id };
    /* Preserve existing last_applied values. */
    struct foreign_node old[POLLER_MAX_FOREIGN];
    uint32_t old_count = *foreign_count;

    memcpy(old, foreign, old_count * sizeof(old[0]));

    (void)rondb_shim_mds_scan_stale(st->handle, UINT64_MAX,
                                    collect_foreign_cb, &dc);
    *foreign_count = dc.count;

    /* Restore last_applied for known MDS IDs. */
    for (uint32_t i = 0; i < *foreign_count; i++) {
        for (uint32_t j = 0; j < old_count; j++) {
            if (foreign[i].mds_id == old[j].mds_id) {
                foreign[i].last_applied = old[j].last_applied;
                break;
            }
        }
    }
}

/* Poll each foreign stream and apply its deltas to the image. */
static void poller_poll_streams(struct mds_rondb_state *st,
                                struct foreign_node *foreign,
                                uint32_t foreign_count)
{
    for (uint32_t i = 0; i < foreign_count; i++) {
        struct poller_apply_ctx pa = {
            .img = st->poller_image,
            .stream_id = foreign[i].mds_id,
            .max_applied = foreign[i].last_applied,
        };
        (void)rondb_shim_delta_poll(
            st->handle, foreign[i].mds_id,
            foreign[i].last_applied, POLLER_BATCH,
            poller_delta_cb, &pa);
        if (pa.max_applied > foreign[i].last_applied) {
            foreign[i].last_applied = pa.max_applied;
        }
    }
}

/* Trim every stream up to the smallest applied seqno. */
static void poller_trim_streams(struct mds_rondb_state *st,
                                const struct foreign_node *foreign,
                                uint32_t foreign_count)
{
    uint64_t min_applied = UINT64_MAX;

    for (uint32_t i = 0; i < foreign_count; i++) {
        if (foreign[i].last_applied < min_applied) {
            min_applied = foreign[i].last_applied;
        }
    }
    if (min_applied > 0 && min_applied != UINT64_MAX) {
        for (uint32_t i = 0; i < foreign_count; i++) {
            (void)rondb_shim_delta_trim(
                st->handle, foreign[i].mds_id,
                min_applied);
        }
    }
}

static void *rondb_poller_thread(void *arg)
{
    struct mds_rondb_state *st = arg;
    struct foreign_node foreign[POLLER_MAX_FOREIGN];
    uint32_t foreign_count = 0;
    time_t last_discover = 0;
    time_t last_trim = 0;

    while (atomic_load(&st->poller_running)) {
        time_t now = time(NULL);

        /* Discover foreign MDS IDs every 30s. */
        if (now - last_discover >= 30 || foreign_count == 0) {
            poller_discover_foreign(st, foreign, &foreign_count);
            last_discover = now;
        }

        poller_poll_streams(st, foreign, foreign_count);

        /* Periodic age-based trim (every 60s). */
        if (now - last_trim >= POLLER_TRIM_SEC && foreign_count > 0) {
            poller_trim_streams(st, foreign, foreign_count);
            last_trim = now;
        }

        /* Sleep poll interval. */
        usleep(st->poller_interval_ms * 1000U);
    }

    /* Persist delta seqno on shutdown.  Read the counter under its
     * mutex; mutating threads may still be emitting deltas. */
    if (st->changefeed_enabled) {
        uint64_t final_seqno;

        pthread_mutex_lock(&st->delta_mu);
        final_seqno = st->delta_seqno;
        pthread_mutex_unlock(&st->delta_mu);
        (void)rondb_shim_delta_seqno_save(st->handle, st->mds_id,
                                          final_seqno);
    }

    return NULL;
}

int catalogue_rondb_poller_start(struct mds_catalogue *cat,
                                 struct catalog_image *img,
                                 uint32_t self_mds_id,
                                 uint32_t poll_interval_ms)
{
    struct mds_rondb_state *st;

    if (cat == NULL || img == NULL) { return -1; }
    st = rondb_state(cat);
    if (st == NULL) { return -1; }

    st->poller_image = img;
    st->poller_self_mds_id = self_mds_id;
    st->poller_interval_ms = (poll_interval_ms > 0) ? poll_interval_ms : 50;
    atomic_store(&st->poller_running, true);

    if (pthread_create(&st->poller_thread, NULL,
                       rondb_poller_thread, st) != 0) {
        atomic_store(&st->poller_running, false);
        return -1;
    }

    return 0;
}

void catalogue_rondb_poller_stop(struct mds_catalogue *cat)
{
    struct mds_rondb_state *st;

    if (cat == NULL) { return; }
    st = rondb_state(cat);
    if (st == NULL || !atomic_load(&st->poller_running)) { return; }

    atomic_store(&st->poller_running, false);
    pthread_join(st->poller_thread, NULL);
    st->poller_image = NULL;
}

/* image_feed_start lifecycle slot: the poller keeps its int contract
 * (0 / -1); the slot reports a status like every other slot.  The
 * poller's only failure modes are a missing handle/image (INVAL) and
 * pthread_create failing, so -1 with valid arguments is an IO error. */
static enum mds_status rondb_image_feed_start(struct mds_catalogue *cat,
                                              struct catalog_image *img,
                                              uint32_t self_mds_id,
                                              uint32_t poll_interval_ms)
{
    if (cat == NULL || img == NULL) {
        return MDS_ERR_INVAL;
    }
    return catalogue_rondb_poller_start(cat, img, self_mds_id,
                                        poll_interval_ms) == 0
           ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Phase 8B -- RonDB authority vtable (single-MDS, no locking)
 * ----------------------------------------------------------------------- */

static const struct mds_authority_ops rondb_authority_ops = {
	.ns_create         = rondb_auth_ns_create,
	.ns_create_wide    = rondb_auth_ns_create_wide,
	.ns_create_with_layout = catalogue_rondb_ns_create_with_layout,
	.ns_remove         = rondb_auth_ns_remove,
	.ns_remove_known   = rondb_auth_ns_remove_known,
	.ns_remove_known_gc = rondb_auth_ns_remove_known_gc,
	.ns_parent_touch         = rondb_auth_ns_parent_touch,
	.ns_rename         = rondb_auth_ns_rename,
	.ns_rename_flags   = rondb_auth_ns_rename_flags,
	.remove_pending_enqueue    = catalogue_rondb_remove_pending_enqueue,
	.remove_pending_enqueue_unlink = catalogue_rondb_remove_pending_enqueue_unlink,
	.remove_pending_peek_batch = catalogue_rondb_remove_pending_peek_batch,
	.remove_pending_claim      = catalogue_rondb_remove_pending_claim,
	.remove_pending_complete   = catalogue_rondb_remove_pending_complete,
	.remove_pending_bump_retry = catalogue_rondb_remove_pending_bump_retry,
	.remove_pending_count      = catalogue_rondb_remove_pending_count,
	.remove_pending_scan_all   = catalogue_rondb_remove_pending_scan_all,
	.ns_link           = rondb_auth_ns_link,
	.ns_lookup         = catalogue_rondb_ns_lookup,
	.ns_getattr        = catalogue_rondb_ns_getattr,
	.ns_setattr        = rondb_auth_ns_setattr,
	.ns_readdir        = rondb_auth_ns_readdir,
	.ns_readdir_plus   = rondb_auth_ns_readdir_plus,
	.ns_readdir_plus_from = rondb_auth_ns_readdir_plus_from,
	.dirent_name_for_child = rondb_auth_dirent_name_for_child,
	.ns_nlink_adjust   = catalogue_rondb_ns_nlink_adjust,
	.alloc_fileid      = rondb_auth_alloc_fileid,
	.inode_put         = catalogue_rondb_inode_put,
	.inode_del         = catalogue_rondb_inode_del,
	.dirent_put        = catalogue_rondb_dirent_put,
	.dirent_insert     = catalogue_rondb_dirent_insert,
	.dirent_del        = catalogue_rondb_dirent_del,
	.inline_get        = catalogue_rondb_inline_get,
	.inline_put        = catalogue_rondb_inline_put,
	.inline_del        = catalogue_rondb_inline_del,
	.xattr_get         = catalogue_rondb_xattr_get,
	.xattr_put         = rondb_auth_xattr_put,
	.xattr_del         = rondb_auth_xattr_del,
	.xattr_list        = catalogue_rondb_xattr_list,
	.xattr_exists      = catalogue_rondb_xattr_exists,
	.xattr_insert_if_absent = rondb_auth_xattr_insert_if_absent,
	.stripe_map_get    = catalogue_rondb_stripe_map_get,
	.stripe_map_put    = rondb_auth_stripe_map_put,
	.stripe_map_del    = rondb_auth_stripe_map_del,
	.stripe_map_scan   = catalogue_rondb_stripe_map_scan,
	.ds_get            = catalogue_rondb_ds_get,
	.ds_put            = rondb_auth_ds_put,
	.ds_del            = rondb_auth_ds_del,
	.ds_list           = catalogue_rondb_ds_list,
	.ds_provision_get  = catalogue_rondb_ds_provision_get,
	.ds_provision_put  = catalogue_rondb_ds_provision_put,
	.ds_provision_del  = catalogue_rondb_ds_provision_del,
	.quota_rule_get    = catalogue_rondb_quota_rule_get,
	.quota_rule_put    = catalogue_rondb_quota_rule_put,
	.quota_usage_get   = catalogue_rondb_quota_usage_get,
	.quota_usage_put   = catalogue_rondb_quota_usage_put,
	.gc_enqueue        = catalogue_rondb_gc_enqueue,
	.gc_peek           = catalogue_rondb_gc_peek,
	.gc_dequeue        = catalogue_rondb_gc_dequeue,
	.gc_count          = catalogue_rondb_gc_count,
	.gc_peek_batch     = catalogue_rondb_gc_peek_batch,
	.prealloc_pool_insert = catalogue_rondb_prealloc_pool_insert,
	.prealloc_pool_delete = catalogue_rondb_prealloc_pool_delete,
	.prealloc_pool_scan   = catalogue_rondb_prealloc_pool_scan,
	.prealloc_pool_reclaim = catalogue_rondb_prealloc_pool_reclaim,
	.ns_fileids_exist     = catalogue_rondb_ns_fileids_exist,
	.backend_client_stats = catalogue_rondb_backend_client_stats,
};

/* -----------------------------------------------------------------------
 * Phase 8B -- RonDB coordination vtable
 * ----------------------------------------------------------------------- */

/* -----------------------------------------------------------------------
 * Phase 12 -- Multi-MDS authority vtable (Phase 3 of review plan)
 *
 * The earlier Phase-9B design routed every CREATE / REMOVE / LINK /
 * SETATTR in multi-MDS mode through an application-level lock
 * manager (mds_ns_locks + mds_ns_lock_holders, two NDB tables whose
 * rows are acquired and released around each mutation).  That layer
 * was a correctness belt-and-braces above what NDB already provides:
 *   - ns_create: the shim's dirent insertTuple is the authoritative
 *     uniqueness gate (ConstraintViolation on duplicate); parent
 *     nlink/mtime/change are updated via NDB interpretedUpdateTuple,
 *     which is atomic across all API nodes.
 *   - ns_remove: analogous atomic interpreted update on the parent,
 *     plus single-txn delete of dirent + inode.
 *   - ns_setattr: rondb_shim_inode_setattr_atomic takes
 *     LM_Exclusive on the inode row and commits read+write inside
 *     one NDB transaction.
 *   - ns_link: dirent insertTuple + interpreted nlink bump, same
 *     pattern as ns_create.
 * NDB row locks already serialise concurrent writers from multiple
 * MDS daemons.  The app-level wrapper simply adds 3--5 extra NDB
 * round-trips per mutation and, under 16-way contention, livelocks
 * on its sort-before-acquire retry loop (see docs/benchmark-phase1.md
 * for the empirical evidence -- 1,911 creates/sec baseline missed by
 * ~96%, 16-task mdtest deadlocks).
 *
 * Cross-directory RENAME is the one operation that genuinely needs
 * application-level serialisation: the catalogue_rondb_ns_rename
 * prologue issues multiple separate NDB reads (src parent, dst
 * parent, src dirent, src child, optional dst dirent + child) before
 * the atomic commit, and a concurrent MDS could mutate between those
 * reads without the TOPOLOGY lock.  Keep ns_rename on the locked
 * wrapper; unlock everything else.
 * ----------------------------------------------------------------------- */

static const struct mds_authority_ops rondb_locked_authority_ops = {
	.ns_create         = rondb_auth_ns_create,
	.ns_create_wide    = rondb_auth_ns_create_wide,
	.ns_create_with_layout = catalogue_rondb_ns_create_with_layout,
	.ns_remove         = rondb_auth_ns_remove,
	.ns_remove_known   = rondb_auth_ns_remove_known,
	.ns_remove_known_gc = rondb_auth_ns_remove_known_gc,
	.ns_rename         = rondb_locked_ns_rename,
	.ns_rename_flags   = rondb_locked_ns_rename_flags,
	.ns_link           = rondb_auth_ns_link,
	.ns_lookup         = catalogue_rondb_ns_lookup,
	.ns_getattr        = catalogue_rondb_ns_getattr,
	.ns_setattr        = rondb_auth_ns_setattr,
	.ns_readdir        = rondb_auth_ns_readdir,
	.ns_readdir_plus   = rondb_auth_ns_readdir_plus,
	.ns_readdir_plus_from = rondb_auth_ns_readdir_plus_from,
	.dirent_name_for_child = rondb_auth_dirent_name_for_child,
	.ns_nlink_adjust   = catalogue_rondb_ns_nlink_adjust,
	.alloc_fileid      = rondb_auth_alloc_fileid,
	.inode_put         = catalogue_rondb_inode_put,
	.inode_del         = catalogue_rondb_inode_del,
	.dirent_put        = catalogue_rondb_dirent_put,
	.dirent_insert     = catalogue_rondb_dirent_insert,
	.dirent_del        = catalogue_rondb_dirent_del,
	.inline_get        = catalogue_rondb_inline_get,
	.inline_put        = catalogue_rondb_inline_put,
	.inline_del        = catalogue_rondb_inline_del,
	.xattr_get         = catalogue_rondb_xattr_get,
	.xattr_put         = rondb_auth_xattr_put,
	.xattr_del         = rondb_auth_xattr_del,
	.xattr_list        = catalogue_rondb_xattr_list,
	.xattr_exists      = catalogue_rondb_xattr_exists,
	.xattr_insert_if_absent = rondb_auth_xattr_insert_if_absent,
	.stripe_map_get    = catalogue_rondb_stripe_map_get,
	.stripe_map_put    = rondb_auth_stripe_map_put,
	.stripe_map_del    = rondb_auth_stripe_map_del,
	.stripe_map_scan   = catalogue_rondb_stripe_map_scan,
	.ds_get            = catalogue_rondb_ds_get,
	.ds_put            = rondb_auth_ds_put,
	.ds_del            = rondb_auth_ds_del,
	.ds_list           = catalogue_rondb_ds_list,
	.ds_provision_get  = catalogue_rondb_ds_provision_get,
	.ds_provision_put  = catalogue_rondb_ds_provision_put,
	.ds_provision_del  = catalogue_rondb_ds_provision_del,
	.quota_rule_get    = catalogue_rondb_quota_rule_get,
	.quota_rule_put    = catalogue_rondb_quota_rule_put,
	.quota_usage_get   = catalogue_rondb_quota_usage_get,
	.quota_usage_put   = catalogue_rondb_quota_usage_put,
	.gc_enqueue        = catalogue_rondb_gc_enqueue,
	.gc_peek           = catalogue_rondb_gc_peek,
	.gc_dequeue        = catalogue_rondb_gc_dequeue,
	.gc_count          = catalogue_rondb_gc_count,
	.gc_peek_batch     = catalogue_rondb_gc_peek_batch,
	.prealloc_pool_insert = catalogue_rondb_prealloc_pool_insert,
	.prealloc_pool_delete = catalogue_rondb_prealloc_pool_delete,
	.prealloc_pool_scan   = catalogue_rondb_prealloc_pool_scan,
	.prealloc_pool_reclaim = catalogue_rondb_prealloc_pool_reclaim,
	.ns_fileids_exist     = catalogue_rondb_ns_fileids_exist,
	.backend_client_stats = catalogue_rondb_backend_client_stats,
	.ns_parent_touch         = rondb_auth_ns_parent_touch,
	.remove_pending_enqueue    = catalogue_rondb_remove_pending_enqueue,
	.remove_pending_enqueue_unlink = catalogue_rondb_remove_pending_enqueue_unlink,
	.remove_pending_peek_batch = catalogue_rondb_remove_pending_peek_batch,
	.remove_pending_claim      = catalogue_rondb_remove_pending_claim,
	.remove_pending_complete   = catalogue_rondb_remove_pending_complete,
	.remove_pending_bump_retry = catalogue_rondb_remove_pending_bump_retry,
	.remove_pending_count      = catalogue_rondb_remove_pending_count,
	.remove_pending_scan_all   = catalogue_rondb_remove_pending_scan_all,
};

static enum mds_status catalogue_rondb_recovery_list(
	struct mds_catalogue *cat, uint32_t owner_mds_id,
	mds_recovery_list_cb cb, void *ctx)
{
	void *h = rondb_handle(cat);
	int rc;

	if (h == NULL || cb == NULL) {
		return MDS_ERR_INVAL;
	}
	rc = rondb_shim_recovery_scan(h, owner_mds_id, cb, ctx);
	return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Shared protocol state C wrappers (shared-attr)
 * ----------------------------------------------------------------------- */

static enum mds_status catalogue_rondb_open_put(
    struct mds_catalogue *cat, const struct mds_coord_open_row *row)
{
    void *h = rondb_handle(cat);
    if (h == NULL || row == NULL) { return MDS_ERR_INVAL; }
    int rc = rondb_shim_open_put(h, row);
    return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_open_get(
    struct mds_catalogue *cat, const uint8_t stateid_other[12],
    struct mds_coord_open_row *row)
{
    void *h = rondb_handle(cat);
    if (h == NULL || row == NULL) { return MDS_ERR_INVAL; }
    int rc = rondb_shim_open_get(h, stateid_other, row);
    if (rc == 1) { return MDS_ERR_NOTFOUND; }
    return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_open_del(
    struct mds_catalogue *cat, const uint8_t stateid_other[12])
{
    void *h = rondb_handle(cat);
    if (h == NULL) { return MDS_ERR_INVAL; }
    int rc = rondb_shim_open_del(h, stateid_other);
    if (rc == 1) { return MDS_ERR_NOTFOUND; }
    return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_open_scan_file(
    struct mds_catalogue *cat, uint64_t fileid,
    mds_coord_open_scan_cb cb, void *ctx)
{
    void *h = rondb_handle(cat);
    if (h == NULL || cb == NULL) { return MDS_ERR_INVAL; }
    int rc = rondb_shim_open_scan_file(h, fileid,
        (rondb_open_scan_cb)cb, ctx);
    return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status catalogue_rondb_open_scan_client(
    struct mds_catalogue *cat, uint64_t clientid,
    mds_coord_open_scan_cb cb, void *ctx)
{
    void *h = rondb_handle(cat);
    if (h == NULL || cb == NULL) { return MDS_ERR_INVAL; }
    int rc = rondb_shim_open_scan_client(h, clientid,
        (rondb_open_scan_cb)cb, ctx);
    return (rc == 0) ? MDS_OK : MDS_ERR_IO;
}

/* Remaining entity C wrappers -- same pattern as open_* above. */

#define RONDB_WRAP_PUT(name, type, shim_fn) \
static enum mds_status catalogue_rondb_##name( \
    struct mds_catalogue *cat, const struct type *row) \
{ void *h = rondb_handle(cat); \
  if (h == NULL || row == NULL) { return MDS_ERR_INVAL; } \
  int rc = shim_fn(h, row); \
  return (rc == 0) ? MDS_OK : MDS_ERR_IO; }

#define RONDB_WRAP_GET_SID(name, type, shim_fn) \
static enum mds_status catalogue_rondb_##name( \
    struct mds_catalogue *cat, const uint8_t sid[12], struct type *row) \
{ void *h = rondb_handle(cat); \
  if (h == NULL || row == NULL) { return MDS_ERR_INVAL; } \
  int rc = shim_fn(h, sid, row); \
  if (rc == 1) { return MDS_ERR_NOTFOUND; } \
  return (rc == 0) ? MDS_OK : MDS_ERR_IO; }

#define RONDB_WRAP_DEL_SID(name, shim_fn) \
static enum mds_status catalogue_rondb_##name( \
    struct mds_catalogue *cat, const uint8_t sid[12]) \
{ void *h = rondb_handle(cat); \
  if (h == NULL) { return MDS_ERR_INVAL; } \
  int rc = shim_fn(h, sid); \
  if (rc == 1) { return MDS_ERR_NOTFOUND; } \
  return (rc == 0) ? MDS_OK : MDS_ERR_IO; }

RONDB_WRAP_PUT(deleg_put, mds_coord_deleg_row, rondb_shim_deleg_put)
RONDB_WRAP_GET_SID(deleg_get, mds_coord_deleg_row, rondb_shim_deleg_get)
RONDB_WRAP_DEL_SID(deleg_del, rondb_shim_deleg_del)

static enum mds_status catalogue_rondb_deleg_scan_file(
    struct mds_catalogue *cat, uint64_t fileid,
    mds_coord_deleg_scan_cb cb, void *ctx)
{ void *h = rondb_handle(cat);
  if (h == NULL || cb == NULL) { return MDS_ERR_INVAL; }
  return rondb_shim_deleg_scan_file(h, fileid, (rondb_deleg_scan_cb)cb, ctx) == 0
         ? MDS_OK : MDS_ERR_IO; }

static enum mds_status catalogue_rondb_deleg_scan_client(
    struct mds_catalogue *cat, uint64_t clientid,
    mds_coord_deleg_scan_cb cb, void *ctx)
{ void *h = rondb_handle(cat);
  if (h == NULL || cb == NULL) { return MDS_ERR_INVAL; }
  return rondb_shim_deleg_scan_client(h, clientid, (rondb_deleg_scan_cb)cb, ctx) == 0
         ? MDS_OK : MDS_ERR_IO; }

RONDB_WRAP_PUT(client_put, mds_coord_client_row, rondb_shim_client_put)

static enum mds_status catalogue_rondb_client_get(
    struct mds_catalogue *cat, uint64_t clientid,
    struct mds_coord_client_row *row)
{ void *h = rondb_handle(cat);
  if (h == NULL || row == NULL) { return MDS_ERR_INVAL; }
  int rc = rondb_shim_client_get(h, clientid, row);
  if (rc == 1) { return MDS_ERR_NOTFOUND; }
  return (rc == 0) ? MDS_OK : MDS_ERR_IO; }

static enum mds_status catalogue_rondb_client_del(
    struct mds_catalogue *cat, uint64_t clientid)
{ void *h = rondb_handle(cat);
  if (h == NULL) { return MDS_ERR_INVAL; }
  int rc = rondb_shim_client_del(h, clientid);
  if (rc == 1) { return MDS_ERR_NOTFOUND; }
  return (rc == 0) ? MDS_OK : MDS_ERR_IO; }

RONDB_WRAP_PUT(session_put, mds_coord_session_row, rondb_shim_session_put)

static enum mds_status catalogue_rondb_session_get(
    struct mds_catalogue *cat, const uint8_t session_id[16],
    struct mds_coord_session_row *row)
{ void *h = rondb_handle(cat);
  if (h == NULL || row == NULL) { return MDS_ERR_INVAL; }
  int rc = rondb_shim_session_get(h, session_id, row);
  if (rc == 1) { return MDS_ERR_NOTFOUND; }
  return (rc == 0) ? MDS_OK : MDS_ERR_IO; }

static enum mds_status catalogue_rondb_session_del(
    struct mds_catalogue *cat, const uint8_t session_id[16])
{ void *h = rondb_handle(cat);
  if (h == NULL) { return MDS_ERR_INVAL; }
  int rc = rondb_shim_session_del(h, session_id);
  if (rc == 1) { return MDS_ERR_NOTFOUND; }
  return (rc == 0) ? MDS_OK : MDS_ERR_IO; }

static enum mds_status catalogue_rondb_session_scan_client(
    struct mds_catalogue *cat, uint64_t clientid,
    mds_coord_session_scan_cb cb, void *ctx)
{ void *h = rondb_handle(cat);
  if (h == NULL || cb == NULL) { return MDS_ERR_INVAL; }
  return rondb_shim_session_scan_client(h, clientid,
      (rondb_session_scan_cb)cb, ctx) == 0 ? MDS_OK : MDS_ERR_IO; }

RONDB_WRAP_PUT(lock_put, mds_coord_lock_row, rondb_shim_bytelock_put)

static enum mds_status catalogue_rondb_lock_del(
    struct mds_catalogue *cat, uint64_t fileid, uint64_t lock_id)
{ void *h = rondb_handle(cat);
  if (h == NULL) { return MDS_ERR_INVAL; }
  int rc = rondb_shim_bytelock_del(h, fileid, lock_id);
  if (rc == 1) { return MDS_ERR_NOTFOUND; }
  return (rc == 0) ? MDS_OK : MDS_ERR_IO; }

static enum mds_status catalogue_rondb_lock_scan_file(
    struct mds_catalogue *cat, uint64_t fileid,
    mds_coord_lock_scan_cb cb, void *ctx)
{ void *h = rondb_handle(cat);
  if (h == NULL || cb == NULL) { return MDS_ERR_INVAL; }
  return rondb_shim_bytelock_scan_file(h, fileid,
      (rondb_lock_scan_cb)cb, ctx) == 0 ? MDS_OK : MDS_ERR_IO; }

static enum mds_status catalogue_rondb_lock_reap_client(
    struct mds_catalogue *cat, uint64_t clientid)
{ void *h = rondb_handle(cat);
  if (h == NULL) { return MDS_ERR_INVAL; }
  return rondb_shim_bytelock_reap_client(h, clientid) == 0
         ? MDS_OK : MDS_ERR_IO; }

static enum mds_status catalogue_rondb_slot_put(
    struct mds_catalogue *cat, const uint8_t session_id[16],
    uint32_t slot_id, uint32_t seq_id,
    const void *cached_reply, uint32_t reply_len)
{ void *h = rondb_handle(cat);
  if (h == NULL) { return MDS_ERR_INVAL; }
  return rondb_shim_drc_slot_put(h, session_id, slot_id,
      seq_id, cached_reply, reply_len) == 0 ? MDS_OK : MDS_ERR_IO; }

static enum mds_status catalogue_rondb_slot_get(
    struct mds_catalogue *cat, const uint8_t session_id[16],
    uint32_t slot_id, struct mds_coord_drc_slot_row *row)
{ void *h = rondb_handle(cat);
  if (h == NULL || row == NULL) { return MDS_ERR_INVAL; }
  int rc = rondb_shim_drc_slot_get(h, session_id, slot_id, row);
  if (rc == 1) { return MDS_ERR_NOTFOUND; }
  return (rc == 0) ? MDS_OK : MDS_ERR_IO; }

#undef RONDB_WRAP_PUT
#undef RONDB_WRAP_GET_SID
#undef RONDB_WRAP_DEL_SID

static const struct mds_coordination_ops rondb_coordination_ops = {
	.journal_put             = catalogue_rondb_journal_put,
	.journal_get             = catalogue_rondb_journal_get,
	.journal_del             = catalogue_rondb_journal_del,
	.journal_scan            = catalogue_rondb_journal_scan,
	.layout_grant            = catalogue_rondb_layout_grant,
	.layout_grant_union      = catalogue_rondb_layout_grant_union,
	.layoutget_fused         = catalogue_rondb_layoutget_fused,
	.layout_return           = catalogue_rondb_layout_return,
	.layout_get_by_stateid   = catalogue_rondb_layout_get_by_stateid,
	.layout_scan_for_file    = catalogue_rondb_layout_scan_for_file,
	.layout_del_all_for_client = catalogue_rondb_layout_del_all_for_client,
	.ds_layout_idx_scan      = catalogue_rondb_ds_layout_idx_scan,
	.layout_iter_file        = catalogue_rondb_layout_iter_file,
	.recovery_put            = catalogue_rondb_recovery_put,
	.recovery_del            = catalogue_rondb_recovery_del,
	.recovery_get            = catalogue_rondb_recovery_get,
	.recovery_list           = catalogue_rondb_recovery_list,
	/* Shared protocol state -- all entities wired. */
	.open_put          = catalogue_rondb_open_put,
	.open_get          = catalogue_rondb_open_get,
	.open_del          = catalogue_rondb_open_del,
	.open_scan_file    = catalogue_rondb_open_scan_file,
	.open_scan_client  = catalogue_rondb_open_scan_client,
	.lock_put          = catalogue_rondb_lock_put,
	.lock_del          = catalogue_rondb_lock_del,
	.lock_test         = NULL, /* Stage 4: conflict check logic */
	.lock_scan_file    = catalogue_rondb_lock_scan_file,
	.lock_scan_owner   = NULL, /* Stage 4: owner scan */
	.lock_reap_client  = catalogue_rondb_lock_reap_client,
	.deleg_put         = catalogue_rondb_deleg_put,
	.deleg_get         = catalogue_rondb_deleg_get,
	.deleg_del         = catalogue_rondb_deleg_del,
	.deleg_scan_file   = catalogue_rondb_deleg_scan_file,
	.deleg_scan_client = catalogue_rondb_deleg_scan_client,
	.client_put        = catalogue_rondb_client_put,
	.client_get        = catalogue_rondb_client_get,
	.client_del        = catalogue_rondb_client_del,
	.session_put       = catalogue_rondb_session_put,
	.session_get       = catalogue_rondb_session_get,
	.session_del       = catalogue_rondb_session_del,
	.session_scan_client = catalogue_rondb_session_scan_client,
	.slot_put          = catalogue_rondb_slot_put,
	.slot_get          = catalogue_rondb_slot_get,
};

/* -----------------------------------------------------------------------
 * Phase 9A -- Node registry cluster slots (struct mds_cluster_ops)
 *
 * Reached only through the mds_cluster_* dispatchers.  The mds_cluster_*
 * callback typedefs have exactly the shapes of the shim's rondb_*_cb
 * typedefs, so the callback pointers are forwarded without a cast: any
 * future drift between the two is an incompatible-pointer-type error
 * under -Werror rather than a silent ABI mismatch.
 *
 * The slots implement the registry contract of mds_cluster.h: the shim
 * performs the epoch checks inside the store (see the node-registry
 * section of catalogue_rondb_shim.cpp) and reports them as distinct
 * return codes, mapped here 1:1 onto MDS_ERR_EXISTS / MDS_ERR_NOTFOUND
 * / MDS_ERR_STALE.
 * ----------------------------------------------------------------------- */

static enum mds_status rondb_cluster_node_register(struct mds_catalogue *cat,
                                                   uint32_t mds_id,
                                                   uint64_t boot_epoch,
                                                   const char *hostname,
                                                   uint16_t nfs_port,
                                                   uint16_t grpc_port)
{
    struct mds_rondb_state *state = rondb_state(cat);
    int rc;

    if (state == NULL || state->handle == NULL || hostname == NULL) {
        return MDS_ERR_INVAL;
    }
    rc = rondb_shim_mds_register(state->handle, mds_id, boot_epoch,
                                 hostname, nfs_port, grpc_port);
    if (rc == 1) { return MDS_ERR_EXISTS; } /* equal/higher epoch live */
    if (rc != 0) { return MDS_ERR_IO; }
    /* This incarnation now owns the registry row: every owner-epoch
     * stamp the backend writes from here on (lock owners, deltas)
     * carries the same epoch.  Written once, on the main thread,
     * before any worker thread exists (main.c step 2d). */
    state->boot_epoch = boot_epoch;
    return MDS_OK;
}

static enum mds_status rondb_cluster_node_heartbeat(struct mds_catalogue *cat,
                                                    uint32_t mds_id,
                                                    uint64_t boot_epoch)
{
    void *h = rondb_handle(cat);

    if (h == NULL) {
        return MDS_ERR_INVAL;
    }
    int rc = rondb_shim_mds_heartbeat(h, mds_id, boot_epoch);
    if (rc == 1) { return MDS_ERR_NOTFOUND; }
    if (rc == 2) { return MDS_ERR_STALE; }
    return rc == 0 ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status rondb_cluster_node_deregister(struct mds_catalogue *cat,
                                                     uint32_t mds_id,
                                                     uint64_t boot_epoch)
{
    void *h = rondb_handle(cat);
    int rc;

    if (h == NULL) {
        return MDS_ERR_INVAL;
    }
    rc = rondb_shim_mds_deregister(h, mds_id, boot_epoch);
    if (rc == 2) { return MDS_ERR_STALE; }
    return rc == 0 ? MDS_OK : MDS_ERR_IO;
}

static enum mds_status rondb_cluster_node_scan_stale(
    struct mds_catalogue *cat,
    uint64_t threshold_ns,
    mds_cluster_stale_cb cb, void *ctx)
{
    void *h = rondb_handle(cat);

    if (h == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }
    return rondb_shim_mds_scan_stale(h, threshold_ns, cb, ctx) == 0
           ? MDS_OK : MDS_ERR_IO;
}

enum mds_status catalogue_rondb_alloc_fileid_range(
    struct mds_catalogue *cat,
    uint32_t batch_size,
    uint64_t *range_start)
{
    void *h = rondb_handle(cat);

    if (h == NULL || range_start == NULL || batch_size == 0) {
        return MDS_ERR_INVAL;
    }
    return rondb_shim_alloc_fileid_range(h, batch_size, range_start) == 0
           ? MDS_OK : MDS_ERR_IO;
}

enum mds_status catalogue_rondb_alloc_gc_seq_range(
    struct mds_catalogue *cat,
    uint32_t batch_size,
    uint64_t *range_start)
{
    void *h = rondb_handle(cat);

    if (h == NULL || range_start == NULL || batch_size == 0) {
        return MDS_ERR_INVAL;
    }
    return rondb_shim_alloc_gc_seq_range(h, batch_size, range_start) == 0
           ? MDS_OK : MDS_ERR_IO;
}

enum mds_status catalogue_rondb_lock_reap_by_owner(
    struct mds_catalogue *cat,
    uint32_t owner_mds_id,
    uint64_t owner_boot_epoch,
    uint32_t *reaped_count)
{
    void *h = rondb_handle(cat);

    if (h == NULL) {
        return MDS_ERR_INVAL;
    }
    return rondb_shim_lock_reap_by_owner(h, owner_mds_id,
                                          owner_boot_epoch,
                                          reaped_count) == 0
           ? MDS_OK : MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Partition map cluster slots (struct mds_cluster_ops)
 * ----------------------------------------------------------------------- */

static enum mds_status rondb_cluster_partition_list(
    struct mds_catalogue *cat, mds_cluster_partition_cb cb, void *ctx)
{
    void *h = rondb_handle(cat);

    if (h == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }
    return rondb_shim_partition_map_list(h, cb, ctx) == 0
           ? MDS_OK : MDS_ERR_IO;
}

/* insert_only == true is an insertTuple (the startup root claim): a
 * duplicate key is MDS_ERR_EXISTS -- another node owns the partition.
 * insert_only == false is the writeTuple upsert reserved for seeding
 * the never-owned initial shard layout. */
static enum mds_status rondb_cluster_partition_put(
    struct mds_catalogue *cat, uint32_t partition_id,
    uint32_t owner_mds_id, uint8_t state, const char *subtree_path,
    bool insert_only)
{
    void *h = rondb_handle(cat);
    int rc;

    if (h == NULL || subtree_path == NULL) {
        return MDS_ERR_INVAL;
    }
    rc = rondb_shim_partition_map_put(h, partition_id,
                                     owner_mds_id, state,
                                     subtree_path, insert_only ? 1 : 0);
    if (rc == 1) { return MDS_ERR_EXISTS; }
    return rc == 0 ? MDS_OK : MDS_ERR_IO;
}

/* Owner CAS (the failover takeover's persistence step): the shim reads
 * the row LM_Exclusive and rewrites owner/state under that lock, so the
 * compare and the write are one transaction. */
static enum mds_status rondb_cluster_partition_cas(
    struct mds_catalogue *cat, uint32_t partition_id,
    uint32_t expected_owner, uint32_t new_owner, uint8_t new_state)
{
    void *h = rondb_handle(cat);
    int rc;

    if (h == NULL) {
        return MDS_ERR_INVAL;
    }
    rc = rondb_shim_partition_map_cas(h, partition_id,
                                     expected_owner, new_owner,
                                     new_state);
    if (rc == 0) { return MDS_OK; }
    if (rc == 1) { return MDS_ERR_NOTFOUND; }
    if (rc == 2) { return MDS_ERR_STALE; }
    return MDS_ERR_IO;
}

/* -----------------------------------------------------------------------
 * Node registry list cluster slot
 * ----------------------------------------------------------------------- */

static enum mds_status rondb_cluster_node_list(
    struct mds_catalogue *cat, mds_cluster_node_cb cb, void *ctx)
{
    void *h = rondb_handle(cat);

    if (h == NULL || cb == NULL) {
        return MDS_ERR_INVAL;
    }
    return rondb_shim_mds_list(h, cb, ctx) == 0
           ? MDS_OK : MDS_ERR_IO;
}

/* Cluster services vtable.  Every slot is populated: RonDB is one
 * cluster reachable from every MDS process (MDS_CAT_CAP_MULTI_PROCESS
 * in catalogue_rondb_open), so mds_cluster_supported() is true. */
static const struct mds_cluster_ops rondb_cluster_ops = {
    .node_register   = rondb_cluster_node_register,
    .node_heartbeat  = rondb_cluster_node_heartbeat,
    .node_deregister = rondb_cluster_node_deregister,
    .node_list       = rondb_cluster_node_list,
    .node_scan_stale = rondb_cluster_node_scan_stale,
    .partition_list  = rondb_cluster_partition_list,
    .partition_put   = rondb_cluster_partition_put,
    .partition_cas   = rondb_cluster_partition_cas,
};

/* -----------------------------------------------------------------------
 * Metadata search scan C wrappers
 *
 * Read-only.  A NULL shim handle means the catalogue is not RonDB-backed,
 * which is reported as NOSUPPORT so callers can degrade cleanly rather
 * than treat it as a malformed request.
 * ----------------------------------------------------------------------- */

enum mds_status catalogue_rondb_inode_scan(
    struct mds_catalogue *cat,
    const struct rondb_inode_scan_filter *filter,
    rondb_inode_scan_cb cb, void *ctx)
{
    void *h = rondb_handle(cat);

    if (cb == NULL) {
        return MDS_ERR_INVAL;
    }
    if (h == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return rondb_shim_inode_scan(h, filter, cb, ctx) == 0
           ? MDS_OK : MDS_ERR_IO;
}

enum mds_status catalogue_rondb_dirent_scan_name(
    struct mds_catalogue *cat,
    const char *like_pattern,
    rondb_dirent_scan_cb cb, void *ctx)
{
    void *h = rondb_handle(cat);

    if (cb == NULL) {
        return MDS_ERR_INVAL;
    }
    if (h == NULL) {
        return MDS_ERR_NOSUPPORT;
    }
    return rondb_shim_dirent_scan_name(h, like_pattern, cb, ctx) == 0
           ? MDS_OK : MDS_ERR_IO;
}

#endif /* HAVE_RONDB */
