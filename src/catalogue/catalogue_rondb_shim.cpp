/*
 * Copyright (c) 2026 PeakAIO
 * SPDX-License-Identifier: GPL-2.0-or-later
 *
 * catalogue_rondb_shim.cpp -- C++ shim hiding NDB API behind C ABI.
 *
 * This file is the ONLY C++ translation unit in the project.
 * It compiles into librondb_shim.a and exports extern "C" functions
 * consumed by catalogue_rondb.c.
 *
 * Current scope (RonDB 24.10.x baseline for the Stage 4 spike branch):
 *   - connect to the cluster via Ndb_cluster_connection
 *   - create/drop a dedicated probe table via NdbDictionary
 *   - run a simple canary write/read probe against that table
 *
 * It does not implement namespace semantics or daemon request paths.
 */

#ifdef HAVE_RONDB

#include <ndbapi/NdbApi.hpp>

#include "layout_range.h"  /* layout_range_union_saturating */

#include <algorithm>
#include <condition_variable>
#include <unordered_map>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <mutex>
#include <new>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

extern "C" {
#include "catalogue_rondb.h"
#include "mds_coordination.h"
#include "rondb_schema.h"
#include "quota.h"         /* struct mds_quota_rule, mds_quota_usage */

static int rondb_equal_u64(NdbOperation *op, const char *column,
                           uint64_t value);
static int rondb_set_value_u64(NdbOperation *op, const char *column,
                               uint64_t value);
static int rondb_encode_varbinary_string(const char *value,
                                         uint32_t prefix_len,
                                         uint8_t *encoded,
                                         uint32_t encoded_cap,
                                         uint32_t *encoded_len_out);
}

namespace {

/* Number of parallel NDB cluster connections.  Each connection has
 * its own TCP socket to the NDB cluster, eliminating TCP-level
 * serialization between worker threads.  Threads are assigned to
 * connections round-robin via atomic counter. */
/* Maximum NDB connections per MDS.  Actual count is min of this
 * and the pool_size passed to rondb_shim_connect().  Default 4;
 * tunable via ndb_conn_pool_size in mds.conf. */
static constexpr int NDB_CONN_POOL_MAX = 64;

/** Maximum retry attempts for NDB transient errors (lock contention,
 *  temporary resource exhaustion, node recovery). */
static constexpr int NDB_RETRY_MAX = 12;

/** Backoff delay between retries (microseconds). */
static constexpr int NDB_RETRY_DELAY_US = 2000;

/** Randomized jitter (0..NDB_RETRY_DELAY_US us) so txns that deadlocked do
 *  not retry in lockstep and re-collide. Thread-safe (no shared RNG). */
static inline long rondb_retry_jitter_us(void) {
    struct timespec _j;
    clock_gettime(CLOCK_MONOTONIC, &_j);
    return (long)(_j.tv_nsec % (long)NDB_RETRY_DELAY_US);
}

/**
 * Check if an NDB error is transient and should be retried.
 *
 * Retryable classifications per NDB API documentation:
 *   - TemporaryResourceError (class 4): lock wait timeout, out of ops
 *   - OverloadError (class 6): cluster overloaded
 *   - TimeoutExpired (class 7): transaction timeout
 *   - NodeRecoveryError (class 8): node failover in progress
 */
static bool rondb_is_temporary(const NdbError &err)
{
    switch (err.classification) {
    case NdbError::TemporaryResourceError:
    case NdbError::OverloadError:
    case NdbError::TimeoutExpired:
    case NdbError::NodeRecoveryError:
        return true;
    default:
        return false;
    }
}

/* -----------------------------------------------------------------------
 * Phase 3: NDB Async Batch Pipeline -- data structures
 *
 * Each NDB connection gets a shared Ndb object driven by a dedicated
 * flush thread.  Worker threads define operations under a mutex, call
 * executeAsynchPrepare(), then release the mutex and block until the
 * flush thread delivers the result via sendPreparedTransactions() +
 * pollNdb().  This batches multiple workers' transactions into fewer
 * TCP segments, dramatically improving throughput.
 * ----------------------------------------------------------------------- */

/** Per-operation result passed through the NDB async callback. */
struct ndb_async_result {
    std::mutex              mtx;
    std::condition_variable cv;
    bool                    done;
    int                     error;

    ndb_async_result() : done(false), error(0) {}
};

/** Per-connection async context: shared Ndb + flush thread. */
struct ndb_conn_ctx {
    Ndb                     *ndb;         /* shared Ndb for async ops    */
    std::mutex               ndb_mutex;   /* serializes all Ndb access   */
    std::thread              flush_thread;
    std::atomic<bool>        stop;
    std::atomic<int>         in_flight;   /* prepared, not yet completed */
    std::condition_variable  wake_cv;     /* wakes flush thread on work  */

    ndb_conn_ctx() : ndb(nullptr), stop(false), in_flight(0) {}
};

struct rondb_shim_handle {
    Ndb_cluster_connection *connections[NDB_CONN_POOL_MAX];
    int                     conn_count;  /* actual connections created */
    char                    schema[64];
    std::atomic<uint32_t>   conn_rr{0};  /* round-robin counter */

    /*
     * Phase 4: when true, single-Commit creates (rondb_shim_ns_create
     * and rondb_shim_ns_create_with_layout) route through the
     * rondb_async_exec batch pipeline so concurrent workers' commits
     * share sendPreparedTransactions()/pollNdb() cycles.  Operators
     * opt in via mds.conf (ndb_async_writes=true); default off keeps
     * the plain synchronous execute() path.
     */
    std::atomic<bool>       async_writes{false};

    /* One-time arming of the async pipeline (conn_ctxs[].ndb + flush
     * threads), performed lazily by rondb_async_pipeline_start() so
     * that async_writes=false deployments never carry flush threads.
     * async_start_mutex makes arming idempotent; async_started marks
     * completion. */
    std::mutex              async_start_mutex;
    bool                    async_started{false};

    /* Thread-local Ndb pool: each thread gets its own Ndb object
     * lazily created from one of the pooled connections.  The pool
     * vector tracks all allocated Ndb objects for cleanup. */
    std::mutex              pool_mutex;
    std::vector<Ndb *>      pool_all;

    /* Legacy accessor for code that uses ->connection directly. */
    Ndb_cluster_connection *connection;   /* alias for connections[0] */

    /* Phase 3: per-connection async contexts (flush threads). */
    ndb_conn_ctx            conn_ctxs[NDB_CONN_POOL_MAX];

    /* Liveness generation for thread-local Ndb caching.  Each handle
     * instance is stamped with a globally unique generation at
     * creation; rondb_destroy_handle re-stamps it before deleting the
     * pooled Ndb objects, so cached tl_ndb pointers recorded by OTHER
     * threads (which remember the generation they cached under) are
     * invalidated instead of dangling. */
    std::atomic<uint64_t>   generation{0};
};

/* Source of unique handle generations (never reused across handles). */
static std::atomic<uint64_t> g_rondb_handle_generation{1};

/* Thread-local Ndb pointer -- one per calling thread, lazily created. */
static thread_local Ndb *tl_ndb = nullptr;
static thread_local rondb_shim_handle *tl_ndb_owner = nullptr;
static thread_local uint64_t tl_ndb_gen = 0;

/**
 * Return a thread-local Ndb object for the given handle.
 * Creates one on first call from each thread.
 *
 * Each thread is assigned to a connection from the pool via
 * round-robin.  This distributes NDB traffic across multiple
 * TCP sockets, eliminating the single-connection bottleneck.
 */
static Ndb *rondb_get_ndb(rondb_shim_handle *state)
{
    if (state == nullptr || state->conn_count == 0) {
        return nullptr;
    }

    /* Fast path: already have an Ndb for this thread + handle.  The
     * cached pointer is valid only if BOTH the owner pointer AND the
     * recorded generation match: a destroyed handle (or a new handle
     * reusing the same address) carries a different generation, so a
     * stale tl_ndb is re-created instead of dereferenced. */
    if (tl_ndb != nullptr && tl_ndb_owner == state &&
        tl_ndb_gen == state->generation.load(std::memory_order_acquire)) {
        return tl_ndb;
    }

    /* Slow path: pick a connection via round-robin and create Ndb. */
    uint32_t idx = state->conn_rr.fetch_add(1, std::memory_order_relaxed)
                   % (uint32_t)state->conn_count;
    Ndb_cluster_connection *conn = state->connections[idx];

    Ndb *ndb = new (std::nothrow) Ndb(conn, state->schema);
    if (ndb == nullptr) {
        return nullptr;
    }
    if (ndb->init() != 0) {
        std::fprintf(stderr,
            "ERROR: Ndb::init() failed for thread %lu conn[%u]: "
            "code=%d msg=%s\n",
            (unsigned long)std::hash<std::thread::id>{}(
                std::this_thread::get_id()),
            idx,
            ndb->getNdbError().code,
            ndb->getNdbError().message);
        delete ndb;
        return nullptr;
    }

    /* Register for cleanup. */
    {
        std::lock_guard<std::mutex> lock(state->pool_mutex);
        state->pool_all.push_back(ndb);
    }

    tl_ndb = ndb;
    tl_ndb_owner = state;
    tl_ndb_gen = state->generation.load(std::memory_order_acquire);
    return ndb;
};

static std::mutex g_rondb_runtime_mutex;
static bool       g_rondb_runtime_ready = false;
static bool       g_rondb_runtime_registered = false;

static const char *k_probe_table = "pnfs_mds_probe";
static const char *k_probe_id_col = "ATTR1";
static const char *k_probe_value_col = "ATTR2";
static const unsigned int k_probe_row_id = 1U;

static void rondb_runtime_shutdown(void)
{
    bool should_shutdown = false;

    {
        std::lock_guard<std::mutex> lock(g_rondb_runtime_mutex);
        should_shutdown = g_rondb_runtime_ready;
        g_rondb_runtime_ready = false;
    }

    if (should_shutdown) {
        ndb_end(0);
    }
}

static int rondb_runtime_init(void)
{
    std::lock_guard<std::mutex> lock(g_rondb_runtime_mutex);

    if (g_rondb_runtime_ready) {
        return 0;
    }

    if (ndb_init() != 0) {
        std::fprintf(stderr, "ERROR: ndb_init() failed\n");
        return -1;
    }

    g_rondb_runtime_ready = true;
    if (!g_rondb_runtime_registered) {
        if (std::atexit(rondb_runtime_shutdown) == 0) {
            g_rondb_runtime_registered = true;
        }
    }

    return 0;
}

static void rondb_destroy_handle(rondb_shim_handle *state)
{
    if (state == nullptr) {
        return;
    }

    /* Phase 3: stop flush threads and destroy async Ndb objects. */
    for (int ci = 0; ci < state->conn_count; ci++) {
        ndb_conn_ctx *ctx = &state->conn_ctxs[ci];
        if (ctx->ndb != nullptr) {
            ctx->stop.store(true, std::memory_order_release);
            ctx->wake_cv.notify_one();
            if (ctx->flush_thread.joinable()) {
                ctx->flush_thread.join();
            }
            delete ctx->ndb;
            ctx->ndb = nullptr;
        }
    }

    /* Invalidate every thread's cached tl_ndb for this handle BEFORE
     * deleting the pooled Ndb objects: rondb_get_ndb compares each
     * thread's recorded generation against this counter, so threads
     * other than the caller re-create their Ndb instead of using a
     * dangling pointer.  A fresh unique value (not +1) guarantees no
     * later handle can ever match a stale recorded generation. */
    state->generation.store(
        g_rondb_handle_generation.fetch_add(1, std::memory_order_relaxed),
        std::memory_order_release);

    /* Delete all thread-local Ndb objects from the pool. */
    {
        std::lock_guard<std::mutex> lock(state->pool_mutex);
        for (Ndb *ndb : state->pool_all) {
            delete ndb;
        }
        state->pool_all.clear();
    }

    /* Clear thread-local pointers if they reference this handle. */
    if (tl_ndb_owner == state) {
        tl_ndb = nullptr;
        tl_ndb_owner = nullptr;
        tl_ndb_gen = 0;
    }

    /* Destroy all pooled connections. */
    for (int i = 0; i < state->conn_count; i++) {
        delete state->connections[i];
        state->connections[i] = nullptr;
    }
    state->connection = nullptr;
    state->conn_count = 0;
    delete state;
}

static int rondb_report_error(const NdbError &err, const char *context)
{
    std::fprintf(stderr,
        "ERROR: %s failed: code=%d class=%d msg=%s\n",
        context != nullptr ? context : "RonDB operation",
        err.code,
        static_cast<int>(err.classification),
        err.message != nullptr ? err.message : "(null)");
    return -1;
}

static rondb_shim_handle *rondb_checked_handle(void *handle, const char *schema)
{
    rondb_shim_handle *state = static_cast<rondb_shim_handle *>(handle);

    if (state == nullptr || state->connection == nullptr) {
        std::fprintf(stderr, "ERROR: RonDB shim handle is not initialized\n");
        return nullptr;
    }
    if (schema != nullptr && schema[0] != '\0' &&
        std::strcmp(state->schema, schema) != 0) {
        std::fprintf(stderr,
            "ERROR: RonDB shim schema mismatch: handle=%s requested=%s\n",
            state->schema, schema);
        return nullptr;
    }

    return state;
}

static NdbDictionary::Dictionary *rondb_get_dictionary(rondb_shim_handle *state)
{
    Ndb *ndb = rondb_get_ndb(state);
    NdbDictionary::Dictionary *dict;

    if (ndb == nullptr) {
        return nullptr;
    }

    dict = ndb->getDictionary();
    if (dict == nullptr) {
        (void)rondb_report_error(ndb->getNdbError(), "getDictionary()");
    }
    return dict;
}

/* -----------------------------------------------------------------------
 * Phase 3: NDB Async Batch Pipeline -- callback, flush thread, helpers
 * ----------------------------------------------------------------------- */

/** Async callback invoked by pollNdb() when a transaction completes. */
static void ndb_async_callback(int result, NdbTransaction *, void *arg)
{
    ndb_async_result *r = static_cast<ndb_async_result *>(arg);
    {
        std::lock_guard<std::mutex> lock(r->mtx);
        r->error = result;
        r->done = true;
    }
    r->cv.notify_one();
}

/** Flush thread: send prepared transactions + poll completions. */
static void ndb_flush_thread_fn(ndb_conn_ctx *ctx)
{
    while (!ctx->stop.load(std::memory_order_acquire)) {
        std::unique_lock<std::mutex> lock(ctx->ndb_mutex);

        /* Sleep when idle to avoid CPU spinning.  Submitters raise
         * in_flight under ndb_mutex and notify wake_cv right after
         * (rondb_async_exec), so wakeup is prompt; the timeout is a
         * defensive re-check against a missed notification. */
        if (ctx->in_flight.load(std::memory_order_acquire) == 0) {
            ctx->wake_cv.wait_for(lock, std::chrono::milliseconds(100),
                [ctx] {
                    return ctx->in_flight.load(std::memory_order_acquire) > 0
                        || ctx->stop.load(std::memory_order_acquire);
                });
            if (ctx->stop.load(std::memory_order_acquire)) {
                break;
            }
            if (ctx->in_flight.load(std::memory_order_acquire) == 0) {
                /* Timed out with no work queued: skip the NDB API
                 * calls entirely.  An idle armed pipeline costs one
                 * mutex+condvar cycle per 100 ms instead of a
                 * send+poll every 10 ms. */
                continue;
            }
        }

        /* Batch-send all prepared transactions in one TCP segment. */
        ctx->ndb->sendPreparedTransactions(1);

        /* Poll for completions -- triggers ndb_async_callback which
         * signals waiting worker threads via their condvars.
         * Timeout 1 ms, return as soon as >= 1 completes. */
        ctx->ndb->pollNdb(1, 1);
    }

    /* Drain any in-flight transactions on shutdown. */
    {
        std::unique_lock<std::mutex> lock(ctx->ndb_mutex);
        ctx->ndb->sendPreparedTransactions(1);
        ctx->ndb->pollNdb(3000, 0);
    }
}

/* Thread-local connection index for async operations (sticky). */
static thread_local int tl_async_conn_idx = -1;

/**
 * Acquire the per-connection shared Ndb for async operations.
 *
 * Locks the connection's mutex and returns the shared Ndb pointer.
 * Each thread is assigned to a connection round-robin (sticky).
 * Caller MUST call rondb_async_unlock() when done.
 *
 * @return Ndb pointer (caller holds ndb_mutex), or nullptr on error.
 */
static Ndb *rondb_async_lock(rondb_shim_handle *state, int *conn_idx_out)
{
    if (state == nullptr || state->conn_count == 0) {
        return nullptr;
    }
    if (tl_async_conn_idx < 0 || tl_async_conn_idx >= state->conn_count) {
        tl_async_conn_idx = (int)(
            state->conn_rr.fetch_add(1, std::memory_order_relaxed)
            % (uint32_t)state->conn_count);
    }
    ndb_conn_ctx *ctx = &state->conn_ctxs[tl_async_conn_idx];
    if (ctx->ndb == nullptr) {
        return nullptr;
    }
    ctx->ndb_mutex.lock();
    *conn_idx_out = tl_async_conn_idx;
    return ctx->ndb;
}

/** Release the per-connection shared Ndb. */
static void rondb_async_unlock(rondb_shim_handle *state, int conn_idx)
{
    state->conn_ctxs[conn_idx].ndb_mutex.unlock();
}

/**
 * Execute a prepared NDB transaction asynchronously.
 *
 * Drop-in replacement for tx->execute(type).  Caller must hold the
 * connection's ndb_mutex.  This function:
 *   1. Calls executeAsynchPrepare() to enqueue the transaction.
 *   2. Releases ndb_mutex so the flush thread can batch-send.
 *   3. Blocks until the flush thread delivers the result.
 *   4. Re-acquires ndb_mutex for the caller.
 *
 * @return 0 on success, -1 on failure (same semantics as execute()).
 */
static int rondb_async_exec(rondb_shim_handle *state, int conn_idx,
                            NdbTransaction *tx,
                            NdbTransaction::ExecType type)
{
    ndb_conn_ctx *ctx = &state->conn_ctxs[conn_idx];
    ndb_async_result result;

    tx->executeAsynchPrepare(type, ndb_async_callback, &result);
    ctx->in_flight.fetch_add(1, std::memory_order_release);

    /* Release ndb_mutex so flush thread can send/poll. */
    ctx->ndb_mutex.unlock();

    /* Wake flush thread if sleeping. */
    ctx->wake_cv.notify_one();

    /* Block until callback fires (during flush thread's pollNdb). */
    {
        std::unique_lock<std::mutex> lock(result.mtx);
        result.cv.wait(lock, [&result] { return result.done; });
    }

    ctx->in_flight.fetch_sub(1, std::memory_order_release);

    /* Re-acquire ndb_mutex for caller. */
    ctx->ndb_mutex.lock();

    return result.error;
}

/**
 * Phase 4: arm the async batch pipeline (idempotent).
 *
 * Creates each connection's shared Ndb object and starts its flush
 * thread.  Deliberately NOT done at connect time: with
 * ndb_async_writes=false (the default) no flush threads exist and an
 * idle MDS never polls the NDB API.  Called from
 * rondb_shim_set_async_writes() during catalogue open, which runs
 * before worker threads issue requests -- thread creation then
 * publishes conn_ctxs[].ndb to workers (rondb_async_lock tolerates
 * unarmed contexts by returning nullptr regardless).
 *
 * @return number of connections successfully armed.
 */
static int rondb_async_pipeline_start(rondb_shim_handle *state)
{
    int armed = 0;

    std::lock_guard<std::mutex> start_lock(state->async_start_mutex);
    if (state->async_started) {
        for (int ci = 0; ci < state->conn_count; ci++) {
            if (state->conn_ctxs[ci].ndb != nullptr) {
                armed++;
            }
        }
        return armed;
    }

    for (int ci = 0; ci < state->conn_count; ci++) {
        ndb_conn_ctx *ctx = &state->conn_ctxs[ci];
        ctx->ndb = new (std::nothrow) Ndb(state->connections[ci],
                                          state->schema);
        if (ctx->ndb == nullptr) {
            std::fprintf(stderr,
                "WARN: async Ndb alloc failed for conn[%d]\n", ci);
            continue;
        }
        if (ctx->ndb->init() != 0) {
            std::fprintf(stderr,
                "WARN: async Ndb::init() failed for conn[%d]: "
                "code=%d msg=%s\n",
                ci, ctx->ndb->getNdbError().code,
                ctx->ndb->getNdbError().message);
            delete ctx->ndb;
            ctx->ndb = nullptr;
            continue;
        }
        ctx->stop.store(false, std::memory_order_release);
        ctx->in_flight.store(0, std::memory_order_release);
        ctx->flush_thread = std::thread(ndb_flush_thread_fn, ctx);
        armed++;
    }

    state->async_started = true;
    return armed;
}

static const NdbDictionary::Table *rondb_get_probe_table(rondb_shim_handle *state)
{
    NdbDictionary::Dictionary *dict = rondb_get_dictionary(state);
    const NdbDictionary::Table *table;

    if (dict == nullptr) {
        return nullptr;
    }

    table = dict->getTable(k_probe_table);
    if (table == nullptr) {
        (void)rondb_report_error(dict->getNdbError(), "getTable(pnfs_mds_probe)");
    }
    return table;
}

static int rondb_insert_probe_value(rondb_shim_handle *state,
                                    const NdbDictionary::Table *table,
                                    unsigned int value)
{
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    int rc;

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "startTransaction(insert)");
    }

    op = tx->getNdbOperation(table);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "getNdbOperation(insert)");
    }

    op->insertTuple();
    op->equal(k_probe_id_col, k_probe_row_id);
    op->setValue(k_probe_value_col, value);

    rc = tx->execute(NdbTransaction::Commit);
    if (rc == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::ConstraintViolation) {
            return 1;
        }
        return rondb_report_error(err, "insert probe row");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

static int rondb_read_meta_u64(rondb_shim_handle *state,
                               const char *key_name,
                               uint64_t *value_out)
{
    const NdbDictionary::Table *tbl;
    NdbDictionary::Dictionary *dict = rondb_get_dictionary(state);
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *val_attr;
    NdbError err;
    char key_buf[64];

    if (dict == nullptr || key_name == nullptr || value_out == nullptr) {
        return -1;
    }
    tbl = dict->getTable(RONDB_TBL_META);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "read_meta startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "read_meta getOp");
    }

    op->readTuple(NdbOperation::LM_CommittedRead);
    std::memset(key_buf, ' ', sizeof(key_buf));
    std::strncpy(key_buf, key_name, sizeof(key_buf) - 1);
    op->equal(RONDB_META_COL_KEY, key_buf);
    val_attr = op->getValue(RONDB_META_COL_VAL, nullptr);
    if (val_attr == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "read_meta getValue");
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "read_meta commit");
    }

    *value_out = val_attr->u_64_value();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

static int rondb_update_probe_value(rondb_shim_handle *state,
                                    const NdbDictionary::Table *table,
                                    unsigned int value)
{
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "startTransaction(update)");
    }

    op = tx->getNdbOperation(table);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "getNdbOperation(update)");
    }

    op->updateTuple();
    op->equal(k_probe_id_col, k_probe_row_id);
    op->setValue(k_probe_value_col, value);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "update probe row");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

static int rondb_write_probe_value(rondb_shim_handle *state, unsigned int value)
{
    const NdbDictionary::Table *table = rondb_get_probe_table(state);
    int rc;

    if (table == nullptr) {
        return -1;
    }

    rc = rondb_insert_probe_value(state, table, value);
    if (rc == 0) {
        return 0;
    }
    if (rc == 1) {
        return rondb_update_probe_value(state, table, value);
    }
    return -1;
}

static int rondb_read_probe_value(rondb_shim_handle *state, unsigned int *value_out)
{
    const NdbDictionary::Table *table = rondb_get_probe_table(state);
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *attr;
    NdbError err;
    unsigned int value;

    if (table == nullptr || value_out == nullptr) {
        return -1;
    }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "startTransaction(read)");
    }

    op = tx->getNdbOperation(table);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "getNdbOperation(read)");
    }

    op->readTuple(NdbOperation::LM_Read);
    op->equal(k_probe_id_col, k_probe_row_id);
    attr = op->getValue(k_probe_value_col, nullptr);
    if (attr == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "getValue(ATTR2)");
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "read probe row");
    }

    if (attr->isNULL() != 0) {
        rondb_get_ndb(state)->closeTransaction(tx);
        std::fprintf(stderr, "ERROR: RonDB probe row returned NULL value\n");
        return -1;
    }

    value = attr->u_32_value();
    rondb_get_ndb(state)->closeTransaction(tx);
    *value_out = value;
    return 0;
}

}  // namespace

extern "C" {

int rondb_shim_connect(const char *connect_string,
                       const char *schema,
                       void **handle)
{
    return rondb_shim_connect_pool(connect_string, schema, 2, handle);
}

int rondb_shim_connect_pool(const char *connect_string,
                            const char *schema,
                            int pool_size,
                            void **handle)
{
    rondb_shim_handle *state;
    int rc;

    if (connect_string == nullptr || schema == nullptr || handle == nullptr ||
        connect_string[0] == '\0' || schema[0] == '\0') {
        return -1;
    }

    if (rondb_runtime_init() != 0) {
        return -1;
    }

    if (pool_size <= 0) { pool_size = 2; }
    if (pool_size > NDB_CONN_POOL_MAX) { pool_size = NDB_CONN_POOL_MAX; }
    /* Clamp further to RonDB config.ini [api] node count. */

    state = new (std::nothrow) rondb_shim_handle();
    if (state == nullptr) {
        return -1;
    }
    /* Stamp a unique liveness generation (see rondb_get_ndb). */
    state->generation.store(
        g_rondb_handle_generation.fetch_add(1, std::memory_order_relaxed),
        std::memory_order_release);
    std::memset(state->connections, 0, sizeof(state->connections));
    state->conn_count = pool_size;  /* target; actual may be fewer */
    state->connection = nullptr;
    state->schema[0] = '\0';

    std::strncpy(state->schema, schema, sizeof(state->schema) - 1U);
    state->schema[sizeof(state->schema) - 1U] = '\0';

    /* Create a pool of NDB cluster connections.  Each connection
     * has its own TCP socket to the NDB cluster, enabling true
     * parallel NDB operations from different worker threads.
     * The first connection MUST succeed; additional connections
     * are best-effort (fall back to fewer if cluster rejects). */
    int target_pool = pool_size;
    state->conn_count = 0;  /* reset; will be incremented as connections succeed */
    for (int ci = 0; ci < target_pool; ci++) {
        Ndb_cluster_connection *conn =
            new (std::nothrow) Ndb_cluster_connection(connect_string);
        if (conn == nullptr) {
            if (ci == 0) { rondb_destroy_handle(state); return -1; }
            break;
        }

        /* Proximity-based TC selection (HopsFS pattern):
         * routes transactions to the data node closest to the
         * partition key's data, reducing one network hop. */
        conn->set_optimized_node_selection(3);
        rc = conn->connect(4, 5, 0);
        if (rc != 0) {
            if (ci == 0) {
                std::fprintf(stderr,
                    "ERROR: RonDB connect(%s) failed: rc=%d "
                    "latest_error=%d msg=%s\n",
                    connect_string, rc,
                    conn->get_latest_error(),
                    conn->get_latest_error_msg());
                delete conn;
                rondb_destroy_handle(state);
                return -1;
            }
            /* Additional connection failed -- use what we have. */
            delete conn;
            break;
        }

        rc = conn->wait_until_ready(30, 0);
        if (rc < 0) {
            if (ci == 0) {
                std::fprintf(stderr,
                    "ERROR: RonDB wait_until_ready(%s) failed: "
                    "rc=%d\n", connect_string, rc);
                delete conn;
                rondb_destroy_handle(state);
                return -1;
            }
            delete conn;
            break;
        }

        state->connections[ci] = conn;
        state->conn_count = ci + 1;
    }

    /* Legacy alias for code using ->connection. */
    state->connection = state->connections[0];

    /* Phase 3/4: the per-connection shared Ndb objects + flush threads
     * behind the async batch pipeline are NOT created here.  They are
     * armed lazily by rondb_shim_set_async_writes(handle, 1) via
     * rondb_async_pipeline_start(), so ndb_async_writes=false (the
     * default) deployments carry no flush threads and never poll the
     * NDB API while idle. */

    std::fprintf(stderr,
        "INFO: RonDB connection pool: %d connection(s) to %s\n",
        state->conn_count, connect_string);

    *handle = state;
    return 0;
}

int rondb_shim_bootstrap(void *handle, const char *schema)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, schema);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *existing;
    NdbDictionary::Table table;
    NdbDictionary::Column key_col;
    NdbDictionary::Column value_col;
    NdbError err;

    if (state == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) {
        return -1;
    }

    existing = dict->getTable(k_probe_table);
    if (existing != nullptr) {
        return 0;
    }

    table.setName(k_probe_table);

    key_col.setName(k_probe_id_col);
    key_col.setType(NdbDictionary::Column::Unsigned);
    key_col.setPrimaryKey(true);
    key_col.setPartitionKey(true);
    key_col.setNullable(false);
    table.addColumn(key_col);

    value_col.setName(k_probe_value_col);
    value_col.setType(NdbDictionary::Column::Unsigned);
    value_col.setNullable(false);
    table.addColumn(value_col);

    if (dict->createTable(table) != 0) {
        err = dict->getNdbError();
        if (err.classification == NdbError::SchemaObjectExists) {
            return 0;
        }
        return rondb_report_error(err, "createTable(pnfs_mds_probe)");
    }

    return 0;
}

int rondb_shim_probe(void *handle)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    unsigned int expected;
    unsigned int actual;

    if (state == nullptr) {
        return -1;
    }

    expected = static_cast<unsigned int>(std::time(nullptr));
    if (expected == 0U) {
        expected = 1U;
    }

    if (rondb_write_probe_value(state, expected) != 0) {
        return -1;
    }
    if (rondb_read_probe_value(state, &actual) != 0) {
        return -1;
    }
    if (actual != expected) {
        std::fprintf(stderr,
            "ERROR: RonDB probe value mismatch: expected=%u actual=%u\n",
            expected, actual);
        return -1;
    }

    return 0;
}

int rondb_shim_cleanup(void *handle, const char *schema)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, schema);
    NdbDictionary::Dictionary *dict;
    NdbError err;

    if (state == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) {
        return -1;
    }

    if (dict->dropTable(k_probe_table) != 0) {
        err = dict->getNdbError();
        if (err.classification == NdbError::NoDataFound ||
            err.classification == NdbError::SchemaError) {
            return 0;
        }
        return rondb_report_error(err, "dropTable(pnfs_mds_probe)");
    }

    return 0;
}

void rondb_shim_disconnect(void *handle)
{
    rondb_destroy_handle(static_cast<rondb_shim_handle *>(handle));
}

void rondb_shim_set_async_writes(void *handle, int enabled)
{
    rondb_shim_handle *state =
        static_cast<rondb_shim_handle *>(handle);
    if (state == nullptr) {
        return;
    }

    if (enabled != 0) {
        /* Arm the pipeline before publishing the flag so the create
         * paths never observe async_writes=true with no flush
         * threads.  (rondb_async_lock also tolerates an unarmed
         * context by returning nullptr, which falls back to the
         * synchronous route.) */
        int armed = rondb_async_pipeline_start(state);
        std::fprintf(stderr,
            "INFO: RonDB async write pipeline armed on %d/%d "
            "connection(s)\n", armed, state->conn_count);
    }

    state->async_writes.store(enabled != 0,
                              std::memory_order_release);
}

/* Accumulate one Ndb object's client counters into *out.  getClientStat
 * reads plain per-object counters the NDB client library maintains on
 * every operation anyway; reading them from the metrics thread while
 * the owning worker thread mutates them is a benign monitoring race
 * (values may lag by in-flight operations). */
static void rondb_accumulate_client_stats(const Ndb *ndb,
                                          struct rondb_client_stats *out)
{
    if (ndb == nullptr) {
        return;
    }
    out->exec_waits    += ndb->getClientStat(Ndb::WaitExecCompleteCount);
    out->scan_waits    += ndb->getClientStat(Ndb::WaitScanResultCount);
    out->meta_waits    += ndb->getClientStat(Ndb::WaitMetaRequestCount);
    out->wait_nanos    += ndb->getClientStat(Ndb::WaitNanosCount);
    out->bytes_sent    += ndb->getClientStat(Ndb::BytesSentCount);
    out->bytes_recvd   += ndb->getClientStat(Ndb::BytesRecvdCount);
    out->txn_started   += ndb->getClientStat(Ndb::TransStartCount);
    out->txn_committed += ndb->getClientStat(Ndb::TransCommitCount);
    out->txn_aborted   += ndb->getClientStat(Ndb::TransAbortCount);
    out->txn_closed    += ndb->getClientStat(Ndb::TransCloseCount);
    out->pk_ops        += ndb->getClientStat(Ndb::PkOpCount);
    out->uk_ops        += ndb->getClientStat(Ndb::UkOpCount);
    out->table_scans   += ndb->getClientStat(Ndb::TableScanCount);
    out->range_scans   += ndb->getClientStat(Ndb::RangeScanCount);
    out->read_rows     += ndb->getClientStat(Ndb::ReadRowCount);
    out->client_objects++;
}

int rondb_shim_client_stats(void *handle, struct rondb_client_stats *out)
{
    rondb_shim_handle *state =
        static_cast<rondb_shim_handle *>(handle);

    if (state == nullptr || out == nullptr) {
        return -1;
    }
    std::memset(out, 0, sizeof(*out));

    /* Thread-local worker Ndb objects.  The registry lock only guards
     * the vector itself; see rondb_accumulate_client_stats for the
     * counter-read race rationale. */
    {
        std::lock_guard<std::mutex> lock(state->pool_mutex);
        for (const Ndb *ndb : state->pool_all) {
            rondb_accumulate_client_stats(ndb, out);
        }
    }

    /* Async pipeline Ndb objects (one per connection when armed). */
    for (int ci = 0; ci < state->conn_count; ci++) {
        rondb_accumulate_client_stats(state->conn_ctxs[ci].ndb, out);
    }

    return 0;
}

/* -----------------------------------------------------------------------
 * Stage B -- metadata table DDL + row-level CRUD + atomic helpers.
 *
 * Table names and column names are defined in rondb_schema.h and
 * referenced via the RONDB_TBL_* / RONDB_*_COL_* macros.
 * Inode serialisation uses rondb_inode_serialize/deserialize from
 * rondb_schema.c across the C/C++ boundary.
 * ----------------------------------------------------------------------- */

/* NDB lock modes mapped from read_mode parameter. */
static NdbOperation::LockMode rondb_map_lock_mode(int read_mode)
{
    switch (read_mode) {
    case 1:  return NdbOperation::LM_Read;       /* SHARED */
    case 2:  return NdbOperation::LM_Exclusive;   /* EXCLUSIVE */
    default: return NdbOperation::LM_CommittedRead; /* COMMITTED */
    }
}

static int rondb_drop_table_if_exists(NdbDictionary::Dictionary *dict,
                                      const char *table_name)
{
    if (dict->dropTable(table_name) != 0) {
        NdbError err = dict->getNdbError();
        if (err.classification == NdbError::NoDataFound ||
            err.classification == NdbError::SchemaError) {
            /* Table doesn't exist -- flush stale cache entry anyway. */
            dict->invalidateTable(table_name);
            return 0;
        }
        return rondb_report_error(err, table_name);
    }
    /* Invalidate API-side dictionary cache so subsequent createTable
     * and getTable calls see the table as gone.  Without this, the
     * NDB API may return a stale table pointer after drop+create. */
    dict->invalidateTable(table_name);
    return 0;
}

static int rondb_equal_u64(NdbOperation *op, const char *column, uint64_t value)
{
    return op->equal(column, static_cast<Uint64>(value));
}

static int rondb_set_value_u64(NdbOperation *op, const char *column, uint64_t value)
{
    return op->setValue(column, static_cast<Uint64>(value));
}

/*
 * Write a Bigunsigned or Unsigned partition key for an
 * Ndb::startTransaction() hint.  startTransaction() uses the hash of
 * these bytes to choose the node that coordinates the transaction, and
 * NDB hashes such keys in host byte order, so the value is written as
 * its own in-memory bytes rather than in the big-endian order
 * fdb_put_u64() uses.
 */
static void rondb_put_hint_u64(uint8_t *dst, uint64_t value)
{
    std::memcpy(dst, &value, sizeof(value));
}

static void rondb_put_hint_u32(uint8_t *dst, uint32_t value)
{
    std::memcpy(dst, &value, sizeof(value));
}

static int rondb_now_ns(uint64_t *out_now_ns)
{
    struct timespec now;

    if (out_now_ns == nullptr) {
        return -1;
    }
    if (clock_gettime(CLOCK_REALTIME, &now) != 0) {
        std::perror("clock_gettime");
        return -1;
    }

    *out_now_ns = ((uint64_t)now.tv_sec * 1000000000ULL) +
                  (uint64_t)now.tv_nsec;
    return 0;
}

static bool rondb_lock_mode_valid(uint8_t lock_mode)
{
    return lock_mode == RONDB_LOCK_MODE_SHARED ||
           lock_mode == RONDB_LOCK_MODE_EXCLUSIVE;
}

static bool rondb_lock_row_not_found(const NdbError &err)
{
    return err.code == 626 || err.classification == NdbError::NoDataFound;
}

static uint32_t rondb_u32_max(uint32_t a, uint32_t b)
{
    return (a > b) ? a : b;
}

static uint64_t rondb_u64_max(uint64_t a, uint64_t b)
{
    return (a > b) ? a : b;
}
static int rondb_encode_varbinary_value(const uint8_t *value,
                                        uint32_t value_len,
                                        uint32_t prefix_len,
                                        uint8_t *encoded,
                                        uint32_t encoded_cap,
                                        uint32_t *encoded_len_out)
{
    if (encoded == nullptr || encoded_len_out == nullptr ||
        (prefix_len != 1U && prefix_len != 2U) ||
        encoded_cap < value_len + prefix_len ||
        (value_len > 0U && value == nullptr)) {
        return -1;
    }

    /* Write length prefix (1- or 2-byte LE). */
    encoded[0] = (uint8_t)(value_len & 0xFFU);
    if (prefix_len == 2U) {
        encoded[1] = (uint8_t)((value_len >> 8U) & 0xFFU);
    }
    /* Copy payload (may be zero-length). */
    if (value_len > 0U) {
        std::memcpy(encoded + prefix_len, value, value_len);
    }

    *encoded_len_out = value_len + prefix_len;
    return 0;
}

static int rondb_encode_varbinary_string(const char *value,
                                         uint32_t prefix_len,
                                         uint8_t *encoded,
                                         uint32_t encoded_cap,
                                         uint32_t *encoded_len_out)
{
    if (value == nullptr) {
        return -1;
    }

    return rondb_encode_varbinary_value((const uint8_t *)value,
                                        (uint32_t)std::strlen(value),
                                        prefix_len,
                                        encoded,
                                        encoded_cap,
                                        encoded_len_out);
}

static int rondb_decode_varbinary_string_attr(const NdbRecAttr *attr,
                                              char *out, size_t out_cap)
{
    const char *ref;
    uint32_t data_len;
    uint32_t copy_len;

    if (out == nullptr || out_cap == 0U) {
        return -1;
    }

    out[0] = '\0';
    if (attr == nullptr) {
        return 0;
    }
    ref = attr->aRef();
    if (ref == nullptr) {
        return 0;
    }

    data_len = (uint32_t)(uint8_t)ref[0];
    copy_len = (data_len < (uint32_t)(out_cap - 1U))
             ? data_len : (uint32_t)(out_cap - 1U);
    if (copy_len > 0U) {
        std::memcpy(out, ref + 1, copy_len);
    }
    out[copy_len] = '\0';
    return 0;
}

static int rondb_decode_lvb_value_attr(const NdbRecAttr *attr,
                                       uint8_t *out, uint32_t out_cap,
                                       uint32_t *out_len)
{
    const char *ref;
    uint32_t data_len;

    if (out_len == nullptr) {
        return -1;
    }

    *out_len = 0;
    if (attr == nullptr) {
        return 0;
    }
    ref = attr->aRef();
    if (ref == nullptr) {
        return 0;
    }

    data_len = (uint32_t)(uint8_t)ref[0] |
               ((uint32_t)(uint8_t)ref[1] << 8U);
    if (data_len > out_cap || (data_len > 0U && out == nullptr)) {
        return -1;
    }
    if (data_len > 0U) {
        std::memcpy(out, ref + 2, data_len);
    }
    *out_len = data_len;
    return 0;
}

static int rondb_lock_partition_hint_from_key(uint8_t resource_class,
                                              const uint8_t *resource_key,
                                              uint32_t key_len,
                                              uint64_t *partition_hint_out)
{
    if (resource_key == nullptr || partition_hint_out == nullptr ||
        key_len < sizeof(uint64_t)) {
        return -1;
    }

    switch (resource_class) {
    case RONDB_LOCK_CLASS_TOPOLOGY:
        if (key_len != sizeof(uint64_t) ||
            fdb_get_u64(resource_key) != RONDB_TOPOLOGY_SENTINEL) {
            return -1;
        }
        break;
    case RONDB_LOCK_CLASS_PARENT_NAME:
        break;
    case RONDB_LOCK_CLASS_DIR_MUTATION:
    case RONDB_LOCK_CLASS_INODE_ATTR:
        if (key_len != sizeof(uint64_t)) {
            return -1;
        }
        break;
    default:
        return -1;
    }

    *partition_hint_out = fdb_get_u64(resource_key);
    return 0;
}

static int rondb_add_lock_resource_insert(NdbTransaction *tx,
                                          const NdbDictionary::Table *tbl,
                                          uint64_t partition_hint,
                                          uint8_t resource_class,
                                          const uint8_t *resource_key_value,
                                          uint32_t resource_key_value_len,
                                          uint8_t lock_mode,
                                          uint32_t holder_count,
                                          uint32_t owner_mds_id,
                                          uint64_t owner_epoch,
                                          uint64_t fencing_epoch,
                                          uint64_t granted_at_ns,
                                          uint32_t ttl_ms)
{
    NdbOperation *op = tx->getNdbOperation(tbl);

    if (op == nullptr) {
        return -1;
    }

    op->insertTuple();
    (void)rondb_set_value_u64(op, RONDB_LK_COL_PART_HINT, partition_hint);
    op->setValue(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    op->setValue(RONDB_LK_COL_RES_KEY,
                 (const char *)resource_key_value,
                 resource_key_value_len);
    op->setValue(RONDB_LK_COL_LOCK_MODE, (Uint32)lock_mode);
    op->setValue(RONDB_LK_COL_HOLDER_COUNT, holder_count);
    op->setValue(RONDB_LK_COL_OWNER_MDS, owner_mds_id);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_OWNER_EPOCH, owner_epoch);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_FENCE_EPOCH, fencing_epoch);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_GRANTED_AT, granted_at_ns);
    op->setValue(RONDB_LK_COL_TTL_MS, ttl_ms);
    return 0;
}

static int rondb_add_lock_resource_update(NdbTransaction *tx,
                                          const NdbDictionary::Table *tbl,
                                          uint64_t partition_hint,
                                          uint8_t resource_class,
                                          const uint8_t *resource_key_value,
                                          uint32_t resource_key_value_len,
                                          uint8_t lock_mode,
                                          uint32_t holder_count,
                                          uint32_t owner_mds_id,
                                          uint64_t owner_epoch,
                                          uint64_t fencing_epoch,
                                          uint64_t granted_at_ns,
                                          uint32_t ttl_ms)
{
    NdbOperation *op = tx->getNdbOperation(tbl);

    if (op == nullptr) {
        return -1;
    }

    op->updateTuple();
    (void)rondb_equal_u64(op, RONDB_LK_COL_PART_HINT, partition_hint);
    op->equal(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    op->equal(RONDB_LK_COL_RES_KEY,
              (const char *)resource_key_value,
              resource_key_value_len);
    op->setValue(RONDB_LK_COL_LOCK_MODE, (Uint32)lock_mode);
    op->setValue(RONDB_LK_COL_HOLDER_COUNT, holder_count);
    op->setValue(RONDB_LK_COL_OWNER_MDS, owner_mds_id);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_OWNER_EPOCH, owner_epoch);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_FENCE_EPOCH, fencing_epoch);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_GRANTED_AT, granted_at_ns);
    op->setValue(RONDB_LK_COL_TTL_MS, ttl_ms);
    return 0;
}

static int rondb_add_lock_resource_delete(NdbTransaction *tx,
                                          const NdbDictionary::Table *tbl,
                                          uint64_t partition_hint,
                                          uint8_t resource_class,
                                          const uint8_t *resource_key_value,
                                          uint32_t resource_key_value_len)
{
    NdbOperation *op = tx->getNdbOperation(tbl);

    if (op == nullptr) {
        return -1;
    }

    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_LK_COL_PART_HINT, partition_hint);
    op->equal(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    op->equal(RONDB_LK_COL_RES_KEY,
              (const char *)resource_key_value,
              resource_key_value_len);
    return 0;
}

static int rondb_add_lock_holder_insert(NdbTransaction *tx,
                                        const NdbDictionary::Table *tbl,
                                        uint64_t partition_hint,
                                        uint8_t resource_class,
                                        const uint8_t *resource_key_value,
                                        uint32_t resource_key_value_len,
                                        uint8_t lock_mode,
                                        uint32_t owner_mds_id,
                                        uint64_t owner_epoch,
                                        uint64_t fencing_epoch,
                                        uint64_t granted_at_ns,
                                        uint32_t ttl_ms)
{
    NdbOperation *op = tx->getNdbOperation(tbl);

    if (op == nullptr) {
        return -1;
    }

    op->insertTuple();
    (void)rondb_set_value_u64(op, RONDB_LK_COL_PART_HINT, partition_hint);
    op->setValue(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    op->setValue(RONDB_LK_COL_RES_KEY,
                 (const char *)resource_key_value,
                 resource_key_value_len);
    op->setValue(RONDB_LK_COL_OWNER_MDS, owner_mds_id);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_OWNER_EPOCH, owner_epoch);
    op->setValue(RONDB_LK_COL_LOCK_MODE, (Uint32)lock_mode);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_FENCE_EPOCH, fencing_epoch);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_GRANTED_AT, granted_at_ns);
    op->setValue(RONDB_LK_COL_TTL_MS, ttl_ms);
    return 0;
}

static int rondb_add_lock_holder_update(NdbTransaction *tx,
                                        const NdbDictionary::Table *tbl,
                                        uint64_t partition_hint,
                                        uint8_t resource_class,
                                        const uint8_t *resource_key_value,
                                        uint32_t resource_key_value_len,
                                        uint8_t lock_mode,
                                        uint32_t owner_mds_id,
                                        uint64_t owner_epoch,
                                        uint64_t fencing_epoch,
                                        uint64_t granted_at_ns,
                                        uint32_t ttl_ms)
{
    NdbOperation *op = tx->getNdbOperation(tbl);

    if (op == nullptr) {
        return -1;
    }

    op->updateTuple();
    (void)rondb_equal_u64(op, RONDB_LK_COL_PART_HINT, partition_hint);
    op->equal(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    op->equal(RONDB_LK_COL_RES_KEY,
              (const char *)resource_key_value,
              resource_key_value_len);
    op->equal(RONDB_LK_COL_OWNER_MDS, owner_mds_id);
    (void)rondb_equal_u64(op, RONDB_LK_COL_OWNER_EPOCH, owner_epoch);
    op->setValue(RONDB_LK_COL_LOCK_MODE, (Uint32)lock_mode);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_FENCE_EPOCH, fencing_epoch);
    (void)rondb_set_value_u64(op, RONDB_LK_COL_GRANTED_AT, granted_at_ns);
    op->setValue(RONDB_LK_COL_TTL_MS, ttl_ms);
    return 0;
}

static int rondb_add_lock_holder_delete(NdbTransaction *tx,
                                        const NdbDictionary::Table *tbl,
                                        uint64_t partition_hint,
                                        uint8_t resource_class,
                                        const uint8_t *resource_key_value,
                                        uint32_t resource_key_value_len,
                                        uint32_t owner_mds_id,
                                        uint64_t owner_epoch)
{
    NdbOperation *op = tx->getNdbOperation(tbl);

    if (op == nullptr) {
        return -1;
    }

    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_LK_COL_PART_HINT, partition_hint);
    op->equal(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    op->equal(RONDB_LK_COL_RES_KEY,
              (const char *)resource_key_value,
              resource_key_value_len);
    op->equal(RONDB_LK_COL_OWNER_MDS, owner_mds_id);
    (void)rondb_equal_u64(op, RONDB_LK_COL_OWNER_EPOCH, owner_epoch);
    return 0;
}

/**
 * Emit an interpreted-update on a parent inode row within an existing
 * NDB transaction.  Atomically adjusts nlink and change_ctr at the
 * data node (no read-modify-write race), and sets mtime/ctime.
 *
 * Uses interpretedUpdateTuple + incValue/subValue which execute entirely
 * at the NDB data node -- zero extra round trips, immune to the
 * read-modify-write race that caused BUG-1 (nlink corruption under
 * concurrent multi-MDS mutations in the same directory).
 *
 * @param tx             Active NDB transaction.
 * @param ino_tbl        The mds_inodes table descriptor.
 * @param parent_fileid  PK of the parent inode.
 * @param nlink_delta    +1 (dir create), -1 (dir remove), 0 (file ops).
 * @return 0 on success, -1 on error.
 */
/* Experimental scale knob (env PNFS_RELAX_DIR_CHANGE=1): skip the
 * synchronous change-counter + mtime bump on the PARENT directory inode
 * for FILE create/remove (parent_nlink_delta == 0).  That bump is an
 * exclusive lock on one shared row that serialises every same-directory
 * metadata op -- the dominant scale bottleneck for both shared-dir create
 * and mass remove.  The directory's NFS changeid/mtime then lags, which
 * is acceptable for scale/benchmark workloads.  Directory ops (nlink
 * delta != 0) always update, preserving nlink correctness. */
static const bool g_relax_dir_change =
    (std::getenv("PNFS_RELAX_DIR_CHANGE") != nullptr);

static int rondb_interpreted_parent_update(
    NdbTransaction *tx,
    const NdbDictionary::Table *ino_tbl,
    uint64_t parent_fileid,
    int32_t nlink_delta)
{
    NdbOperation *op = tx->getNdbOperation(ino_tbl);
    struct timespec now;

    if (op == nullptr) {
        return -1;
    }

    op->interpretedUpdateTuple();
    (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, parent_fileid);

    /* Atomic nlink delta -- executed at the data node. */
    if (nlink_delta > 0) {
        op->incValue(RONDB_INO_COL_NLINK, (Uint32)nlink_delta);
    } else if (nlink_delta < 0) {
        op->subValue(RONDB_INO_COL_NLINK, (Uint32)(-nlink_delta));
    }

    /* Atomic change counter increment. */
    op->incValue(RONDB_INO_COL_CHANGE, (Uint64)1);

    /* Absolute mtime + ctime -- both concurrent writers set ~same wall
     * time; last-writer-wins is acceptable for timestamps. */
    clock_gettime(CLOCK_REALTIME, &now);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_MTIME_SEC,
                              (uint64_t)now.tv_sec);
    op->setValue(RONDB_INO_COL_MTIME_NSEC, (Uint32)now.tv_nsec);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_CTIME_SEC,
                              (uint64_t)now.tv_sec);
    op->setValue(RONDB_INO_COL_CTIME_NSEC, (Uint32)now.tv_nsec);

    return 0;
}

static void rondb_set_inode_values(NdbOperation *op,
                                   const struct mds_inode *ino,
                                   uint32_t shard)
{
    op->setValue(RONDB_INO_COL_TYPE, (Uint32)(uint8_t)ino->type);
    op->setValue(RONDB_INO_COL_MODE, ino->mode);
    op->setValue(RONDB_INO_COL_NLINK, ino->nlink);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_UID, ino->uid);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_GID, ino->gid);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_FILE_SIZE, ino->size);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_SPACE_USED, ino->space_used);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_ATIME_SEC,
                              (uint64_t)ino->atime.tv_sec);
    op->setValue(RONDB_INO_COL_ATIME_NSEC, (Uint32)ino->atime.tv_nsec);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_MTIME_SEC,
                              (uint64_t)ino->mtime.tv_sec);
    op->setValue(RONDB_INO_COL_MTIME_NSEC, (Uint32)ino->mtime.tv_nsec);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_CTIME_SEC,
                              (uint64_t)ino->ctime.tv_sec);
    op->setValue(RONDB_INO_COL_CTIME_NSEC, (Uint32)ino->ctime.tv_nsec);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_CHANGE, ino->change);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_GENERATION, ino->generation);
    op->setValue(RONDB_INO_COL_FLAGS, ino->flags);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_CREATE_VERF, ino->create_verf);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_PARENT, ino->parent_fileid);
    op->setValue(RONDB_INO_COL_HOME_SHARD, shard);
    /* NOTE: synth_suid/synth_sgid (v8 stored synthetic DS owner) are
     * deliberately NOT written here.  This helper is shared by create
     * (insertTuple) and read-modify-write (updateTuple).  An updateTuple
     * that does not setValue the synth columns leaves them unchanged, so
     * every RMW path (setattr, nlink adjust, ...) preserves the stored
     * pair automatically.  The synth columns are stamped once, explicitly,
     * at the create-insert sites (rondb_set_inode_synth). */
}

/* Stamp the v8 synthetic DS owner on a create-insert op.  Call right after
 * rondb_set_inode_values() on an insertTuple.  GUARDED on getColumn so a
 * cluster whose mds_inodes table predates v8 (columns not yet added) still
 * accepts creates -- the file simply has no stored synth and falls back to
 * the legacy owner-chown layout path. */
static void rondb_set_inode_synth(NdbOperation *op,
                                  const NdbDictionary::Table *tbl,
                                  const struct mds_inode *ino)
{
    if (tbl == nullptr ||
        tbl->getColumn(RONDB_INO_COL_SYNTH_SUID) == nullptr) {
        return;
    }
    op->setValue(RONDB_INO_COL_SYNTH_SUID, ino->synth_suid);
    op->setValue(RONDB_INO_COL_SYNTH_SGID, ino->synth_sgid);
}

/* v9 inline single-stripe DS map writer.  Same one-way, insert-only,
 * getColumn-guarded contract as rondb_set_inode_synth: written only at
 * create-insert (never in the shared updateTuple RMW path, so a later
 * setattr can't clobber it), and skipped when the columns are absent
 * (pre-v9 table) so creates still succeed and fall back to the side
 * tables.  Only emits values when the inode actually carries an inline
 * entry (MDS_IFLAG_INLINE_STRIPE set); otherwise leaves the columns NULL. */
static void rondb_set_inode_inline_stripe(NdbOperation *op,
                                          const NdbDictionary::Table *tbl,
                                          const struct mds_inode *ino)
{
    if (tbl == nullptr ||
        tbl->getColumn(RONDB_INO_COL_DS_ID) == nullptr) {
        return;
    }
    if (!(ino->flags & MDS_IFLAG_INLINE_STRIPE)) {
        return;
    }
    uint32_t fhl = ino->inline_fh_len;
    if (fhl > MDS_NFS_FH_MAX) { fhl = MDS_NFS_FH_MAX; }
    op->setValue(RONDB_INO_COL_DS_ID, ino->inline_ds_id);
    /* The inline entry's unit column is 32-bit; the create path pins
     * an inline single-stripe file to 65536 (rondb_inode_try_inline_
     * stripe) and rondb_inode_serialize() refuses a wider value, so
     * the value always fits here. */
    op->setValue(RONDB_INO_COL_STRIPE_UNIT, (Uint32)ino->stripe_unit);
    op->setValue(RONDB_INO_COL_NFS_FH_LEN, fhl);
    /* Encode nfs_fh as VARBINARY(128): 1-byte length prefix + data. */
    {
        uint8_t fh_vb[1 + MDS_NFS_FH_MAX];
        uint32_t fh_vb_len = 0;
        if (rondb_encode_varbinary_value(ino->inline_fh, fhl, 1U,
                                         fh_vb, sizeof(fh_vb),
                                         &fh_vb_len) == 0) {
            op->setValue(RONDB_INO_COL_NFS_FH,
                         (const char *)fh_vb, fh_vb_len);
        } else {
            uint8_t empty_vb[1] = {0};
            op->setValue(RONDB_INO_COL_NFS_FH,
                         (const char *)empty_vb, 1);
        }
    }
}

/* v9 create-side helper: if this create is a single-stripe file
 * (stripe_count == 1 -- the prealloc V1 / mirror==1 case), stamp its one
 * DS entry (ds_id, nfs_fh) from stripe_buf into the inode's inline fields
 * and set MDS_IFLAG_INLINE_STRIPE, so the entry is stored on the inode
 * instead of the mds_stripe_maps/entries side tables.  Returns true when
 * inlined (caller then SKIPS the stripe-table writes).  MUST run before
 * rondb_set_inode_values() so the flag is persisted in the FLAGS column.
 * Falls back (returns false) on multi-stripe or a malformed/oversized
 * entry, keeping the legacy side-table path. */
static bool rondb_inode_try_inline_stripe(struct mds_inode *ino,
                                          const uint8_t *stripe_buf,
                                          uint32_t stripe_count,
                                          uint32_t stripe_len)
{
    if (stripe_buf == nullptr || stripe_count != 1 || stripe_len < 8) {
        return false;
    }
    uint32_t ds_id  = fdb_get_u32(stripe_buf);
    uint32_t fh_len = fdb_get_u32(stripe_buf + 4);
    /* Require a real FH: a DS_PENDING create (fh_len==0, DS file not yet
     * online) keeps the side tables so the existing late FH-capture update
     * path still lands the handle.  Prealloc-backed creates already carry
     * the FH here and take the inline path. */
    if (ds_id >= 65536U || fh_len == 0 || fh_len > MDS_NFS_FH_MAX ||
        fh_len > stripe_len - 8) {
        return false;
    }
    ino->flags        |= MDS_IFLAG_INLINE_STRIPE;
    ino->stripe_count  = 1;
    ino->mirror_count  = 1;
    ino->stripe_unit   = 65536U;   /* matches the side-table header default */
    ino->inline_ds_id  = ds_id;
    ino->inline_fh_len = fh_len;
    std::memset(ino->inline_fh, 0, MDS_NFS_FH_MAX);
    if (fh_len > 0) {
        std::memcpy(ino->inline_fh, stripe_buf + 8, fh_len);
    }
    return true;
}

/* v9 inline single-stripe READ helpers -- the read/pack counterpart to
 * rondb_set_inode_inline_stripe, shared by every inode-read site that packs
 * the wire image.  getColumn-guarded like the synth read so a pre-v9 table
 * (columns absent) doesn't abort the read txn (NDB 4350); absent/NULL packs
 * as an empty inline entry (flag stays clear -> reader falls back to the
 * side tables). */
struct rondb_inline_stripe_attrs {
    NdbRecAttr *a_dsid;
    NdbRecAttr *a_unit;
    NdbRecAttr *a_fhlen;
    NdbRecAttr *a_fh;
};

/**
 * Request the v9 inline-stripe columns on @op.
 *
 * An ABSENT column set (pre-v9 table) is a legitimate outcome: the
 * handles stay NULL and the packer emits an empty inline entry, so the
 * reader falls back to the side tables.  A column set that IS present
 * but whose getValue() fails is a different condition and is reported
 * as such, so that a resource failure is not indistinguishable from
 * "this file has no inline DS map".
 *
 * @return 0 on success (including the legitimately-absent case),
 *         -2 when a present column's getValue() failed.
 */
static int rondb_get_inode_inline_stripe(NdbOperation *op,
                                         const NdbDictionary::Table *tbl,
                                         struct rondb_inline_stripe_attrs *o)
{
    o->a_dsid = o->a_unit = o->a_fhlen = o->a_fh = nullptr;
    if (tbl == nullptr ||
        tbl->getColumn(RONDB_INO_COL_DS_ID) == nullptr) {
        return 0;   /* pre-v9 table -- packs as "no inline entry" */
    }
    o->a_dsid  = op->getValue(RONDB_INO_COL_DS_ID, nullptr);
    o->a_unit  = op->getValue(RONDB_INO_COL_STRIPE_UNIT, nullptr);
    o->a_fhlen = op->getValue(RONDB_INO_COL_NFS_FH_LEN, nullptr);
    o->a_fh    = op->getValue(RONDB_INO_COL_NFS_FH, nullptr);
    if (o->a_dsid == nullptr || o->a_unit == nullptr ||
        o->a_fhlen == nullptr || o->a_fh == nullptr) {
        return -2;
    }
    return 0;
}

/* Pack the v9 inline trailer (ds_id, stripe_unit, nfs_fh_len, nfs_fh[128
 * padded]) at *pp, advancing *pp.  Byte layout MUST match the v9 trailer in
 * rondb_inode_serialize()/deserialize(). */
static void rondb_pack_inode_inline_stripe(uint8_t **pp,
                                    const struct rondb_inline_stripe_attrs *a)
{
    uint8_t *p = *pp;
    uint32_t dsid = (a->a_dsid != nullptr && !a->a_dsid->isNULL())
                        ? a->a_dsid->u_32_value() : 0U;
    uint32_t unit = (a->a_unit != nullptr && !a->a_unit->isNULL())
                        ? a->a_unit->u_32_value() : 0U;
    uint32_t fhl  = (a->a_fhlen != nullptr && !a->a_fhlen->isNULL())
                        ? a->a_fhlen->u_32_value() : 0U;
    if (fhl > MDS_NFS_FH_MAX) { fhl = MDS_NFS_FH_MAX; }
    fdb_put_u32(p, dsid); p += 4;
    fdb_put_u32(p, unit); p += 4;
    fdb_put_u32(p, fhl);  p += 4;
    std::memset(p, 0, MDS_NFS_FH_MAX);
    if (a->a_fh != nullptr && !a->a_fh->isNULL() && fhl > 0) {
        /* VARBINARY(128): 1-byte length prefix + data. */
        const char *fh_ptr = a->a_fh->aRef();
        if (fh_ptr != nullptr) {
            uint32_t vb_len = (uint32_t)(uint8_t)fh_ptr[0];
            if (vb_len > MDS_NFS_FH_MAX) { vb_len = MDS_NFS_FH_MAX; }
            std::memcpy(p, fh_ptr + 1, vb_len);
        }
    }
    p += MDS_NFS_FH_MAX;
    *pp = p;
}

/* -----------------------------------------------------------------------
 * Shared inode read + wire-pack helpers
 *
 * EVERY shim path that reads an mds_inodes row and materialises the
 * rondb_inode wire image MUST use this pair.
 *
 * The column set has grown by a trailer per schema version (v8
 * synthetic DS owner, v9 inline single-stripe DS map) and will grow
 * again.  One fetch and one packer gives an added field exactly one
 * place to be handled, instead of one per hand-rolled copy of the
 * column list.
 * ----------------------------------------------------------------------- */

/** Complete NdbRecAttr set for one mds_inodes row. */
struct rondb_inode_attrs {
    /* v1 base -- always present. */
    NdbRecAttr *a_type, *a_mode, *a_nlink;
    NdbRecAttr *a_uid, *a_gid;
    NdbRecAttr *a_size, *a_sused;
    NdbRecAttr *a_atsec, *a_atnsec;
    NdbRecAttr *a_mtsec, *a_mtnsec;
    NdbRecAttr *a_ctsec, *a_ctnsec;
    NdbRecAttr *a_change, *a_gen;
    NdbRecAttr *a_flags, *a_verf;
    NdbRecAttr *a_parent, *a_shard;
    /* v8 stored synthetic DS owner -- NULL on a pre-v8 table. */
    NdbRecAttr *a_ssuid, *a_ssgid;
    /* v9 inline single-stripe DS map -- NULL members on a pre-v9 table. */
    struct rondb_inline_stripe_attrs inl;
};

/**
 * Request every mds_inodes column on @op.
 *
 * The v8 / v9 columns are getColumn-guarded: asking for a column the
 * table does not have aborts the entire read transaction (NDB 4350), so
 * on an older table they are skipped here and pack as zeros.  Note the
 * two distinct meanings of a NULL handle -- "column absent from this
 * table" (fine) versus "column present, getValue() failed" (an error) --
 * are deliberately NOT conflated; see rondb_get_inode_inline_stripe.
 *
 * @return  0  every requested handle was obtained.  Any NULL v8/v9
 *             handle then unambiguously means the column is absent, so
 *             rondb_pack_inode_attrs may treat it as "pack zeros".
 *         -1  invalid arguments (programming error).  No NDB call was
 *             made, so there is NO transaction error to report -- do
 *             not call tx->getNdbError() on this path.
 *         -2  an NDB getValue() failed (e.g. operation exhaustion).
 *             The failure is recorded on the transaction, so
 *             tx->getNdbError() is meaningful here.
 *
 * On any non-zero return the caller must not dereference the set and
 * should abort the transaction.
 */
static int rondb_get_inode_attrs(NdbOperation *op,
                                 const NdbDictionary::Table *tbl,
                                 struct rondb_inode_attrs *a)
{
    if (op == nullptr || tbl == nullptr || a == nullptr) {
        return -1;
    }

    a->a_type   = op->getValue(RONDB_INO_COL_TYPE, nullptr);
    a->a_mode   = op->getValue(RONDB_INO_COL_MODE, nullptr);
    a->a_nlink  = op->getValue(RONDB_INO_COL_NLINK, nullptr);
    a->a_uid    = op->getValue(RONDB_INO_COL_UID, nullptr);
    a->a_gid    = op->getValue(RONDB_INO_COL_GID, nullptr);
    a->a_size   = op->getValue(RONDB_INO_COL_FILE_SIZE, nullptr);
    a->a_sused  = op->getValue(RONDB_INO_COL_SPACE_USED, nullptr);
    a->a_atsec  = op->getValue(RONDB_INO_COL_ATIME_SEC, nullptr);
    a->a_atnsec = op->getValue(RONDB_INO_COL_ATIME_NSEC, nullptr);
    a->a_mtsec  = op->getValue(RONDB_INO_COL_MTIME_SEC, nullptr);
    a->a_mtnsec = op->getValue(RONDB_INO_COL_MTIME_NSEC, nullptr);
    a->a_ctsec  = op->getValue(RONDB_INO_COL_CTIME_SEC, nullptr);
    a->a_ctnsec = op->getValue(RONDB_INO_COL_CTIME_NSEC, nullptr);
    a->a_change = op->getValue(RONDB_INO_COL_CHANGE, nullptr);
    a->a_gen    = op->getValue(RONDB_INO_COL_GENERATION, nullptr);
    a->a_flags  = op->getValue(RONDB_INO_COL_FLAGS, nullptr);
    a->a_verf   = op->getValue(RONDB_INO_COL_CREATE_VERF, nullptr);
    a->a_parent = op->getValue(RONDB_INO_COL_PARENT, nullptr);
    a->a_shard  = op->getValue(RONDB_INO_COL_HOME_SHARD, nullptr);

    /* v1 base columns are mandatory on every table version. */
    if (a->a_type == nullptr || a->a_mode == nullptr ||
        a->a_nlink == nullptr || a->a_uid == nullptr ||
        a->a_gid == nullptr || a->a_size == nullptr ||
        a->a_sused == nullptr || a->a_atsec == nullptr ||
        a->a_atnsec == nullptr || a->a_mtsec == nullptr ||
        a->a_mtnsec == nullptr || a->a_ctsec == nullptr ||
        a->a_ctnsec == nullptr || a->a_change == nullptr ||
        a->a_gen == nullptr || a->a_flags == nullptr ||
        a->a_verf == nullptr || a->a_parent == nullptr ||
        a->a_shard == nullptr) {
        return -2;
    }

    /* v8 stored synthetic DS owner (RFC 8435 S2.2.1).  An absent column
     * pair is legitimate and packs as zeros; a PRESENT pair whose
     * getValue() fails is a real error, not "no synth owner". */
    a->a_ssuid = nullptr;
    a->a_ssgid = nullptr;
    if (tbl->getColumn(RONDB_INO_COL_SYNTH_SUID) != nullptr) {
        a->a_ssuid = op->getValue(RONDB_INO_COL_SYNTH_SUID, nullptr);
        a->a_ssgid = op->getValue(RONDB_INO_COL_SYNTH_SGID, nullptr);
        if (a->a_ssuid == nullptr || a->a_ssgid == nullptr) {
            return -2;
        }
    }

    /* v9 inline single-stripe DS map -- same absent-vs-failed
     * distinction, made inside the helper. */
    return rondb_get_inode_inline_stripe(op, tbl, &a->inl);
}

/**
 * Pack a completed inode read into the canonical RONDB_INODE_FIXED_SIZE
 * wire image consumed by rondb_inode_deserialize().
 *
 * @buf must be at least RONDB_INODE_FIXED_SIZE bytes.  Callers do NOT
 * need to pre-zero it: every byte the layout defines is written here,
 * and the slack between the last packed field and the declared fixed
 * size is zeroed explicitly so the image is always deterministic.
 *
 * @fileid is passed explicitly because it is the PK the caller read
 * with rather than a fetched column.
 *
 * Byte layout must stay in lockstep with rondb_inode_serialize() /
 * rondb_inode_deserialize() in rondb_schema.c.
 */
static void rondb_pack_inode_attrs(uint8_t *buf, uint64_t fileid,
                                   const struct rondb_inode_attrs *a)
{
    uint8_t *p = buf;

    fdb_put_u64(p, fileid);                              p += 8;
    fdb_put_u8 (p, (uint8_t)a->a_type->u_8_value());     p += 1;
    fdb_put_u32(p, a->a_mode->u_32_value());             p += 4;
    fdb_put_u32(p, a->a_nlink->u_32_value());            p += 4;
    fdb_put_u64(p, a->a_uid->u_64_value());              p += 8;
    fdb_put_u64(p, a->a_gid->u_64_value());              p += 8;
    fdb_put_u64(p, a->a_size->u_64_value());             p += 8;
    fdb_put_u64(p, a->a_sused->u_64_value());            p += 8;
    fdb_put_u64(p, a->a_atsec->u_64_value());            p += 8;
    fdb_put_u32(p, a->a_atnsec->u_32_value());           p += 4;
    fdb_put_u64(p, a->a_mtsec->u_64_value());            p += 8;
    fdb_put_u32(p, a->a_mtnsec->u_32_value());           p += 4;
    fdb_put_u64(p, a->a_ctsec->u_64_value());            p += 8;
    fdb_put_u32(p, a->a_ctnsec->u_32_value());           p += 4;
    fdb_put_u64(p, a->a_change->u_64_value());           p += 8;
    fdb_put_u64(p, a->a_gen->u_64_value());              p += 8;
    fdb_put_u32(p, a->a_flags->u_32_value());            p += 4;
    fdb_put_u64(p, a->a_verf->u_64_value());             p += 8;
    fdb_put_u64(p, a->a_parent->u_64_value());           p += 8;
    fdb_put_u32(p, a->a_shard->u_32_value());            p += 4;

    /* v8 synth trailer (NULL-safe: pre-v8 table or row -> 0). */
    fdb_put_u32(p, (a->a_ssuid != nullptr && !a->a_ssuid->isNULL())
                    ? a->a_ssuid->u_32_value() : 0U);    p += 4;
    fdb_put_u32(p, (a->a_ssgid != nullptr && !a->a_ssgid->isNULL())
                    ? a->a_ssgid->u_32_value() : 0U);    p += 4;

    /* v9 inline single-stripe trailer (NULL-safe inside the helper). */
    rondb_pack_inode_inline_stripe(&p, &a->inl);

    /* Zero the slack up to the declared fixed size so no reader ever
     * sees uninitialised bytes where a future trailer will live. */
    {
        size_t written = (size_t)(p - buf);
        if (written < (size_t)RONDB_INODE_FIXED_SIZE) {
            std::memset(p, 0,
                        (size_t)RONDB_INODE_FIXED_SIZE - written);
        }
    }
}

static int rondb_compare_name_bytes(const char *lhs, size_t lhs_len,
                                    const char *rhs, size_t rhs_len)
{
    size_t min_len = (lhs_len < rhs_len) ? lhs_len : rhs_len;
    int cmp = std::memcmp(lhs, rhs, min_len);

    if (cmp != 0) {
        return cmp;
    }
    if (lhs_len < rhs_len) {
        return -1;
    }
    if (lhs_len > rhs_len) {
        return 1;
    }
    return 0;
}

struct rondb_readdir_row {
    std::string name;
    uint64_t child_fid;
    uint8_t child_type;
};

static void rondb_readdir_sort_rows(std::vector<rondb_readdir_row> &rows)
{
    std::sort(rows.begin(), rows.end(),
              [](const rondb_readdir_row &lhs,
                 const rondb_readdir_row &rhs) {
                  return rondb_compare_name_bytes(lhs.name.data(),
                                                  lhs.name.size(),
                                                  rhs.name.data(),
                                                  rhs.name.size()) < 0;
              });
}

/** Index of the first row with name > start_after (or rows.size()). */
static size_t rondb_readdir_start_index(
    const std::vector<rondb_readdir_row> &rows,
    const char *start_after)
{
    if (start_after == nullptr || start_after[0] == '\0') {
        return 0;
    }

    size_t sa_len = std::strlen(start_after);
    for (size_t i = 0; i < rows.size(); i++) {
        if (rondb_compare_name_bytes(rows[i].name.data(),
                                   rows[i].name.size(),
                                   start_after, sa_len) > 0) {
            return i;
        }
    }
    return rows.size();
}

/** End index (exclusive) for a bounded page. */
static size_t rondb_readdir_end_index(size_t first, size_t total,
                                      uint32_t max_entries)
{
    if (max_entries == 0) {
        return total;
    }
    size_t end = first + (size_t)max_entries;
    return (end < total) ? end : total;
}

static int rondb_readdir_scan_parent(
    rondb_shim_handle *state,
    uint64_t parent_fileid,
    std::vector<rondb_readdir_row> *rows_out,
    const char *err_tag)
{
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_name, *a_cfid, *a_ctype;
    NdbError err;
    int next_rc;

    if (state == nullptr || rows_out == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 err_tag != nullptr ? err_tag : "readdir startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "readdir getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "readdir readTuples");
    }

    {
        NdbScanFilter filter(scan);
        filter.begin(NdbScanFilter::AND);
        filter.eq(tbl->getColumn(RONDB_DIR_COL_PARENT)->getColumnNo(),
                  (Uint64)parent_fileid);
        filter.end();
    }

    a_name  = scan->getValue(RONDB_DIR_COL_NAME, nullptr);
    a_cfid  = scan->getValue(RONDB_DIR_COL_CHILD_FID, nullptr);
    a_ctype = scan->getValue(RONDB_DIR_COL_CHILD_TYPE, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "readdir exec");
    }

    rows_out->clear();
    while ((next_rc = scan->nextResult(true)) == 0) {
        uint64_t child_fid = a_cfid->u_64_value();
        uint8_t child_type = (uint8_t)a_ctype->u_8_value();
        const char *name_ptr = a_name->aRef();
        uint32_t name_len;
        rondb_readdir_row row;

        if (name_ptr == nullptr) { continue; }

        name_len = (uint32_t)(uint8_t)name_ptr[0];
        name_ptr += 1;
        row.child_fid = child_fid;
        row.child_type = child_type;
        row.name.assign(name_ptr, name_len);
        rows_out->push_back(row);
    }
    if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "readdir nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

static int rondb_create_table_if_not_exists(
    NdbDictionary::Dictionary *dict,
    NdbDictionary::Table &table)
{
    if (dict->getTable(table.getName()) != nullptr) {
        return 0; /* Already exists */
    }
    if (dict->createTable(table) != 0) {
        NdbError err = dict->getNdbError();
        if (err.classification == NdbError::SchemaObjectExists) {
            return 0;
        }
        return rondb_report_error(err, table.getName());
    }
    return 0;
}



/*
 * RonDB can retain negative dictionary-cache entries after a prior
 * getIndex() miss.  For ordered-index callers, retry once after
 * invalidating both the index and parent table caches so live schema
 * changes become visible to this API client.
 */
static const NdbDictionary::Index *
rondb_resolve_index(NdbDictionary::Dictionary *dict,
                    const char *ix_name,
                    const char *table_name)
{
    if (dict == nullptr || ix_name == nullptr || table_name == nullptr) {
        return nullptr;
    }
    const NdbDictionary::Index *ix = dict->getIndex(ix_name, table_name);
    if (ix != nullptr) {
        return ix;
    }
    dict->invalidateIndex(ix_name, table_name);
    dict->invalidateTable(table_name);
    return dict->getIndex(ix_name, table_name);
}

static int rondb_verify_index_visible(NdbDictionary::Dictionary *dict,
                                      const char *ix_name,
                                      const char *table_name)
{
    /* After a clean createIndex() the index may need a short propagation
     * delay before it is visible to NdbDictionary::getIndex(). Callers
     * that received code 4714 (ndb_index_stat absent) should skip this
     * check and rely on the runtime table-scan fallback instead. */
    for (int attempt = 0; attempt < 60; attempt++) {
        if (rondb_resolve_index(dict, ix_name, table_name) != nullptr) {
            return 0;
        }
        if (attempt > 0) {
            usleep(500000);
        }
        dict->invalidateIndex(ix_name, table_name);
        dict->invalidateTable(table_name);
    }
    std::fprintf(stderr,
        "ERROR: ordered index %s on table %s is not visible to the NDB "
        "API client after createIndex(); refusing to continue with a "
        "missing layout index.\n",
        ix_name, table_name);
    return -1;
}

/* Helper: add a BIGUNSIGNED column. */
static void rondb_add_bigunsigned(NdbDictionary::Table &tbl,
                                   const char *name, bool pk, bool part)
{
    NdbDictionary::Column col;
    col.setName(name);
    col.setType(NdbDictionary::Column::Bigunsigned);
    col.setPrimaryKey(pk);
    col.setPartitionKey(part);
    col.setNullable(false);
    tbl.addColumn(col);
}

static void rondb_add_unsigned(NdbDictionary::Table &tbl, const char *name)
{
    NdbDictionary::Column col;
    col.setName(name);
    col.setType(NdbDictionary::Column::Unsigned);
    col.setNullable(false);
    tbl.addColumn(col);
}

/* Nullable + DYNAMIC Unsigned column.  NDB only permits an ONLINE ADD
 * COLUMN when the new column is nullable (or has a default) AND dynamically
 * formatted, so the same definition is used both in a fresh table and in the
 * v8 online ALTER that adds synth_suid/synth_sgid to existing tables. */
static void rondb_add_unsigned_dyn(NdbDictionary::Table &tbl, const char *name)
{
    NdbDictionary::Column col;
    col.setName(name);
    col.setType(NdbDictionary::Column::Unsigned);
    col.setNullable(true);
    col.setDynamic(true);
    tbl.addColumn(col);
}

static void rondb_add_tinyunsigned(NdbDictionary::Table &tbl, const char *name)
{
    NdbDictionary::Column col;
    col.setName(name);
    col.setType(NdbDictionary::Column::Tinyunsigned);
    col.setNullable(false);
    tbl.addColumn(col);
}

static void rondb_add_char(NdbDictionary::Table &tbl, const char *name,
                            int length, bool pk)
{
    NdbDictionary::Column col;
    col.setName(name);
    col.setType(NdbDictionary::Column::Char);
    col.setLength(length);
    col.setPrimaryKey(pk);
    col.setPartitionKey(pk);
    col.setNullable(false);
    tbl.addColumn(col);
}

static void rondb_add_varbinary(NdbDictionary::Table &tbl, const char *name,
                                 int length, bool pk, bool part)
{
    NdbDictionary::Column col;
    col.setName(name);
    if (length > 255) {
        col.setType(NdbDictionary::Column::Longvarbinary);
    } else {
        col.setType(NdbDictionary::Column::Varbinary);
    }
    col.setLength(length);
    col.setPrimaryKey(pk);
    col.setPartitionKey(part);
    col.setNullable(false);
    tbl.addColumn(col);
}

/* Nullable + dynamic Varbinary -- the varbinary analogue of
 * rondb_add_unsigned_dyn.  Used for v9 inline single-stripe nfs_fh so the
 * column can also be added to a pre-v9 table via online ALTER, and reads
 * back NULL (-> empty FH) on rows written before it existed. */
static void rondb_add_varbinary_dyn(NdbDictionary::Table &tbl,
                                    const char *name, int length)
{
    NdbDictionary::Column col;
    col.setName(name);
    if (length > 255) {
        col.setType(NdbDictionary::Column::Longvarbinary);
    } else {
        col.setType(NdbDictionary::Column::Varbinary);
    }
    col.setLength(length);
    col.setNullable(true);
    col.setDynamic(true);
    tbl.addColumn(col);
}

static int rondb_create_seq_index(NdbDictionary::Dictionary *dict,
                                  const char *ix_name,
                                  const char *table_name,
                                  const char *col_name)
{
    dict->invalidateIndex(ix_name, table_name);
    NdbDictionary::Index ix(ix_name);
    ix.setTable(table_name);
    ix.setType(NdbDictionary::Index::OrderedIndex);
    ix.setLogging(false);
    ix.addColumnName(col_name);
    if (dict->createIndex(ix) != 0) {
        NdbError err = dict->getNdbError();
        if (err.classification != NdbError::SchemaObjectExists &&
            err.code != 4714) {
            return rondb_report_error(err, ix_name);
        }
        if (err.code == 4714) {
            std::fprintf(stderr,
                "WARN: index %s createIndex reported 4714 "
                "(ndb_index_stat tables absent); verifying "
                "the index is actually visible to this API "
                "client before continuing\n",
                ix_name);
        }
    }
    return rondb_verify_index_visible(dict, ix_name, table_name);
}

static int rondb_define_remove_pending_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_REMOVE_PENDING);
    rondb_add_bigunsigned(tbl, RONDB_RP_COL_SEQ, true, true);
    rondb_add_bigunsigned(tbl, RONDB_RP_COL_DIR_FILEID, false, false);
    rondb_add_varbinary(tbl, RONDB_RP_COL_NAME, 255, false, false);
    rondb_add_bigunsigned(tbl, RONDB_RP_COL_CHILD_FILEID, false, false);
    rondb_add_bigunsigned(tbl, RONDB_RP_COL_CHILD_GEN, false, false);
    rondb_add_bigunsigned(tbl, RONDB_RP_COL_ENQUEUED_NS, false, false);
    rondb_add_unsigned(tbl, RONDB_RP_COL_CLAIM_MDS);
    rondb_add_bigunsigned(tbl, RONDB_RP_COL_CLAIM_BOOT, false, false);
    rondb_add_bigunsigned(tbl, RONDB_RP_COL_CLAIM_EXPIRES, false, false);
    rondb_add_unsigned(tbl, RONDB_RP_COL_RETRIES);
    {
        int rc = rondb_create_table_if_not_exists(dict, tbl);
        if (rc != 0) { return rc; }
    }
    {
        int rc = rondb_create_seq_index(dict, RONDB_IX_RP_SEQ,
                                        RONDB_TBL_REMOVE_PENDING,
                                        RONDB_RP_COL_SEQ);
        if (rc != 0) { return rc; }
    }
    return rondb_create_seq_index(dict, RONDB_IX_RP_DIR,
                                  RONDB_TBL_REMOVE_PENDING,
                                  RONDB_RP_COL_DIR_FILEID);
}


static int rondb_define_meta_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_META);
    rondb_add_char(tbl, RONDB_META_COL_KEY, 64, true);
    rondb_add_bigunsigned(tbl, RONDB_META_COL_VAL, false, false);
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_inodes_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_INODES);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_FILEID, true, true);
    rondb_add_tinyunsigned(tbl, RONDB_INO_COL_TYPE);
    rondb_add_unsigned(tbl, RONDB_INO_COL_MODE);
    rondb_add_unsigned(tbl, RONDB_INO_COL_NLINK);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_UID, false, false);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_GID, false, false);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_FILE_SIZE, false, false);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_SPACE_USED, false, false);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_ATIME_SEC, false, false);
    rondb_add_unsigned(tbl, RONDB_INO_COL_ATIME_NSEC);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_MTIME_SEC, false, false);
    rondb_add_unsigned(tbl, RONDB_INO_COL_MTIME_NSEC);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_CTIME_SEC, false, false);
    rondb_add_unsigned(tbl, RONDB_INO_COL_CTIME_NSEC);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_CHANGE, false, false);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_GENERATION, false, false);
    rondb_add_unsigned(tbl, RONDB_INO_COL_FLAGS);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_CREATE_VERF, false, false);
    rondb_add_bigunsigned(tbl, RONDB_INO_COL_PARENT, false, false);
    rondb_add_unsigned(tbl, RONDB_INO_COL_HOME_SHARD);
    /* v8: stored synthetic DS owner (RFC 8435 S2.2).  Nullable/dynamic so
     * the same columns can be added to pre-v8 tables via online ALTER. */
    rondb_add_unsigned_dyn(tbl, RONDB_INO_COL_SYNTH_SUID);
    rondb_add_unsigned_dyn(tbl, RONDB_INO_COL_SYNTH_SGID);
    /* v9: inline single-stripe DS map (MDS_IFLAG_INLINE_STRIPE).  Nullable/
     * dynamic so they can also land on a pre-v9 table via online ALTER; a
     * file with stripe_count==1 && mirror_count==1 stores its one DS entry
     * here instead of the mds_stripe_maps/entries side tables. */
    rondb_add_unsigned_dyn(tbl, RONDB_INO_COL_DS_ID);
    rondb_add_unsigned_dyn(tbl, RONDB_INO_COL_STRIPE_UNIT);
    rondb_add_unsigned_dyn(tbl, RONDB_INO_COL_NFS_FH_LEN);
    rondb_add_varbinary_dyn(tbl, RONDB_INO_COL_NFS_FH, MDS_NFS_FH_MAX);
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_dirents_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_DIRENTS);
    rondb_add_bigunsigned(tbl, RONDB_DIR_COL_PARENT, true, true);
    rondb_add_varbinary(tbl, RONDB_DIR_COL_NAME, 255, true, false);
    rondb_add_bigunsigned(tbl, RONDB_DIR_COL_CHILD_FID, false, false);
    rondb_add_tinyunsigned(tbl, RONDB_DIR_COL_CHILD_TYPE);

    int rc = rondb_create_table_if_not_exists(dict, tbl);
    if (rc != 0) { return rc; }

    /* Ordered index on (parent_fileid, child_fileid) for O(log N +
     * page) READDIR cookie resume.  Idempotent: tolerate
     * SchemaObjectExists (rerun) and code 4714 (ndb_index_stat tables
     * absent -- the index is functional, only statistics collection is
     * disabled).  Always attempt creation and treat SchemaObjectExists
     * as success to avoid the API-side dictionary-cache hazard
     * documented for the layout_state indices. */
    dict->invalidateIndex(RONDB_IX_DIRENTS_PARENT_CHILD,
                          RONDB_TBL_DIRENTS);
    NdbDictionary::Index ix(RONDB_IX_DIRENTS_PARENT_CHILD);
    ix.setTable(RONDB_TBL_DIRENTS);
    ix.setType(NdbDictionary::Index::OrderedIndex);
    ix.setLogging(false);
    ix.addColumnName(RONDB_DIR_COL_PARENT);
    ix.addColumnName(RONDB_DIR_COL_CHILD_FID);
    if (dict->createIndex(ix) != 0) {
        NdbError ierr = dict->getNdbError();
        if (ierr.classification != NdbError::SchemaObjectExists &&
            ierr.code != 4714) {
            return rondb_report_error(ierr,
                RONDB_IX_DIRENTS_PARENT_CHILD);
        }
    }
    return 0;
}

static int rondb_define_stripe_maps_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_STRIPE_MAPS);
    rondb_add_bigunsigned(tbl, RONDB_SM_COL_FILEID, true, true);
    rondb_add_unsigned(tbl, RONDB_SM_COL_STRIPE_CNT);
    rondb_add_unsigned(tbl, RONDB_SM_COL_STRIPE_UNIT);
    rondb_add_unsigned(tbl, RONDB_SM_COL_MIRROR_CNT);
    /* High word of the 64-bit stripe unit; nullable/dynamic so the
     * same definition lands on an existing table via online ALTER
     * (rondb_shim_bootstrap_metadata). */
    rondb_add_unsigned_dyn(tbl, RONDB_SM_COL_STRIPE_UNIT_HI);
    return rondb_create_table_if_not_exists(dict, tbl);
}

/* -----------------------------------------------------------------------
 * The 64-bit stripe unit of a stripe-map header: low word in
 * stripe_unit (Unsigned, not null), high word in stripe_unit_hi
 * (nullable, dynamic; absent on a table bootstrapped before the column
 * existed).  Readers ask for the high word only when the column exists
 * and treat NULL as 0; writers set it on every header write (0
 * included -- writeTuple leaves a column it does not set unchanged) and
 * refuse a unit of 4 GiB or more when the column is missing.
 * ----------------------------------------------------------------------- */

/* getValue of the high word, or nullptr when the column does not exist. */
static NdbRecAttr *rondb_sm_get_unit_hi(NdbOperation *op,
                                        const NdbDictionary::Table *tbl)
{
    if (tbl->getColumn(RONDB_SM_COL_STRIPE_UNIT_HI) == nullptr) {
        return nullptr;
    }
    return op->getValue(RONDB_SM_COL_STRIPE_UNIT_HI, nullptr);
}

/* The unit from the two words read back.  -1 when both are 0: a
 * header that never carried a unit is corrupt, not a default. */
static int rondb_sm_read_unit(const NdbRecAttr *a_lo, const NdbRecAttr *a_hi,
                              uint64_t *unit_out)
{
    uint64_t unit = (uint64_t)a_lo->u_32_value();

    if (a_hi != nullptr && !a_hi->isNULL()) {
        unit |= (uint64_t)a_hi->u_32_value() << 32;
    }
    if (unit == 0U) {
        return -1;
    }
    *unit_out = unit;
    return 0;
}

/* Set both words on a header write.  -1 when the high word is needed
 * and the table has no column for it (a pre-column cluster must not
 * store a truncated unit). */
static int rondb_sm_set_unit(NdbOperation *op, const NdbDictionary::Table *tbl,
                             uint64_t unit)
{
    const Uint32 lo = (Uint32)(unit & 0xFFFFFFFFULL);
    const Uint32 hi = (Uint32)(unit >> 32);

    if (tbl->getColumn(RONDB_SM_COL_STRIPE_UNIT_HI) == nullptr) {
        if (hi != 0U) {
            std::fprintf(stderr,
                "ERROR: stripe unit %llu needs the %s column of %s, which "
                "this cluster does not have yet\n",
                (unsigned long long)unit, RONDB_SM_COL_STRIPE_UNIT_HI,
                RONDB_TBL_STRIPE_MAPS);
            return -1;
        }
        op->setValue(RONDB_SM_COL_STRIPE_UNIT, lo);
        return 0;
    }
    op->setValue(RONDB_SM_COL_STRIPE_UNIT, lo);
    op->setValue(RONDB_SM_COL_STRIPE_UNIT_HI, hi);
    return 0;
}

static int rondb_define_stripe_entries_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_STRIPE_ENTRIES);
    rondb_add_bigunsigned(tbl, RONDB_SE_COL_FILEID, true, true);
    rondb_add_unsigned(tbl, RONDB_SE_COL_ORDINAL);
    {
        NdbDictionary::Column ord_pk;
        /* ordinal is part of composite PK but NOT partition key. */
        /* Already added as UNSIGNED above; mark PK on the column
         * object before addColumn.  Re-add with PK flag. */
    }
    /* Re-do ordinal as PK member: remove the non-PK one and add PK. */
    /* NDB DDL API requires PK columns added in order.  Since we
     * added fileid(PK) then ordinal(non-PK), we need to rebuild.
     * Simpler: build the table from scratch with correct PK flags. */
    {
        NdbDictionary::Table tbl2;
        tbl2.setName(RONDB_TBL_STRIPE_ENTRIES);

        NdbDictionary::Column c_fid;
        c_fid.setName(RONDB_SE_COL_FILEID);
        c_fid.setType(NdbDictionary::Column::Bigunsigned);
        c_fid.setPrimaryKey(true);
        c_fid.setPartitionKey(true);
        c_fid.setNullable(false);
        tbl2.addColumn(c_fid);

        NdbDictionary::Column c_ord;
        c_ord.setName(RONDB_SE_COL_ORDINAL);
        c_ord.setType(NdbDictionary::Column::Unsigned);
        c_ord.setPrimaryKey(true);
        c_ord.setPartitionKey(false);
        c_ord.setNullable(false);
        tbl2.addColumn(c_ord);

        rondb_add_unsigned(tbl2, RONDB_SE_COL_DS_ID);
        rondb_add_unsigned(tbl2, RONDB_SE_COL_NFS_FH_LEN);
        rondb_add_varbinary(tbl2, RONDB_SE_COL_NFS_FH, 128, false, false);

        return rondb_create_table_if_not_exists(dict, tbl2);
    }
}

static int rondb_define_ns_lock_holders_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_NS_LOCK_HOLDERS);
    rondb_add_bigunsigned(tbl, RONDB_LK_COL_PART_HINT, false, true);
    rondb_add_tinyunsigned(tbl, RONDB_LK_COL_RES_CLASS);
    {
        NdbDictionary::Table tbl2;
        tbl2.setName(RONDB_TBL_NS_LOCK_HOLDERS);

        NdbDictionary::Column c_hint;
        c_hint.setName(RONDB_LK_COL_PART_HINT);
        c_hint.setType(NdbDictionary::Column::Bigunsigned);
        c_hint.setPrimaryKey(true);
        c_hint.setPartitionKey(true);
        c_hint.setNullable(false);
        tbl2.addColumn(c_hint);

        NdbDictionary::Column c_class;
        c_class.setName(RONDB_LK_COL_RES_CLASS);
        c_class.setType(NdbDictionary::Column::Tinyunsigned);
        c_class.setPrimaryKey(true);
        c_class.setNullable(false);
        tbl2.addColumn(c_class);
        rondb_add_varbinary(tbl2, RONDB_LK_COL_RES_KEY,
                            RONDB_LOCK_KEY_MAX, true, false);

        NdbDictionary::Column c_owner_mds;
        c_owner_mds.setName(RONDB_LK_COL_OWNER_MDS);
        c_owner_mds.setType(NdbDictionary::Column::Unsigned);
        c_owner_mds.setPrimaryKey(true);
        c_owner_mds.setNullable(false);
        tbl2.addColumn(c_owner_mds);

        NdbDictionary::Column c_owner_epoch;
        c_owner_epoch.setName(RONDB_LK_COL_OWNER_EPOCH);
        c_owner_epoch.setType(NdbDictionary::Column::Bigunsigned);
        c_owner_epoch.setPrimaryKey(true);
        c_owner_epoch.setNullable(false);
        tbl2.addColumn(c_owner_epoch);

        rondb_add_tinyunsigned(tbl2, RONDB_LK_COL_LOCK_MODE);
        rondb_add_bigunsigned(tbl2, RONDB_LK_COL_FENCE_EPOCH, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_LK_COL_GRANTED_AT, false, false);
        rondb_add_unsigned(tbl2, RONDB_LK_COL_TTL_MS);

        return rondb_create_table_if_not_exists(dict, tbl2);
    }
}

static int rondb_define_rename_journal_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_RENAME_JOURNAL);

    {
        NdbDictionary::Column c_txn;
        c_txn.setName(RONDB_RJ_COL_TXN_ID);
        c_txn.setType(NdbDictionary::Column::Bigunsigned);
        c_txn.setPrimaryKey(true);
        c_txn.setPartitionKey(true);
        c_txn.setNullable(false);
        tbl.addColumn(c_txn);
    }
    {
        NdbDictionary::Column c_role;
        c_role.setName(RONDB_RJ_COL_ROLE);
        c_role.setType(NdbDictionary::Column::Tinyunsigned);
        c_role.setPrimaryKey(true);
        c_role.setPartitionKey(false);
        c_role.setNullable(false);
        tbl.addColumn(c_role);
    }

    rondb_add_tinyunsigned(tbl, RONDB_RJ_COL_STATE);
    rondb_add_unsigned(tbl, RONDB_RJ_COL_COORD_MDS);
    rondb_add_bigunsigned(tbl, RONDB_RJ_COL_SRC_PARENT, false, false);
    rondb_add_bigunsigned(tbl, RONDB_RJ_COL_DST_PARENT, false, false);
    rondb_add_bigunsigned(tbl, RONDB_RJ_COL_SRC_CHILD, false, false);
    rondb_add_varbinary(tbl, RONDB_RJ_COL_SRC_NAME, 255, false, false);
    rondb_add_varbinary(tbl, RONDB_RJ_COL_DST_NAME, 255, false, false);
    rondb_add_varbinary(tbl, RONDB_RJ_COL_INODE_SNAP,
                        RONDB_RJ_PAYLOAD_MAX, false, false);
    rondb_add_bigunsigned(tbl, RONDB_RJ_COL_CREATED_AT, false, false);
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_ns_locks_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_NS_LOCKS);
    rondb_add_bigunsigned(tbl, RONDB_LK_COL_PART_HINT, false, true);
    rondb_add_tinyunsigned(tbl, RONDB_LK_COL_RES_CLASS);
    /* resource_class is part of composite PK. */
    {
        NdbDictionary::Table tbl2;
        tbl2.setName(RONDB_TBL_NS_LOCKS);

        NdbDictionary::Column c_hint;
        c_hint.setName(RONDB_LK_COL_PART_HINT);
        c_hint.setType(NdbDictionary::Column::Bigunsigned);
        c_hint.setPrimaryKey(true);
        c_hint.setPartitionKey(true);
        c_hint.setNullable(false);
        tbl2.addColumn(c_hint);

        NdbDictionary::Column c_class;
        c_class.setName(RONDB_LK_COL_RES_CLASS);
        c_class.setType(NdbDictionary::Column::Tinyunsigned);
        c_class.setPrimaryKey(true);
        c_class.setNullable(false);
        tbl2.addColumn(c_class);
        rondb_add_varbinary(tbl2, RONDB_LK_COL_RES_KEY,
                            RONDB_LOCK_KEY_MAX, true, false);

        rondb_add_tinyunsigned(tbl2, RONDB_LK_COL_LOCK_MODE);
        rondb_add_unsigned(tbl2, RONDB_LK_COL_HOLDER_COUNT);
        rondb_add_unsigned(tbl2, RONDB_LK_COL_OWNER_MDS);
        rondb_add_bigunsigned(tbl2, RONDB_LK_COL_OWNER_EPOCH, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_LK_COL_FENCE_EPOCH, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_LK_COL_GRANTED_AT, false, false);
        rondb_add_unsigned(tbl2, RONDB_LK_COL_TTL_MS);

        return rondb_create_table_if_not_exists(dict, tbl2);
    }
}

static int rondb_define_partition_map_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_PARTITION_MAP);
    {
        NdbDictionary::Column c_pid;
        c_pid.setName(RONDB_PM_COL_PART_ID);
        c_pid.setType(NdbDictionary::Column::Unsigned);
        c_pid.setPrimaryKey(true);
        c_pid.setPartitionKey(true);
        c_pid.setNullable(false);
        tbl.addColumn(c_pid);
    }
    rondb_add_unsigned(tbl, RONDB_PM_COL_OWNER_MDS);
    rondb_add_tinyunsigned(tbl, RONDB_PM_COL_STATE);
    rondb_add_varbinary(tbl, RONDB_PM_COL_SUBTREE, 4096, false, false);
    return rondb_create_table_if_not_exists(dict, tbl);
}

/* Seed a mds_meta row. */
static int rondb_seed_meta_row(rondb_shim_handle *state,
                               const char *key_name, uint64_t value)
{
    const NdbDictionary::Table *tbl;
    NdbDictionary::Dictionary *dict = rondb_get_dictionary(state);
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    char key_buf[64];

    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_META);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "seed_meta startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "seed_meta getOp");
    }
    op->insertTuple();
    std::memset(key_buf, ' ', sizeof(key_buf)); /* CHAR(64) is space-padded */
    std::strncpy(key_buf, key_name, sizeof(key_buf) - 1);
    op->equal(RONDB_META_COL_KEY, key_buf);
    (void)rondb_set_value_u64(op, RONDB_META_COL_VAL, value);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::ConstraintViolation) {
            return 0;
        }
        return rondb_report_error(err, "seed_meta commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

static int rondb_seed_root_inode(rondb_shim_handle *state)
{
    NdbDictionary::Dictionary *dict = rondb_get_dictionary(state);
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    struct mds_inode root;
    struct timespec now;
    uint8_t pk_buf[8];

    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_INODES);
    if (tbl == nullptr) { return -1; }

    if (clock_gettime(CLOCK_REALTIME, &now) != 0) {
        std::perror("clock_gettime");
        return -1;
    }

    std::memset(&root, 0, sizeof(root));
    root.fileid = MDS_FILEID_ROOT;
    root.type = MDS_FTYPE_DIR;
    root.mode = 0755;
    root.nlink = 2;
    root.atime = now;
    root.mtime = now;
    root.ctime = now;
    root.change = 1;
    root.generation = 1;

    rondb_put_hint_u64(pk_buf, MDS_FILEID_ROOT);
    tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "seed_root startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "seed_root getOp");
    }

    op->insertTuple();
    (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, MDS_FILEID_ROOT);
    rondb_set_inode_values(op, &root, 0);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::ConstraintViolation) {
            return 0;
        }
        return rondb_report_error(err, "seed_root commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 1 DDL: catalogue + coordination parity tables
 * ----------------------------------------------------------------------- */

/* mds_inline_data table intentionally omitted -- inline data bypasses
 * the pNFS DS layout path.  RonDB mode forces inline_enabled=false. */

static int rondb_define_xattrs_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_XATTRS);
    /* Composite PK: (fileid, attr_name). Partition by fileid. */
    {
        NdbDictionary::Table tbl2;
        tbl2.setName(RONDB_TBL_XATTRS);

        NdbDictionary::Column c_fid;
        c_fid.setName(RONDB_XA_COL_FILEID);
        c_fid.setType(NdbDictionary::Column::Bigunsigned);
        c_fid.setPrimaryKey(true);
        c_fid.setPartitionKey(true);
        c_fid.setNullable(false);
        tbl2.addColumn(c_fid);

        NdbDictionary::Column c_name;
        c_name.setName(RONDB_XA_COL_ATTR_NAME);
        c_name.setType(NdbDictionary::Column::Varbinary);
        c_name.setLength(MDS_XATTR_NAME_MAX);
        c_name.setPrimaryKey(true);
        c_name.setPartitionKey(false);
        c_name.setNullable(false);
        tbl2.addColumn(c_name);

        NdbDictionary::Column c_val;
        c_val.setName(RONDB_XA_COL_VALUE);
        c_val.setType(NdbDictionary::Column::Blob);
        c_val.setInlineSize(256);  /* bytes stored in main row */
        c_val.setPartSize(2000);   /* blob parts table segment */
        c_val.setStripeSize(0);
        c_val.setNullable(true);
        tbl2.addColumn(c_val);

        return rondb_create_table_if_not_exists(dict, tbl2);
    }
}

static int rondb_define_ds_registry_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_DS_REGISTRY);
    rondb_add_unsigned(tbl, RONDB_DSR_COL_DS_ID);
    /* Mark ds_id as PK + partition key via rebuild. */
    {
        NdbDictionary::Table tbl2;
        tbl2.setName(RONDB_TBL_DS_REGISTRY);

        NdbDictionary::Column c_id;
        c_id.setName(RONDB_DSR_COL_DS_ID);
        c_id.setType(NdbDictionary::Column::Unsigned);
        c_id.setPrimaryKey(true);
        c_id.setPartitionKey(true);
        c_id.setNullable(false);
        tbl2.addColumn(c_id);

        rondb_add_unsigned(tbl2, RONDB_DSR_COL_STATE);
        rondb_add_unsigned(tbl2, RONDB_DSR_COL_TIER);
        rondb_add_bigunsigned(tbl2, RONDB_DSR_COL_TOTAL_BYTES, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_DSR_COL_USED_BYTES, false, false);
        rondb_add_unsigned(tbl2, RONDB_DSR_COL_PORT);
        rondb_add_varbinary(tbl2, RONDB_DSR_COL_ADDR, MDS_DS_ADDR_MAX,
                            false, false);
        rondb_add_tinyunsigned(tbl2, RONDB_DSR_COL_MODE);
        rondb_add_tinyunsigned(tbl2, RONDB_DSR_COL_TRANSPORT);
        rondb_add_varbinary(tbl2, RONDB_DSR_COL_HOST, MDS_DS_HOST_MAX,
                            false, false);
        rondb_add_varbinary(tbl2, RONDB_DSR_COL_EXPORT_PATH,
                            MDS_DS_EXPORT_MAX, false, false);
        rondb_add_unsigned(tbl2, RONDB_DSR_COL_TCP_PORT);
        rondb_add_unsigned(tbl2, RONDB_DSR_COL_RDMA_PORT);
        rondb_add_unsigned(tbl2, RONDB_DSR_COL_CAPS);

        return rondb_create_table_if_not_exists(dict, tbl2);
    }
}

static int rondb_define_ds_provision_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_DS_PROVISION);
    {
        NdbDictionary::Table tbl2;
        tbl2.setName(RONDB_TBL_DS_PROVISION);

        NdbDictionary::Column c_id;
        c_id.setName(RONDB_DSP_COL_DS_ID);
        c_id.setType(NdbDictionary::Column::Unsigned);
        c_id.setPrimaryKey(true);
        c_id.setPartitionKey(true);
        c_id.setNullable(false);
        tbl2.addColumn(c_id);

        rondb_add_varbinary(tbl2, RONDB_DSP_COL_SECRET, 256, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_DSP_COL_EPOCH, false, false);

        return rondb_create_table_if_not_exists(dict, tbl2);
    }
}

static int rondb_define_quota_rules_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_QUOTA_RULES);
    {
        NdbDictionary::Table tbl2;
        tbl2.setName(RONDB_TBL_QUOTA_RULES);

        NdbDictionary::Column c_type;
        c_type.setName(RONDB_QR_COL_SCOPE_TYPE);
        c_type.setType(NdbDictionary::Column::Tinyunsigned);
        c_type.setPrimaryKey(true);
        c_type.setPartitionKey(false);
        c_type.setNullable(false);
        tbl2.addColumn(c_type);

        NdbDictionary::Column c_id;
        c_id.setName(RONDB_QR_COL_SCOPE_ID);
        c_id.setType(NdbDictionary::Column::Bigunsigned);
        c_id.setPrimaryKey(true);
        c_id.setPartitionKey(true);
        c_id.setNullable(false);
        tbl2.addColumn(c_id);

        rondb_add_bigunsigned(tbl2, RONDB_QR_COL_HARD_BYTES, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_QR_COL_SOFT_BYTES, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_QR_COL_HARD_INODES, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_QR_COL_SOFT_INODES, false, false);
        rondb_add_unsigned(tbl2, RONDB_QR_COL_GRACE_SEC);

        return rondb_create_table_if_not_exists(dict, tbl2);
    }
}

static int rondb_define_quota_usage_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_QUOTA_USAGE);
    {
        NdbDictionary::Table tbl2;
        tbl2.setName(RONDB_TBL_QUOTA_USAGE);

        NdbDictionary::Column c_type;
        c_type.setName(RONDB_QU_COL_USAGE_TYPE);
        c_type.setType(NdbDictionary::Column::Tinyunsigned);
        c_type.setPrimaryKey(true);
        c_type.setPartitionKey(false);
        c_type.setNullable(false);
        tbl2.addColumn(c_type);

        NdbDictionary::Column c_id;
        c_id.setName(RONDB_QU_COL_SCOPE_ID);
        c_id.setType(NdbDictionary::Column::Bigunsigned);
        c_id.setPrimaryKey(true);
        c_id.setPartitionKey(true);
        c_id.setNullable(false);
        tbl2.addColumn(c_id);

        rondb_add_bigunsigned(tbl2, RONDB_QU_COL_USED_BYTES, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_QU_COL_USED_INODES, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_QU_COL_GRACE_BYTES, false, false);
        rondb_add_bigunsigned(tbl2, RONDB_QU_COL_GRACE_INODES, false, false);

        return rondb_create_table_if_not_exists(dict, tbl2);
    }
}

static int rondb_define_gc_queue_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_GC_QUEUE);
    rondb_add_bigunsigned(tbl, RONDB_GC_COL_SEQ, true, true);
    rondb_add_bigunsigned(tbl, RONDB_GC_COL_FILEID, false, false);
    rondb_add_unsigned(tbl, RONDB_GC_COL_DS_ID);
    rondb_add_unsigned(tbl, RONDB_GC_COL_NFS_FH_LEN);
    rondb_add_varbinary(tbl, RONDB_GC_COL_NFS_FH, MDS_NFS_FH_MAX,
                        false, false);
    /* owner_mds_id: which MDS drains this row (0 = legacy/unassigned). */
    rondb_add_unsigned(tbl, RONDB_GC_COL_OWNER_MDS);
    /* sweep_hint: MDS_GC_SWEEP_* stripe/mirror coverage (NULL/0 = legacy
     * dense sweep).  Nullable + dynamic so the same definition also
     * works as an online ALTER on pre-hint tables. */
    rondb_add_unsigned_dyn(tbl, RONDB_GC_COL_SWEEP_HINT);
    int rc = rondb_create_table_if_not_exists(dict, tbl);
    if (rc != 0) {
        return rc;
    }
    /*
     * Ordered index on gc_seq so the drainer reads the oldest entries
     * in order (SF_OrderBy) and stops after a batch, instead of scanning
     * the whole queue every tick.  Idempotent: SchemaObjectExists / 4714
     * (index_stat tables absent) are both treated as success, and the
     * peek/count paths fall back to a full scan if the index is missing.
     */
    dict->invalidateIndex(RONDB_IX_GC_SEQ, RONDB_TBL_GC_QUEUE);
    {
        NdbDictionary::Index ix(RONDB_IX_GC_SEQ);
        ix.setTable(RONDB_TBL_GC_QUEUE);
        ix.setType(NdbDictionary::Index::OrderedIndex);
        ix.setLogging(false);
        ix.addColumnName(RONDB_GC_COL_SEQ);
        if (dict->createIndex(ix) != 0) {
            NdbError err = dict->getNdbError();
            if (err.classification != NdbError::SchemaObjectExists &&
                err.code != 4714) {
                return rondb_report_error(err, RONDB_IX_GC_SEQ);
            }
        }
    }
    return 0;
}

/*
 * mds_prealloc_pool: persisted ring of precreated DS stub files.
 *   PK = fileid.  ds_id/owner_mds_id/stripe_unit + captured NFS FH.
 */
static int rondb_define_prealloc_pool_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_PREALLOC_POOL);
    rondb_add_bigunsigned(tbl, RONDB_PP_COL_FILEID, true, true);
    rondb_add_unsigned(tbl, RONDB_PP_COL_DS_ID);
    rondb_add_unsigned(tbl, RONDB_PP_COL_OWNER_MDS);
    rondb_add_unsigned(tbl, RONDB_PP_COL_STRIPE_UNIT);
    rondb_add_unsigned(tbl, RONDB_PP_COL_NFS_FH_LEN);
    rondb_add_varbinary(tbl, RONDB_PP_COL_NFS_FH, MDS_NFS_FH_MAX,
                        false, false);
    /* v8: synth owner the prestaged DS file was chowned to (carried so a
     * recovered slot needs no re-chown).  Nullable/dynamic for online ALTER. */
    rondb_add_unsigned_dyn(tbl, RONDB_PP_COL_SYNTH_SUID);
    rondb_add_unsigned_dyn(tbl, RONDB_PP_COL_SYNTH_SGID);
    return rondb_create_table_if_not_exists(dict, tbl);
}

/* v8: online ADD COLUMN of two nullable + dynamic Unsigned columns to an
 * existing PERSISTENT table, preserving all rows.  Idempotent: returns 0
 * when col1 is already present, or when the table is absent (the DDL pass
 * then creates it fresh with the columns already in its definition). */
static int rondb_alter_add_synth_cols(NdbDictionary::Dictionary *dict,
                                      const char *tblname,
                                      const char *col1, const char *col2)
{
    const NdbDictionary::Table *old = dict->getTable(tblname);
    if (old == nullptr) { return 0; }
    if (old->getColumn(col1) != nullptr) { return 0; }

    NdbDictionary::Table altered = *old;
    rondb_add_unsigned_dyn(altered, col1);
    rondb_add_unsigned_dyn(altered, col2);

    /* Online schema changes in NDB must run inside a schema transaction. */
    if (dict->beginSchemaTrans() != 0) {
        return rondb_report_error(dict->getNdbError(),
                                  "alter_add_synth beginSchemaTrans");
    }
    if (dict->alterTable(*old, altered) != 0) {
        NdbError e = dict->getNdbError();
        (void)dict->endSchemaTrans(
            NdbDictionary::Dictionary::SchemaTransAbort);
        return rondb_report_error(e, "alter_add_synth alterTable");
    }
    if (dict->endSchemaTrans() != 0) {
        return rondb_report_error(dict->getNdbError(),
                                  "alter_add_synth endSchemaTrans");
    }
    dict->invalidateTable(tblname);
    return 0;
}

/* Online ADD COLUMN of ONE nullable + dynamic Unsigned column.  Same
 * contract and idempotency as rondb_alter_add_synth_cols above. */
static int rondb_alter_add_unsigned_col(NdbDictionary::Dictionary *dict,
                                        const char *tblname,
                                        const char *col)
{
    const NdbDictionary::Table *old = dict->getTable(tblname);
    if (old == nullptr) { return 0; }
    if (old->getColumn(col) != nullptr) { return 0; }

    NdbDictionary::Table altered = *old;
    rondb_add_unsigned_dyn(altered, col);

    if (dict->beginSchemaTrans() != 0) {
        return rondb_report_error(dict->getNdbError(),
                                  "alter_add_col beginSchemaTrans");
    }
    if (dict->alterTable(*old, altered) != 0) {
        NdbError e = dict->getNdbError();
        (void)dict->endSchemaTrans(
            NdbDictionary::Dictionary::SchemaTransAbort);
        return rondb_report_error(e, "alter_add_col alterTable");
    }
    if (dict->endSchemaTrans() != 0) {
        return rondb_report_error(dict->getNdbError(),
                                  "alter_add_col endSchemaTrans");
    }
    dict->invalidateTable(tblname);
    return 0;
}

/*
 * Schema v6 layout_state:
 *   PK            = (fileid BIGUNSIGNED, stateid_other VARBINARY(12))
 *   partition key = fileid
 *   ix_layout_state_stateid  (ordered, stateid_other)
 *   ix_layout_state_clientid (ordered, clientid)
 * Colocates layout_state rows on the child fileid partition so the
 * fused ns_create_with_layout shim writes everything (dirent on
 * parent partition + inode/stripe/layout rows on child partition)
 * in a single Commit without NoCommit flushing.
 */
static int rondb_define_layout_state_table(NdbDictionary::Dictionary *dict)
{
    /* Base table with composite PK (fileid, stateid_other). */
    {
        NdbDictionary::Table tbl;
        tbl.setName(RONDB_TBL_LAYOUT_STATE);

        NdbDictionary::Column c_fid;
        c_fid.setName(RONDB_LS_COL_FILEID);
        c_fid.setType(NdbDictionary::Column::Bigunsigned);
        c_fid.setPrimaryKey(true);
        c_fid.setPartitionKey(true);
        c_fid.setNullable(false);
        tbl.addColumn(c_fid);

        NdbDictionary::Column c_sid;
        c_sid.setName(RONDB_LS_COL_STATEID);
        c_sid.setType(NdbDictionary::Column::Varbinary);
        c_sid.setLength(12);
        c_sid.setPrimaryKey(true);
        c_sid.setPartitionKey(false);
        c_sid.setNullable(false);
        tbl.addColumn(c_sid);

        rondb_add_bigunsigned(tbl, RONDB_LS_COL_CLIENTID, false, false);
        rondb_add_unsigned(tbl, RONDB_LS_COL_IOMODE);
        rondb_add_bigunsigned(tbl, RONDB_LS_COL_OFFSET, false, false);
        rondb_add_bigunsigned(tbl, RONDB_LS_COL_LENGTH, false, false);
        rondb_add_unsigned(tbl, RONDB_LS_COL_SEQID);
        /* Phase 9D: grant-owner identity for cross-MDS recall. */
        rondb_add_unsigned(tbl, RONDB_LS_COL_GRANT_MDS);
        rondb_add_bigunsigned(tbl, RONDB_LS_COL_GRANT_EPOCH, false, false);

        int rc = rondb_create_table_if_not_exists(dict, tbl);
        if (rc != 0) { return rc; }
    }

    /*
     * Ordered-index creation helper.  Tolerates:
     *   - SchemaObjectExists (idempotent reruns),
     *   - error 4714 "Index stats system tables do not exist"
     *     (the cluster's index statistics scaffolding hasn't been
     *     initialised by ndb_index_stat -- the index itself is
     *     functional, only statistics collection is disabled).
     * Any other error is fatal.
     *
     * Lab experience (2026-04-19): do NOT pre-check with
     * dict->getIndex(...) and skip creation when non-null.  After
     * a drop+recreate of the base table (v5->v6 upgrade path), the
     * API-side dictionary cache may still return a pointer for
     * the old index even though the underlying index was destroyed
     * with the table.  Skipping creation on that stale pointer
     * yields a silently-missing ordered index, which later surfaces
     * as LAYOUTCOMMIT NFS4ERR_IO and 0-byte files.  Always attempt
     * the creation and treat SchemaObjectExists as success; this
     * is idempotent and avoids the cache hazard entirely.
     */
    auto create_ix = [&](const char *ix_name,
                          const char *col_name) -> int {
        dict->invalidateIndex(ix_name, RONDB_TBL_LAYOUT_STATE);
        NdbDictionary::Index ix(ix_name);
        ix.setTable(RONDB_TBL_LAYOUT_STATE);
        ix.setType(NdbDictionary::Index::OrderedIndex);
        ix.setLogging(false);
        ix.addColumnName(col_name);
        if (dict->createIndex(ix) == 0) {
            return 0;
        }
        NdbError err = dict->getNdbError();
        if (err.classification == NdbError::SchemaObjectExists) {
            return 0;
        }
        if (err.code == 4714) {
            std::fprintf(stderr,
                "WARN: index %s created without stats "
                "(ndb_index_stat tables absent, code=4714)\n",
                ix_name);
            return 0;
        }
        return rondb_report_error(err, ix_name);
    };

    if (create_ix(RONDB_IX_LS_STATEID,
                  RONDB_LS_COL_STATEID) != 0) {
        return -1;
    }
    if (create_ix(RONDB_IX_LS_CLIENTID,
                  RONDB_LS_COL_CLIENTID) != 0) {
        return -1;
    }

    return 0;
}

static int rondb_define_layout_by_file_table(NdbDictionary::Dictionary *dict)
{
    {
        NdbDictionary::Table tbl2;
        tbl2.setName(RONDB_TBL_LAYOUT_BY_FILE);

        NdbDictionary::Column c_fid;
        c_fid.setName(RONDB_LBF_COL_FILEID);
        c_fid.setType(NdbDictionary::Column::Bigunsigned);
        c_fid.setPrimaryKey(true);
        c_fid.setPartitionKey(true);
        c_fid.setNullable(false);
        tbl2.addColumn(c_fid);

        NdbDictionary::Column c_sid;
        c_sid.setName(RONDB_LBF_COL_STATEID);
        c_sid.setType(NdbDictionary::Column::Varbinary);
        c_sid.setLength(12);
        c_sid.setPrimaryKey(true);
        c_sid.setPartitionKey(false);
        c_sid.setNullable(false);
        tbl2.addColumn(c_sid);

        int rc = rondb_create_table_if_not_exists(dict, tbl2);
        if (rc != 0) {
            return rc;
        }
    }

    bool ix_no_stats = false;
    auto create_ix = [&](const char *ix_name,
                          const char *col_name) -> int {
        dict->invalidateIndex(ix_name, RONDB_TBL_LAYOUT_BY_FILE);
        NdbDictionary::Index ix(ix_name);
        ix.setTable(RONDB_TBL_LAYOUT_BY_FILE);
        ix.setType(NdbDictionary::Index::OrderedIndex);
        ix.setLogging(false);
        ix.addColumnName(col_name);
        if (dict->createIndex(ix) == 0) {
            return 0;
        }
        NdbError err = dict->getNdbError();
        if (err.classification == NdbError::SchemaObjectExists) {
            return 0;
        }
        if (err.code == 4714) {
            /* The index was created successfully; only the stats-tracking
             * scaffolding (ndb_index_stat system tables) is absent.  On a
             * fresh single-node cluster that was never touched by a MySQL
             * Server instance, getIndex() after a 4714 return can fail
             * because the NDB dictionary cache records the 4714 as a
             * creation failure.  Skip the verify step — the index IS
             * functional and will become visible on the next cache
             * invalidation (e.g. first scan that references it). */
            std::fprintf(stderr,
                "WARN: index %s created without stats "
                "(ndb_index_stat tables absent, code=4714)\n",
                ix_name);
            ix_no_stats = true;
            return 0;
        }
        return rondb_report_error(err, ix_name);
    };

    if (create_ix(RONDB_IX_LBF_FILEID, RONDB_LBF_COL_FILEID) != 0) {
        return -1;
    }

    /* Best-effort: verify the index is visible on the startup dictionary.
     * Skipped when createIndex returned 4714 (ndb_index_stat absent) because
     * the propagation window is unbounded on such clusters; the runtime
     * table-scan fallback in rondb_shim_layout_iter_file handles that case. */
    if (!ix_no_stats &&
        rondb_verify_index_visible(dict, RONDB_IX_LBF_FILEID,
                                   RONDB_TBL_LAYOUT_BY_FILE) != 0) {
        std::fprintf(stderr,
            "WARN: %s not yet visible to startup dict; "
            "runtime will use table-scan fallback\n",
            RONDB_IX_LBF_FILEID);
    }
    return 0;
}

static int rondb_define_ds_layout_idx_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_DS_LAYOUT_IDX);
    {
        NdbDictionary::Table tbl2;
        tbl2.setName(RONDB_TBL_DS_LAYOUT_IDX);

        NdbDictionary::Column c_ds;
        c_ds.setName(RONDB_DLI_COL_DS_ID);
        c_ds.setType(NdbDictionary::Column::Unsigned);
        c_ds.setPrimaryKey(true);
        c_ds.setPartitionKey(false);
        c_ds.setNullable(false);
        tbl2.addColumn(c_ds);

        NdbDictionary::Column c_cid;
        c_cid.setName(RONDB_DLI_COL_CLIENTID);
        c_cid.setType(NdbDictionary::Column::Bigunsigned);
        c_cid.setPrimaryKey(true);
        c_cid.setPartitionKey(false);
        c_cid.setNullable(false);
        tbl2.addColumn(c_cid);

        NdbDictionary::Column c_fid;
        c_fid.setName(RONDB_DLI_COL_FILEID);
        c_fid.setType(NdbDictionary::Column::Bigunsigned);
        c_fid.setPrimaryKey(true);
        c_fid.setPartitionKey(true);
        c_fid.setNullable(false);
        tbl2.addColumn(c_fid);

        return rondb_create_table_if_not_exists(dict, tbl2);
    }
}

static int rondb_define_client_recovery_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_CLIENT_RECOVERY);
    rondb_add_bigunsigned(tbl, RONDB_CR_COL_CLIENTID, true, true);
    rondb_add_varbinary(tbl, RONDB_CR_COL_CO_OWNERID, 1024, false, false);
    {
        NdbDictionary::Column col;
        col.setName(RONDB_CR_COL_VERIFIER);
        col.setType(NdbDictionary::Column::Binary);
        col.setLength(8);
        col.setNullable(false);
        tbl.addColumn(col);
    }
    /* Phase 9D: recovery-owner identity for multi-MDS failover. */
    rondb_add_unsigned(tbl, RONDB_CR_COL_OWNER_MDS);
    rondb_add_bigunsigned(tbl, RONDB_CR_COL_OWNER_EPOCH, false, false);
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_seed_partition_row(rondb_shim_handle *state)
{
    NdbDictionary::Dictionary *dict = rondb_get_dictionary(state);
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t subtree_value[4];
    uint32_t subtree_value_len = 0;
    char path_buf[2] = "/";

    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_PARTITION_MAP);
    if (tbl == nullptr) { return -1; }
    if (rondb_encode_varbinary_string(path_buf, 2U,
                                      subtree_value, sizeof(subtree_value),
                                      &subtree_value_len) != 0) {
        return -1;
    }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "seed_pm startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "seed_pm getOp");
    }

    op->insertTuple();
    op->equal(RONDB_PM_COL_PART_ID, (Uint32)0);
    op->setValue(RONDB_PM_COL_OWNER_MDS, (Uint32)0);
    op->setValue(RONDB_PM_COL_STATE, (Uint32)RONDB_PM_STATE_ACTIVE);
    op->setValue(RONDB_PM_COL_SUBTREE,
                 (const char *)subtree_value,
                 subtree_value_len);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::ConstraintViolation) {
            return 0;
        }
        return rondb_report_error(err, "seed_pm commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* Forward declarations for DDL functions defined later in this file. */
static int rondb_define_node_registry_table(NdbDictionary::Dictionary *dict);
static int rondb_define_delta_broadcast_table(NdbDictionary::Dictionary *dict);
/* Shared protocol state DDL (shared-attr) */
static int rondb_define_open_state_table(NdbDictionary::Dictionary *dict);
static int rondb_define_open_by_file_table(NdbDictionary::Dictionary *dict);
static int rondb_define_open_by_client_table(NdbDictionary::Dictionary *dict);
static int rondb_define_byte_locks_table(NdbDictionary::Dictionary *dict);
static int rondb_define_lock_by_owner_table(NdbDictionary::Dictionary *dict);
static int rondb_define_delegations_table(NdbDictionary::Dictionary *dict);
static int rondb_define_deleg_by_file_table(NdbDictionary::Dictionary *dict);
static int rondb_define_deleg_by_client_table(NdbDictionary::Dictionary *dict);
static int rondb_define_sessions_table(NdbDictionary::Dictionary *dict);
static int rondb_define_session_by_client_table(NdbDictionary::Dictionary *dict);
static int rondb_define_clients_table(NdbDictionary::Dictionary *dict);
static int rondb_define_drc_slots_table(NdbDictionary::Dictionary *dict);

/* Overwrite the schema version row (the row exists: seeded at bootstrap). */
static int rondb_write_schema_version(rondb_shim_handle *state,
                                      uint64_t version)
{
    NdbDictionary::Dictionary *dict = rondb_get_dictionary(state);
    const NdbDictionary::Table *meta_tbl;
    NdbTransaction *utx;
    NdbOperation *uop;
    NdbError err;
    char kbuf[64];

    if (dict == nullptr) { return -1; }
    meta_tbl = dict->getTable(RONDB_TBL_META);
    if (meta_tbl == nullptr) { return -1; }
    utx = rondb_get_ndb(state)->startTransaction();
    if (utx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "schema_version startTx");
    }
    uop = utx->getNdbOperation(meta_tbl);
    if (uop == nullptr) {
        err = utx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(utx);
        return rondb_report_error(err, "schema_version getOp");
    }
    std::memset(kbuf, ' ', sizeof(kbuf));
    std::strncpy(kbuf, RONDB_META_KEY_SCHEMA, sizeof(kbuf) - 1);
    uop->updateTuple();
    uop->equal(RONDB_META_COL_KEY, kbuf);
    if (rondb_set_value_u64(uop, RONDB_META_COL_VAL, version) != 0) {
        rondb_get_ndb(state)->closeTransaction(utx);
        return -1;
    }
    if (utx->execute(NdbTransaction::Commit) == -1) {
        err = utx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(utx);
        return rondb_report_error(err, "schema_version commit");
    }
    rondb_get_ndb(state)->closeTransaction(utx);
    return 0;
}

int rondb_shim_stripe_unit_hi_present(void *handle)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;

    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_STRIPE_MAPS);
    if (tbl == nullptr) { return 0; }
    return tbl->getColumn(RONDB_SM_COL_STRIPE_UNIT_HI) != nullptr ? 1 : 0;
}

int rondb_shim_schema_version_get(void *handle, uint64_t *version_out)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);

    if (state == nullptr || version_out == nullptr) { return -1; }
    return rondb_read_meta_u64(state, RONDB_META_KEY_SCHEMA, version_out);
}

int rondb_shim_schema_version_set(void *handle, uint64_t version)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);

    /* Only the two versions this build knows how to live with. */
    if (state == nullptr ||
        (version != RONDB_SCHEMA_VERSION &&
         version != RONDB_SCHEMA_VERSION_WIDE_UNIT)) {
        return -1;
    }
    return rondb_write_schema_version(state, version);
}

int rondb_shim_bootstrap_metadata(void *handle, const char *schema)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, schema);
    NdbDictionary::Dictionary *dict;
    uint64_t schema_version = 0;

    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }

    /* Create all 21 tables. Order matters: no FK dependencies. */
    if (rondb_define_meta_table(dict) != 0) { return -1; }
    if (rondb_define_inodes_table(dict) != 0) { return -1; }
    if (rondb_define_dirents_table(dict) != 0) { return -1; }
    if (rondb_define_stripe_maps_table(dict) != 0) { return -1; }
    if (rondb_define_stripe_entries_table(dict) != 0) { return -1; }
    if (rondb_define_rename_journal_table(dict) != 0) { return -1; }
    if (rondb_define_ns_locks_table(dict) != 0) { return -1; }
    if (rondb_define_ns_lock_holders_table(dict) != 0) { return -1; }
    if (rondb_define_partition_map_table(dict) != 0) { return -1; }
    /* Phase 1: catalogue + coordination parity tables.
     * No inline_data table -- pNFS routes all data through DSes. */
    if (rondb_define_xattrs_table(dict) != 0) { return -1; }
    if (rondb_define_ds_registry_table(dict) != 0) { return -1; }
    if (rondb_define_ds_provision_table(dict) != 0) { return -1; }
    if (rondb_define_quota_rules_table(dict) != 0) { return -1; }
    if (rondb_define_quota_usage_table(dict) != 0) { return -1; }
    if (rondb_define_gc_queue_table(dict) != 0) { return -1; }
    if (rondb_define_prealloc_pool_table(dict) != 0) { return -1; }
    /*
     * On fresh install the v6 layout_state DDL creates the correct
     * schema directly.  On upgrade from v5 the old (stateid_other)
     * PK table is dropped in the upgrade block below and this DDL
     * is re-run.
     * The v6 schema has no mds_layout_by_client table.
     */
    if (rondb_define_layout_state_table(dict) != 0) { return -1; }
    if (rondb_define_layout_by_file_table(dict) != 0) { return -1; }
    if (rondb_define_ds_layout_idx_table(dict) != 0) { return -1; }
    if (rondb_define_client_recovery_table(dict) != 0) { return -1; }
    /* Phase 9 tables */
    if (rondb_define_node_registry_table(dict) != 0) { return -1; }
    if (rondb_define_delta_broadcast_table(dict) != 0) { return -1; }
    /* Shared protocol state tables (shared-attr) */
    if (rondb_define_open_state_table(dict) != 0) { return -1; }
    if (rondb_define_open_by_file_table(dict) != 0) { return -1; }
    if (rondb_define_open_by_client_table(dict) != 0) { return -1; }
    if (rondb_define_byte_locks_table(dict) != 0) { return -1; }
    if (rondb_define_lock_by_owner_table(dict) != 0) { return -1; }
    if (rondb_define_delegations_table(dict) != 0) { return -1; }
    if (rondb_define_deleg_by_file_table(dict) != 0) { return -1; }
    if (rondb_define_deleg_by_client_table(dict) != 0) { return -1; }
    if (rondb_define_sessions_table(dict) != 0) { return -1; }
    if (rondb_define_session_by_client_table(dict) != 0) { return -1; }
    if (rondb_define_clients_table(dict) != 0) { return -1; }
    if (rondb_define_drc_slots_table(dict) != 0) { return -1; }
    if (rondb_define_remove_pending_table(dict) != 0) { return -1; }

    /* Seed metadata rows. */
    if (rondb_seed_meta_row(state, RONDB_META_KEY_SCHEMA,
                            RONDB_SCHEMA_VERSION) != 0) {
        return -1;
    }
    if (rondb_read_meta_u64(state, RONDB_META_KEY_SCHEMA,
                            &schema_version) != 0) {
        return -1;
    }
    /*
     * v8 stored synthetic DS owner columns -- added IDEMPOTENTLY and
     * UNCONDITIONALLY (not gated on the schema-version bump) so a cluster
     * whose version was advanced by an earlier attempt that failed to add
     * the columns still self-heals on the next start.  No-op once present.
     * Non-fatal: on ALTER failure the columns stay absent and the
     * getColumn-guarded write path falls back to the legacy layout chown.
     */
    (void)rondb_alter_add_synth_cols(dict, RONDB_TBL_INODES,
            RONDB_INO_COL_SYNTH_SUID, RONDB_INO_COL_SYNTH_SGID);
    (void)rondb_alter_add_synth_cols(dict, RONDB_TBL_PREALLOC_POOL,
            RONDB_PP_COL_SYNTH_SUID, RONDB_PP_COL_SYNTH_SGID);
    /*
     * mds_gc_queue sweep_hint -- same idempotent + unconditional pattern
     * as the synth columns: added on every start so a cluster that ran a
     * pre-hint binary self-heals.  Non-fatal on failure: enqueue guards
     * on getColumn() and the drainer treats a missing/NULL hint as the
     * legacy dense sweep.
     */
    (void)rondb_alter_add_unsigned_col(dict, RONDB_TBL_GC_QUEUE,
            RONDB_GC_COL_SWEEP_HINT);
    /*
     * mds_stripe_maps stripe_unit_hi (the high word of the 64-bit
     * stripe unit): the same idempotent + unconditional pattern.
     * Non-fatal on failure: every header write guards on getColumn()
     * and refuses a unit of 4 GiB or more while the column is absent;
     * every unit below that is stored and read exactly as before.
     */
    if (rondb_alter_add_unsigned_col(dict, RONDB_TBL_STRIPE_MAPS,
            RONDB_SM_COL_STRIPE_UNIT_HI) != 0) {
        /* NDB adds a column online only to a table that has a
         * variable-size part; mds_stripe_maps created before this
         * column is all fixed-size attributes (error 741).  The
         * operator adds the column with a copying ALTER through a
         * MySQL server attached to the cluster, or recreates the
         * table (export, drop, bootstrap, import) with the heads
         * stopped.  Until then units below 4 GiB work as before and
         * a head with stripe_unit_max_bytes above 2 GiB refuses to
         * start (catalogue_rondb.c). */
        std::fprintf(stderr,
                     "WARN: %s.%s could not be added online; units of "
                     "4 GiB or more are refused on this cluster until the "
                     "column exists (copying ALTER through a MySQL server: "
                     "ALTER TABLE %s ADD COLUMN %s INT UNSIGNED NULL "
                     "COLUMN_FORMAT DYNAMIC, ALGORITHM=COPY)\n",
                     RONDB_TBL_STRIPE_MAPS, RONDB_SM_COL_STRIPE_UNIT_HI,
                     RONDB_TBL_STRIPE_MAPS, RONDB_SM_COL_STRIPE_UNIT_HI);
    }
    if (schema_version < RONDB_SCHEMA_VERSION) {
        /* Upgrade: bump schema version to current. */
        std::fprintf(stderr,
                     "INFO: RonDB schema version %llu -> %u (upgrade)\n",
                     (unsigned long long)schema_version,
                     (unsigned)RONDB_SCHEMA_VERSION);

        /* v5 -> v6: drop the old layout_state table (PK=stateid_other)
         * and the legacy layout_by_client table.  The DDL below will
         * recreate layout_state with the new composite PK on its
         * first call; layout_by_client is gone for good.  Existing
         * layout rows are lost -- acceptable for transient protocol
         * state that clients rebuild on reconnect. */
        if (schema_version < 6) {
            (void)rondb_drop_table_if_exists(dict, RONDB_TBL_LAYOUT_STATE);
            (void)rondb_drop_table_if_exists(dict, RONDB_TBL_LAYOUT_BY_CLIENT);
            /* Re-create layout_state with the new schema. */
            if (rondb_define_layout_state_table(dict) != 0) {
                return -1;
            }
        }
        if (schema_version < 7) {
            /* v6 -> v7: mds_gc_queue gains owner_mds_id.  The queue holds
             * only transient DS-cleanup work (drained every few seconds),
             * so drop + recreate with the new column instead of an online
             * ALTER.  mds_prealloc_pool is created by the DDL pass above. */
            (void)rondb_drop_table_if_exists(dict, RONDB_TBL_GC_QUEUE);
            if (rondb_define_gc_queue_table(dict) != 0) {
                return -1;
            }
        }
        if (schema_version < 8) {
            /* v7 -> v8: mds_inodes + mds_prealloc_pool gain synth_suid/
             * synth_sgid (RFC 8435 S2.2 stored synthetic DS owner).  These
             * tables are PERSISTENT (namespace + prestaged slots), so use an
             * ONLINE ADD COLUMN (nullable + dynamic) rather than drop/recreate.
             * Idempotent: skipped when the columns already exist. */
            if (rondb_alter_add_synth_cols(dict, RONDB_TBL_INODES,
                    RONDB_INO_COL_SYNTH_SUID, RONDB_INO_COL_SYNTH_SGID) != 0) {
                return -1;
            }
            if (rondb_alter_add_synth_cols(dict, RONDB_TBL_PREALLOC_POOL,
                    RONDB_PP_COL_SYNTH_SUID, RONDB_PP_COL_SYNTH_SGID) != 0) {
                return -1;
            }
        }
        if (schema_version < 10) {
            /* v10: async-REMOVE delete manifest table (ported, additive). */
            if (rondb_define_remove_pending_table(dict) != 0) {
                return -1;
            }
        }
        /* Force-update the schema version row (best effort, as before:
         * the upgrade steps above are idempotent and run again on the
         * next start if the row did not advance). */
        (void)rondb_write_schema_version(state, RONDB_SCHEMA_VERSION);
    } else if (schema_version == RONDB_SCHEMA_VERSION_WIDE_UNIT) {
        /* A head with a raised stripe_unit_max_bytes marked the cluster
         * (rondb_schema.h, v11): stripe units above 4 GiB - 1 may be
         * stored here.  This build reads them; a build without the
         * 64-bit stripe unit refuses to start below. */
        std::fprintf(stderr,
                     "INFO: RonDB schema version %llu: wide stripe units "
                     "may be stored on this cluster; builds without the "
                     "64-bit stripe unit must not be started against it\n",
                     (unsigned long long)schema_version);
    } else if (schema_version > RONDB_SCHEMA_VERSION) {
        std::fprintf(stderr,
                     "ERROR: RonDB schema version %llu > expected %u; "
                     "downgrade not supported\n",
                     (unsigned long long)schema_version,
                     (unsigned)RONDB_SCHEMA_VERSION);
        return -1;
    }
    if (rondb_seed_meta_row(state, RONDB_META_KEY_FILEID,
                            MDS_FILEID_ROOT + 1) != 0) {
        return -1;
    }
    /* Seed GC sequence counter (starts at 1). */
    if (rondb_seed_meta_row(state, RONDB_META_KEY_GC_SEQ, 1) != 0) {
        return -1;
    }
    /* Seed delta broadcast seqno counter (starts at 1). */
    if (rondb_seed_meta_row(state, RONDB_META_KEY_DELTA_SEQ, 1) != 0) {
        return -1;
    }

    if (rondb_seed_root_inode(state) != 0) {
        return -1;
    }
    if (rondb_seed_partition_row(state) != 0) {
        return -1;
    }

    return 0;
}

int rondb_shim_cleanup_metadata(void *handle, const char *schema)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, schema);
    NdbDictionary::Dictionary *dict;

    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }

    /* Drop in reverse dependency order. */
    /* Shared protocol state tables (shared-attr) */
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_DRC_SLOTS);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_CLIENTS);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_SESSION_BY_CLIENT);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_SESSIONS);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_DELEG_BY_CLIENT);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_DELEG_BY_FILE);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_DELEGATIONS);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_LOCK_BY_OWNER);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_BYTE_LOCKS);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_OPEN_BY_CLIENT);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_OPEN_BY_FILE);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_OPEN_STATE);
    /* Phase 9 tables */
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_DELTA_BROADCAST);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_NODE_REGISTRY);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_CLIENT_RECOVERY);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_DS_LAYOUT_IDX);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_LAYOUT_BY_FILE);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_LAYOUT_BY_CLIENT);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_LAYOUT_STATE);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_GC_QUEUE);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_PREALLOC_POOL);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_QUOTA_USAGE);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_QUOTA_RULES);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_DS_PROVISION);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_DS_REGISTRY);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_XATTRS);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_PARTITION_MAP);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_NS_LOCK_HOLDERS);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_NS_LOCKS);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_RENAME_JOURNAL);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_STRIPE_ENTRIES);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_STRIPE_MAPS);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_DIRENTS);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_INODES);
    (void)rondb_drop_table_if_exists(dict, RONDB_TBL_META);

    return 0;
}

/* -----------------------------------------------------------------------
 * Fileid batch allocation
 * ----------------------------------------------------------------------- */

int rondb_shim_fileid_batch_alloc(void *handle, uint32_t batch_size,
                                  uint64_t *out_base, uint32_t *out_count)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *val_attr;
    NdbError err;
    uint64_t old_val;
    char key_buf[64];

    if (state == nullptr || out_base == nullptr || out_count == nullptr ||
        batch_size == 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_META);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "fileid_alloc startTx");
    }

    /* Read current counter with exclusive lock. */
    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "fileid_alloc readOp");
    }
    op->readTuple(NdbOperation::LM_Exclusive);
    std::memset(key_buf, ' ', sizeof(key_buf));
    std::strncpy(key_buf, RONDB_META_KEY_FILEID, sizeof(key_buf) - 1);
    op->equal(RONDB_META_COL_KEY, key_buf);
    val_attr = op->getValue(RONDB_META_COL_VAL, nullptr);
    /* getValue can fail (e.g. op exhaustion); the NdbRecAttr is
     * dereferenced after execute, so a NULL here must abort. */
    if (val_attr == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "fileid_alloc getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "fileid_alloc read exec");
    }

    old_val = val_attr->u_64_value();

    /* Update counter = old + batch_size. */
    {
        NdbOperation *upd = tx->getNdbOperation(tbl);
        if (upd == nullptr) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "fileid_alloc updOp");
        }
        upd->updateTuple();
        upd->equal(RONDB_META_COL_KEY, key_buf);
        (void)rondb_set_value_u64(upd, RONDB_META_COL_VAL, old_val + batch_size);
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "fileid_alloc commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    *out_base = old_val;
    *out_count = batch_size;
    return 0;
}

/* -----------------------------------------------------------------------
 * Inode CRUD
 * ----------------------------------------------------------------------- */

int rondb_shim_inode_get(void *handle, uint64_t fileid,
                         uint8_t *buf, uint32_t buflen, uint32_t *outlen,
                         int read_mode)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr || buf == nullptr || outlen == nullptr ||
        buflen < RONDB_INODE_FIXED_SIZE) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_INODES);
    if (tbl == nullptr) { return -1; }

    /* TC locality: start txn hinted to fileid's partition. */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "inode_get startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "inode_get getOp");
    }

    op->readTuple(rondb_map_lock_mode(read_mode));
    (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, fileid);

    /* Request every column via the shared helper (v8 synth + v9 inline
     * trailers included) so this path can never drift from the
     * canonical wire image.  See rondb_get_inode_attrs. */
    struct rondb_inode_attrs ia;
    {
        int arc = rondb_get_inode_attrs(op, tbl, &ia);
        if (arc == -2) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "inode_get getValue");
        }
        if (arc != 0) {
            /* Invalid arguments: no NDB call was made, so there is no
             * transaction error to report. */
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "inode_get exec");
    }

    /* NDB may report NOT_FOUND on the operation even when execute
     * succeeds.  Check per-operation error before reading values. */
    if (op->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1; /* NOT_FOUND */
    }

    /* Pack the complete wire image via the shared packer. */
    rondb_pack_inode_attrs(buf, fileid, &ia);

    rondb_get_ndb(state)->closeTransaction(tx);
    *outlen = RONDB_INODE_FIXED_SIZE;
    return 0;
}

int rondb_shim_inode_put(void *handle, uint64_t fileid,
                         const uint8_t *buf, uint32_t buflen)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    struct mds_inode ino;
    uint32_t shard;

    if (state == nullptr || buf == nullptr ||
        buflen < RONDB_INODE_FIXED_SIZE) {
        return -1;
    }

    /* Deserialise the byte buffer to extract typed column values. */
    if (rondb_inode_deserialize(buf, buflen, &ino, &shard) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_INODES);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "inode_put startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "inode_put getOp");
    }

    op->writeTuple();
    (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, fileid);
    rondb_set_inode_values(op, &ino, shard);
    /* writeTuple() is an upsert: columns left unset are reset to their
     * default.  rondb_set_inode_values writes neither the v8 synth-owner
     * nor the v9 inline-stripe columns, so persist them here from the
     * fully deserialized inode -- otherwise this put would strip the
     * inline single-stripe DS map (INLINE_STRIPE flag kept, ds_id/fh
     * zeroed) and the synthetic DS owner off any inode that carries
     * them, matching the ns_create write set. */
    rondb_set_inode_synth(op, tbl, &ino);
    rondb_set_inode_inline_stripe(op, tbl, &ino);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "inode_put commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_inode_setattr_atomic(void *handle, uint64_t fileid,
                                    const uint8_t *updated_buf,
                                    uint32_t buflen)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *rd_op, *wr_op;
    NdbError err;
    struct mds_inode ino;
    uint32_t shard;

    if (state == nullptr || updated_buf == nullptr ||
        buflen < RONDB_INODE_FIXED_SIZE) {
        return -1;
    }
    if (rondb_inode_deserialize(updated_buf, buflen, &ino, &shard) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_INODES);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(
            tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(
            rondb_get_ndb(state)->getNdbError(),
            "setattr_atomic startTx");
    }

    /* 1. Exclusive-lock read -- serialises concurrent setattrs on
     *    the same inode at the NDB row-lock level. */
    rd_op = tx->getNdbOperation(tbl);
    if (rd_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "setattr_atomic rdOp");
    }
    rd_op->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(rd_op, RONDB_INO_COL_FILEID, fileid);
    /* We don't need to fetch values -- the caller already computed
     * the merged result.  The exclusive read is solely for locking. */
    rd_op->getValue(RONDB_INO_COL_NLINK, nullptr);

    /* 2. Update with pre-merged inode values in the same txn. */
    wr_op = tx->getNdbOperation(tbl);
    if (wr_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "setattr_atomic wrOp");
    }
    wr_op->updateTuple();
    (void)rondb_equal_u64(wr_op, RONDB_INO_COL_FILEID, fileid);
    rondb_set_inode_values(wr_op, &ino, shard);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "setattr_atomic commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/*
 * Single-transaction read-modify-write setattr.
 *
 * Sequence:
 *   1. startTransaction (TC-hinted to fileid's partition).
 *   2. readTuple(LM_Exclusive) fetching every inode column.
 *   3. execute(NoCommit) -- gets values, holds the row lock.
 *   4. Apply caller's MDS_ATTR_* mask onto the read-back struct.
 *   5. Bump ctime, increment change.
 *   6. updateTuple with the merged values.
 *   7. execute(Commit) -- releases lock.
 *
 * The lock is held continuously from step 2 through step 7, closing
 * the lost-update window the legacy two-call form left open between
 * its committed read and its locked write.  Mask handling mirrors
 * catalogue_rondb_ns_setattr's pre-fold semantics bit-for-bit so the
 * caller-visible contract is unchanged.
 */
int rondb_shim_inode_setattr_rmw(void *handle, uint64_t fileid,
                                 uint32_t mask,
                                 const uint8_t *attrs_buf,
                                 uint32_t attrs_buflen)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *rd_op, *wr_op;
    NdbError err;
    struct mds_inode attrs_in;
    struct mds_inode merged;
    uint32_t attrs_shard = 0;
    uint32_t row_shard = 0;
    struct timespec now;

    if (state == nullptr || attrs_buf == nullptr ||
        attrs_buflen < RONDB_INODE_FIXED_SIZE) {
        return -1;
    }
    if (rondb_inode_deserialize(attrs_buf, attrs_buflen,
                                &attrs_in, &attrs_shard) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_INODES);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(
            tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(
            rondb_get_ndb(state)->getNdbError(),
            "setattr_rmw startTx");
    }

    /* 1. Exclusive-lock read, fetching every inode column. */
    rd_op = tx->getNdbOperation(tbl);
    if (rd_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "setattr_rmw rdOp");
    }
    rd_op->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(rd_op, RONDB_INO_COL_FILEID, fileid);

    /* Deliberately NOT rondb_get_inode_attrs(): the merged struct stays
     * local to this function, and the write-back uses updateTuple(),
     * which leaves every column it does not setValue() untouched.
     * rondb_set_inode_values() sets neither the v8 synth nor the v9
     * inline-stripe columns, so those survive the RMW unread. */
    NdbRecAttr *a_type   = rd_op->getValue(RONDB_INO_COL_TYPE, nullptr);
    NdbRecAttr *a_mode   = rd_op->getValue(RONDB_INO_COL_MODE, nullptr);
    NdbRecAttr *a_nlink  = rd_op->getValue(RONDB_INO_COL_NLINK, nullptr);
    NdbRecAttr *a_uid    = rd_op->getValue(RONDB_INO_COL_UID, nullptr);
    NdbRecAttr *a_gid    = rd_op->getValue(RONDB_INO_COL_GID, nullptr);
    NdbRecAttr *a_size   = rd_op->getValue(RONDB_INO_COL_FILE_SIZE, nullptr);
    NdbRecAttr *a_sused  = rd_op->getValue(RONDB_INO_COL_SPACE_USED, nullptr);
    NdbRecAttr *a_atsec  = rd_op->getValue(RONDB_INO_COL_ATIME_SEC, nullptr);
    NdbRecAttr *a_atnsec = rd_op->getValue(RONDB_INO_COL_ATIME_NSEC, nullptr);
    NdbRecAttr *a_mtsec  = rd_op->getValue(RONDB_INO_COL_MTIME_SEC, nullptr);
    NdbRecAttr *a_mtnsec = rd_op->getValue(RONDB_INO_COL_MTIME_NSEC, nullptr);
    NdbRecAttr *a_ctsec  = rd_op->getValue(RONDB_INO_COL_CTIME_SEC, nullptr);
    NdbRecAttr *a_ctnsec = rd_op->getValue(RONDB_INO_COL_CTIME_NSEC, nullptr);
    NdbRecAttr *a_change = rd_op->getValue(RONDB_INO_COL_CHANGE, nullptr);
    NdbRecAttr *a_gen    = rd_op->getValue(RONDB_INO_COL_GENERATION, nullptr);
    NdbRecAttr *a_flags  = rd_op->getValue(RONDB_INO_COL_FLAGS, nullptr);
    NdbRecAttr *a_verf   = rd_op->getValue(RONDB_INO_COL_CREATE_VERF, nullptr);
    NdbRecAttr *a_parent = rd_op->getValue(RONDB_INO_COL_PARENT, nullptr);
    NdbRecAttr *a_shard  = rd_op->getValue(RONDB_INO_COL_HOME_SHARD, nullptr);

    /* NoCommit so values land and the lock is still held for the
     * follow-up updateTuple. */
    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "setattr_rmw rdExec");
    }
    if (rd_op->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1;
    }

    /* 2. Materialise the read-back inode in a local struct. */
    memset(&merged, 0, sizeof(merged));
    merged.fileid        = fileid;
    merged.type          = (enum mds_file_type)a_type->u_8_value();
    merged.mode          = a_mode->u_32_value();
    merged.nlink         = a_nlink->u_32_value();
    merged.uid           = a_uid->u_64_value();
    merged.gid           = a_gid->u_64_value();
    merged.size          = a_size->u_64_value();
    merged.space_used    = a_sused->u_64_value();
    merged.atime.tv_sec  = (time_t)a_atsec->u_64_value();
    merged.atime.tv_nsec = (long)a_atnsec->u_32_value();
    merged.mtime.tv_sec  = (time_t)a_mtsec->u_64_value();
    merged.mtime.tv_nsec = (long)a_mtnsec->u_32_value();
    merged.ctime.tv_sec  = (time_t)a_ctsec->u_64_value();
    merged.ctime.tv_nsec = (long)a_ctnsec->u_32_value();
    merged.change        = a_change->u_64_value();
    merged.generation    = a_gen->u_64_value();
    merged.flags         = a_flags->u_32_value();
    merged.create_verf   = a_verf->u_64_value();
    merged.parent_fileid = a_parent->u_64_value();
    row_shard            = a_shard->u_32_value();

    /* 3. Apply mask -- mirrors catalogue_rondb_ns_setattr's pre-fold
     *    branch list verbatim so callers see identical semantics. */
    clock_gettime(CLOCK_REALTIME, &now);
    if (mask & 0x01U)  { merged.mode  = attrs_in.mode;  }  /* MODE */
    if (mask & 0x02U)  { merged.uid   = attrs_in.uid;   }  /* UID  */
    if (mask & 0x04U)  { merged.gid   = attrs_in.gid;   }  /* GID  */
    if (mask & 0x08U)  { merged.size  = attrs_in.size;  }  /* SIZE */
    /* SIZE_EXTEND: grow-only — concurrent LAYOUTCOMMITs must not
     * clobber a larger size already committed by a peer writer. */
    if (mask & MDS_ATTR_SIZE_EXTEND) {
        if (attrs_in.size > merged.size) {
            merged.size = attrs_in.size;
        }
    }
    if (mask & 0x10U)  { merged.atime = attrs_in.atime; }  /* ATIME */
    if (mask & 0x20U)  { merged.mtime = attrs_in.mtime; }  /* MTIME */
    if (mask & 0x40U)  { merged.atime = now;            }  /* ATIME_NOW */
    if (mask & 0x80U)  { merged.mtime = now;            }  /* MTIME_NOW */
    if (mask & 0x100U) { merged.flags = attrs_in.flags; }  /* FLAGS */
    merged.ctime = now;
    merged.change++;

    /* 4. Update with merged values inside the same transaction. */
    wr_op = tx->getNdbOperation(tbl);
    if (wr_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "setattr_rmw wrOp");
    }
    wr_op->updateTuple();
    (void)rondb_equal_u64(wr_op, RONDB_INO_COL_FILEID, fileid);
    rondb_set_inode_values(wr_op, &merged, row_shard);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "setattr_rmw wrExec");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_inode_del(void *handle, uint64_t fileid)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_INODES);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "inode_del startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "inode_del getOp");
    }

    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, fileid);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 0; } /* row didn't exist -- ok */
        return rondb_report_error(err, "inode_del commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Dirent CRUD
 * ----------------------------------------------------------------------- */

int rondb_shim_ns_lookup(void *handle, uint64_t parent_fileid,
                         const char *name,
                         uint64_t *child_fileid, uint8_t *child_type,
                         uint8_t *inode_buf, uint32_t inode_buflen,
                         uint32_t *inode_outlen)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *dir_tbl;
    const NdbDictionary::Table *ino_tbl;
    NdbTransaction *tx;
    NdbOperation *dir_op;
    NdbOperation *ino_op;
    NdbRecAttr *a_cfid, *a_ctype;
    NdbError err;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;

    if (state == nullptr || name == nullptr ||
        child_fileid == nullptr || child_type == nullptr ||
        inode_buf == nullptr || inode_outlen == nullptr ||
        inode_buflen < RONDB_INODE_FIXED_SIZE) {
        return -1;
    }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_value, sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    dir_tbl = dict->getTable(RONDB_TBL_DIRENTS);
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    if (dir_tbl == nullptr || ino_tbl == nullptr) { return -1; }

    /* Start transaction on dirent partition. */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = rondb_get_ndb(state)->startTransaction(
            dir_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(
            rondb_get_ndb(state)->getNdbError(),
            "ns_lookup startTx");
    }

    /* Op 1: read dirent. */
    dir_op = tx->getNdbOperation(dir_tbl);
    if (dir_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ns_lookup dir_op");
    }
    dir_op->readTuple(NdbOperation::LM_CommittedRead);
    (void)rondb_equal_u64(dir_op, RONDB_DIR_COL_PARENT, parent_fileid);
    dir_op->equal(RONDB_DIR_COL_NAME,
                  (const char *)name_value, name_value_len);
    a_cfid  = dir_op->getValue(RONDB_DIR_COL_CHILD_FID, nullptr);
    a_ctype = dir_op->getValue(RONDB_DIR_COL_CHILD_TYPE, nullptr);

    /* Execute dirent read with NoCommit -- keep txn open for inode read. */
    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        if (rondb_is_temporary(err)) { return -2; }
        return rondb_report_error(err, "ns_lookup dir exec");
    }
    if (dir_op->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1; /* NOTFOUND */
    }

    uint64_t cfid = a_cfid->u_64_value();
    uint8_t ctype = (uint8_t)a_ctype->u_8_value();

    /* Op 2: read inode using the child_fileid from the dirent. */
    ino_op = tx->getNdbOperation(ino_tbl);
    if (ino_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ns_lookup ino_op");
    }
    ino_op->readTuple(NdbOperation::LM_CommittedRead);
    (void)rondb_equal_u64(ino_op, RONDB_INO_COL_FILEID, cfid);

    /* Shared fetch -- same column set and trailers as every other
     * inode read path (see rondb_get_inode_attrs). */
    struct rondb_inode_attrs ia;
    {
        int arc = rondb_get_inode_attrs(ino_op, ino_tbl, &ia);
        if (arc == -2) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "ns_lookup getValue");
        }
        if (arc != 0) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
    }

    /* Commit -- both reads complete in this single round-trip. */
    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        if (rondb_is_temporary(err)) { return -2; }
        return rondb_report_error(err, "ns_lookup ino exec");
    }
    if (ino_op->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1; /* inode not found -- orphan dirent */
    }

    *child_fileid = cfid;
    *child_type   = ctype;

    /* Pack the complete wire image via the shared packer. */
    rondb_pack_inode_attrs(inode_buf, cfid, &ia);

    rondb_get_ndb(state)->closeTransaction(tx);
    *inode_outlen = RONDB_INODE_FIXED_SIZE;
    return 0;
}


/* ==== Async-REMOVE delete manifest (ported) ==== */
/* Shared row-decode for the peek / scan readers below.  All ten
 * getValue handles must be non-NULL (asserted by the callers). */
struct rondb_rp_attrs {
    NdbRecAttr *a_seq, *a_dir, *a_name, *a_cfid, *a_cgen;
    NdbRecAttr *a_enq, *a_cmds, *a_cboot, *a_cexp, *a_retry;
};

static int rondb_rp_decode_row(const struct rondb_rp_attrs *a,
                               struct mds_remove_pending_entry *e)
{
    std::memset(e, 0, sizeof(*e));
    e->remove_seq       = a->a_seq->u_64_value();
    e->dir_fileid       = a->a_dir->u_64_value();
    e->child_fileid     = a->a_cfid->u_64_value();
    e->child_generation = a->a_cgen->u_64_value();
    e->enqueued_ns      = a->a_enq->u_64_value();
    e->claim_mds_id     = a->a_cmds->u_32_value();
    e->claim_boot       = a->a_cboot->u_64_value();
    e->claim_expires_ns = a->a_cexp->u_64_value();
    e->retries          = a->a_retry->u_32_value();
    return rondb_decode_varbinary_string_attr(a->a_name, e->name,
                                              sizeof(e->name));
}

static int rondb_rp_get_values(NdbScanOperation *scan,
                               struct rondb_rp_attrs *a)
{
    a->a_seq   = scan->getValue(RONDB_RP_COL_SEQ, nullptr);
    a->a_dir   = scan->getValue(RONDB_RP_COL_DIR_FILEID, nullptr);
    a->a_name  = scan->getValue(RONDB_RP_COL_NAME, nullptr);
    a->a_cfid  = scan->getValue(RONDB_RP_COL_CHILD_FILEID, nullptr);
    a->a_cgen  = scan->getValue(RONDB_RP_COL_CHILD_GEN, nullptr);
    a->a_enq   = scan->getValue(RONDB_RP_COL_ENQUEUED_NS, nullptr);
    a->a_cmds  = scan->getValue(RONDB_RP_COL_CLAIM_MDS, nullptr);
    a->a_cboot = scan->getValue(RONDB_RP_COL_CLAIM_BOOT, nullptr);
    a->a_cexp  = scan->getValue(RONDB_RP_COL_CLAIM_EXPIRES, nullptr);
    a->a_retry = scan->getValue(RONDB_RP_COL_RETRIES, nullptr);
    if (a->a_seq == nullptr || a->a_dir == nullptr ||
        a->a_name == nullptr || a->a_cfid == nullptr ||
        a->a_cgen == nullptr || a->a_enq == nullptr ||
        a->a_cmds == nullptr || a->a_cboot == nullptr ||
        a->a_cexp == nullptr || a->a_retry == nullptr) {
        return -1;
    }
    return 0;
}


int rondb_shim_remove_pending_seq_alloc(void *handle, uint64_t *seq_out)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);

    if (state == nullptr || seq_out == nullptr) { return -1; }

    /* Lock-free local minting (ported shape): high bits carry a
     * per-process disambiguator, low bits a monotonic counter seeded
     * from CLOCK_REALTIME, so multi-MDS peers mint globally distinct
     * sequences with no cross-node coordination.  The drainer only
     * needs uniqueness + rough ordering. */
    static std::atomic<uint64_t> rp_seq_counter{0};
    uint64_t c = rp_seq_counter.fetch_add(1ULL, std::memory_order_relaxed);
    if (c == 0) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        uint64_t seed = ((uint64_t)ts.tv_sec << 20) ^
                        ((uint64_t)ts.tv_nsec << 1) ^
                        ((uint64_t)getpid() << 44);
        rp_seq_counter.fetch_add(seed & 0x0000FFFFFFFFF000ULL,
                                 std::memory_order_relaxed);
        c = rp_seq_counter.fetch_add(1ULL, std::memory_order_relaxed);
    }
    *seq_out = c;
    return 0;
}

int rondb_shim_remove_pending_enqueue(void *handle, uint64_t seq,
                                      uint64_t dir_fileid,
                                      const char *name,
                                      uint64_t child_fileid,
                                      uint64_t child_generation,
                                      uint64_t enqueued_ns)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;

    if (state == nullptr || name == nullptr || name[0] == '\0') {
        return -1;
    }
    if (rondb_encode_varbinary_string(name, 1U, name_value,
                                      sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_REMOVE_PENDING);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "remove_pending_enqueue startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_pending_enqueue insertOp");
    }
    op->insertTuple();
    (void)rondb_set_value_u64(op, RONDB_RP_COL_SEQ, seq);
    (void)rondb_set_value_u64(op, RONDB_RP_COL_DIR_FILEID, dir_fileid);
    op->setValue(RONDB_RP_COL_NAME,
                 (const char *)name_value, name_value_len);
    (void)rondb_set_value_u64(op, RONDB_RP_COL_CHILD_FILEID, child_fileid);
    (void)rondb_set_value_u64(op, RONDB_RP_COL_CHILD_GEN,
                              child_generation);
    (void)rondb_set_value_u64(op, RONDB_RP_COL_ENQUEUED_NS, enqueued_ns);
    op->setValue(RONDB_RP_COL_CLAIM_MDS, (Uint32)0U);
    (void)rondb_set_value_u64(op, RONDB_RP_COL_CLAIM_BOOT, (uint64_t)0U);
    (void)rondb_set_value_u64(op, RONDB_RP_COL_CLAIM_EXPIRES, (uint64_t)0U);
    op->setValue(RONDB_RP_COL_RETRIES, (Uint32)0U);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_pending_enqueue commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_remove_pending_enqueue_unlink(void *handle, uint64_t seq,
                                      uint64_t dir_fileid,
                                      const char *name,
                                      uint64_t child_fileid,
                                      uint64_t child_generation,
                                      uint64_t enqueued_ns)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *rp_tbl;
    const NdbDictionary::Table *de_tbl;
    const NdbDictionary::Table *ino_tbl;
    NdbTransaction *tx;
    NdbOperation *rd_de;
    NdbOperation *rd_ino;
    NdbOperation *ins;
    NdbOperation *del_de;
    NdbOperation *up_ino;
    NdbRecAttr *a_cfid;
    NdbRecAttr *a_gen;
    NdbRecAttr *a_flags;
    NdbError err;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;

    if (state == nullptr || name == nullptr || name[0] == '\0') {
        return -1;
    }
    if (rondb_encode_varbinary_string(name, 1U, name_value,
                                      sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    rp_tbl = dict->getTable(RONDB_TBL_REMOVE_PENDING);
    de_tbl = dict->getTable(RONDB_TBL_DIRENTS);
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    if (rp_tbl == nullptr || de_tbl == nullptr || ino_tbl == nullptr) {
        return -1;
    }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "rp_enqueue_unlink startTx");
    }

    /* Round trip 1: exclusive guard reads (dirent + inode). */
    rd_de = tx->getNdbOperation(de_tbl);
    rd_ino = tx->getNdbOperation(ino_tbl);
    if (rd_de == nullptr || rd_ino == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "rp_enqueue_unlink readOps");
    }
    rd_de->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(rd_de, RONDB_DIR_COL_PARENT, dir_fileid);
    rd_de->equal(RONDB_DIR_COL_NAME, (const char *)name_value,
                 name_value_len);
    a_cfid = rd_de->getValue(RONDB_DIR_COL_CHILD_FID, nullptr);

    rd_ino->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(rd_ino, RONDB_INO_COL_FILEID, child_fileid);
    a_gen = rd_ino->getValue(RONDB_INO_COL_GENERATION, nullptr);
    a_flags = rd_ino->getValue(RONDB_INO_COL_FLAGS, nullptr);
    if (a_cfid == nullptr || a_gen == nullptr || a_flags == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "rp_enqueue_unlink getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "rp_enqueue_unlink guardRead");
    }
    if (rd_de->getNdbError().code == 626 ||
        rd_ino->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1; /* dirent or inode already gone */
    }
    if (a_cfid->u_64_value() != child_fileid ||
        a_gen->u_64_value() != child_generation) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1; /* renamed-over / recreated / stale generation */
    }

    /* Round trip 2: manifest insert + dirent delete + inode flag,
     * committed atomically. */
    ins = tx->getNdbOperation(rp_tbl);
    del_de = tx->getNdbOperation(de_tbl);
    up_ino = tx->getNdbOperation(ino_tbl);
    if (ins == nullptr || del_de == nullptr || up_ino == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "rp_enqueue_unlink mutOps");
    }
    ins->insertTuple();
    (void)rondb_set_value_u64(ins, RONDB_RP_COL_SEQ, seq);
    (void)rondb_set_value_u64(ins, RONDB_RP_COL_DIR_FILEID, dir_fileid);
    ins->setValue(RONDB_RP_COL_NAME,
                  (const char *)name_value, name_value_len);
    (void)rondb_set_value_u64(ins, RONDB_RP_COL_CHILD_FILEID,
                              child_fileid);
    (void)rondb_set_value_u64(ins, RONDB_RP_COL_CHILD_GEN,
                              child_generation);
    (void)rondb_set_value_u64(ins, RONDB_RP_COL_ENQUEUED_NS, enqueued_ns);
    ins->setValue(RONDB_RP_COL_CLAIM_MDS, (Uint32)0U);
    (void)rondb_set_value_u64(ins, RONDB_RP_COL_CLAIM_BOOT, (uint64_t)0U);
    (void)rondb_set_value_u64(ins, RONDB_RP_COL_CLAIM_EXPIRES,
                              (uint64_t)0U);
    ins->setValue(RONDB_RP_COL_RETRIES, (Uint32)0U);

    del_de->deleteTuple();
    (void)rondb_equal_u64(del_de, RONDB_DIR_COL_PARENT, dir_fileid);
    del_de->equal(RONDB_DIR_COL_NAME, (const char *)name_value,
                  name_value_len);

    up_ino->updateTuple();
    (void)rondb_equal_u64(up_ino, RONDB_INO_COL_FILEID, child_fileid);
    up_ino->setValue(RONDB_INO_COL_FLAGS,
                     (Uint32)(a_flags->u_32_value() |
                              MDS_IFLAG_DELETE_PENDING));

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "rp_enqueue_unlink commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_remove_pending_peek_batch(
    void *handle, uint64_t now_ns,
    struct mds_remove_pending_entry *entries,
    uint32_t cap, uint32_t *n_out)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Index *ix;
    NdbTransaction *tx;
    NdbIndexScanOperation *scan;
    struct rondb_rp_attrs at;
    NdbError err;
    int next_rc = 1;
    uint32_t n = 0;
    uint32_t examined = 0;

    if (n_out != nullptr) { *n_out = 0; }
    if (state == nullptr || entries == nullptr || cap == 0 ||
        n_out == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    ix = rondb_resolve_index(dict, RONDB_IX_RP_SEQ,
                             RONDB_TBL_REMOVE_PENDING);
    if (ix == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "remove_peek_batch startTx");
    }

    scan = tx->getNdbIndexScanOperation(ix);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_peek_batch getIndexScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead,
                         NdbScanOperation::SF_OrderBy) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_peek_batch readTuples");
    }

    if (rondb_rp_get_values(scan, &at) != 0) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_peek_batch getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_peek_batch exec");
    }

    while (n < cap && examined < cap + RONDB_UP_PEEK_EXAMINE_SLACK) {
        next_rc = scan->nextResult(true);
        if (next_rc != 0) { break; }
        examined++;

        uint32_t claim_mds = at.a_cmds->u_32_value();
        uint64_t claim_expires = at.a_cexp->u_64_value();

        if (claim_mds != 0U && claim_expires >= now_ns) {
            continue;
        }
        if (rondb_rp_decode_row(&at, &entries[n]) != 0) {
            continue;
        }
        n++;
    }
    if (next_rc != 0 && next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_peek_batch nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    *n_out = n;
    return 0;
}

int rondb_shim_remove_pending_scan_all(void *handle,
                                       rondb_remove_pending_scan_cb cb,
                                       void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    struct rondb_rp_attrs at;
    NdbError err;
    int next_rc;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_REMOVE_PENDING);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "remove_scan_all startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_scan_all getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_scan_all readTuples");
    }

    if (rondb_rp_get_values(scan, &at) != 0) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_scan_all getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_scan_all exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        struct mds_remove_pending_entry e;

        if (rondb_rp_decode_row(&at, &e) != 0) {
            continue;
        }
        if (cb(&e, ctx) != 0) {
            break;
        }
    }
    if (next_rc != 1 && next_rc != 0) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_scan_all nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_remove_pending_claim(void *handle, uint64_t seq,
                                    uint32_t mds_id,
                                    uint64_t boot_epoch,
                                    uint64_t now_ns,
                                    uint64_t claim_expires_ns)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *rd_op, *wr_op;
    NdbRecAttr *a_cmds, *a_cexp;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_REMOVE_PENDING);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "remove_claim startTx");
    }

    rd_op = tx->getNdbOperation(tbl);
    if (rd_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_claim rdOp");
    }
    rd_op->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(rd_op, RONDB_RP_COL_SEQ, seq);
    a_cmds = rd_op->getValue(RONDB_RP_COL_CLAIM_MDS, nullptr);
    a_cexp = rd_op->getValue(RONDB_RP_COL_CLAIM_EXPIRES, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626 ||
            err.classification == NdbError::NoDataFound) {
            return 1;
        }
        return rondb_report_error(err, "remove_claim read exec");
    }
    if (rd_op->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1;
    }

    {
        uint32_t cur_mds = a_cmds->u_32_value();
        uint64_t cur_exp = a_cexp->u_64_value();
        if (cur_mds != 0U && cur_exp >= now_ns) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1;
        }
    }

    wr_op = tx->getNdbOperation(tbl);
    if (wr_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_claim wrOp");
    }
    wr_op->updateTuple();
    (void)rondb_equal_u64(wr_op, RONDB_RP_COL_SEQ, seq);
    wr_op->setValue(RONDB_RP_COL_CLAIM_MDS, (Uint32)mds_id);
    (void)rondb_set_value_u64(wr_op, RONDB_RP_COL_CLAIM_BOOT, boot_epoch);
    (void)rondb_set_value_u64(wr_op, RONDB_RP_COL_CLAIM_EXPIRES,
                              claim_expires_ns);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626 ||
            err.classification == NdbError::NoDataFound) {
            return 1;
        }
        return rondb_report_error(err, "remove_claim commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_remove_pending_complete(void *handle, uint64_t seq)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_REMOVE_PENDING);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "remove_complete startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_complete delOp");
    }
    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_RP_COL_SEQ, seq);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 0; }
        return rondb_report_error(err, "remove_complete commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_remove_pending_bump_retry(void *handle, uint64_t seq)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_REMOVE_PENDING);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "remove_bump_retry startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_bump_retry updOp");
    }
    op->interpretedUpdateTuple();
    (void)rondb_equal_u64(op, RONDB_RP_COL_SEQ, seq);
    op->incValue(RONDB_RP_COL_RETRIES, (Uint32)1U);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 0; }
        return rondb_report_error(err, "remove_bump_retry commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_remove_pending_count(void *handle, uint32_t *count)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbError err;
    int next_rc;
    uint32_t n = 0;

    if (state == nullptr || count == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_REMOVE_PENDING);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "remove_count startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_count getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_count readTuples");
    }

    (void)scan->getValue(RONDB_RP_COL_SEQ, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_count exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        n++;
    }
    if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "remove_count nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    *count = n;
    return 0;
}

int rondb_shim_ns_parent_touch(void *handle, uint64_t fileid,
                               uint64_t change_delta,
                               int64_t stamp_sec, uint32_t stamp_nsec)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ino_tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr || change_delta == 0) {
        return -1;
    }

    Ndb *ndb = rondb_get_ndb(state);
    if (ndb == nullptr) { return -1; }

    dict = ndb->getDictionary();
    if (dict == nullptr) {
        (void)rondb_report_error(ndb->getNdbError(),
                                 "ns_parent_touch getDictionary");
        return -1;
    }
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    if (ino_tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = ndb->startTransaction(ino_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(ndb->getNdbError(),
                                 "ns_parent_touch startTx");
    }

    op = tx->getNdbOperation(ino_tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        ndb->closeTransaction(tx);
        return rondb_report_error(err, "ns_parent_touch op");
    }
    op->interpretedUpdateTuple();
    (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, fileid);
    op->incValue(RONDB_INO_COL_CHANGE, (Uint64)change_delta);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_MTIME_SEC,
                              (uint64_t)stamp_sec);
    op->setValue(RONDB_INO_COL_MTIME_NSEC, (Uint32)stamp_nsec);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_CTIME_SEC,
                              (uint64_t)stamp_sec);
    op->setValue(RONDB_INO_COL_CTIME_NSEC, (Uint32)stamp_nsec);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        ndb->closeTransaction(tx);
        if (err.code == 626) {
            return 1;   /* row gone — directory was removed */
        }
        return rondb_report_error(err, "ns_parent_touch commit");
    }
    ndb->closeTransaction(tx);
    return 0;
}

int rondb_shim_dirent_get(void *handle, uint64_t parent_fileid,
                          const char *name,
                          uint64_t *child_fileid, uint8_t *child_type,
                          int read_mode)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *a_cfid, *a_ctype;
    NdbError err;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;

    if (state == nullptr || name == nullptr ||
        child_fileid == nullptr || child_type == nullptr) {
        return -1;
    }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_value, sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "dirent_get startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dirent_get getOp");
    }

    op->readTuple(rondb_map_lock_mode(read_mode));
    (void)rondb_equal_u64(op, RONDB_DIR_COL_PARENT, parent_fileid);
    op->equal(RONDB_DIR_COL_NAME, (const char *)name_value, name_value_len);

    a_cfid  = op->getValue(RONDB_DIR_COL_CHILD_FID, nullptr);
    a_ctype = op->getValue(RONDB_DIR_COL_CHILD_TYPE, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "dirent_get exec");
    }

    /* NDB may report NOT_FOUND on the operation even when execute
     * succeeds.  Check per-operation error before reading values. */
    if (op->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1; /* NOT_FOUND */
    }

    *child_fileid = a_cfid->u_64_value();
    *child_type   = (uint8_t)a_ctype->u_8_value();

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_dirent_put(void *handle, uint64_t parent_fileid,
                          const char *name,
                          uint64_t child_fileid, uint8_t child_type)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;

    if (state == nullptr || name == nullptr) { return -1; }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_value, sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "dirent_put startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dirent_put getOp");
    }

    op->writeTuple();
    (void)rondb_equal_u64(op, RONDB_DIR_COL_PARENT, parent_fileid);
    op->equal(RONDB_DIR_COL_NAME, (const char *)name_value, name_value_len);
    (void)rondb_set_value_u64(op, RONDB_DIR_COL_CHILD_FID, child_fileid);
    op->setValue(RONDB_DIR_COL_CHILD_TYPE, (Uint32)child_type);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dirent_put commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_dirent_insert(void *handle, uint64_t parent_fileid,
                             const char *name,
                             uint64_t child_fileid, uint8_t child_type)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;

    if (state == nullptr || name == nullptr) { return -1; }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_value, sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "dirent_insert startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dirent_insert getOp");
    }

    /* insertTuple, NOT writeTuple: the dirent PK is the uniqueness
     * gate for open(O_CREAT) on an existing name.  writeTuple here
     * silently REPLACES the dirent with a fresh fileid, orphaning the
     * existing inode and its DS stripe data -- under an N-to-1 shared
     * file open storm every opener minted a private file and all but
     * the last opener's data vanished from the namespace. */
    op->insertTuple();
    (void)rondb_equal_u64(op, RONDB_DIR_COL_PARENT, parent_fileid);
    op->equal(RONDB_DIR_COL_NAME, (const char *)name_value, name_value_len);
    (void)rondb_set_value_u64(op, RONDB_DIR_COL_CHILD_FID, child_fileid);
    op->setValue(RONDB_DIR_COL_CHILD_TYPE, (Uint32)child_type);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::ConstraintViolation) {
            return 1; /* EXISTS -- dirent PK conflict */
        }
        if (rondb_is_temporary(err)) {
            return -2; /* Retryable */
        }
        return rondb_report_error(err, "dirent_insert commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_dirent_del(void *handle, uint64_t parent_fileid,
                          const char *name)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;

    if (state == nullptr || name == nullptr) { return -1; }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_value, sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "dirent_del startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dirent_del getOp");
    }

    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_DIR_COL_PARENT, parent_fileid);
    op->equal(RONDB_DIR_COL_NAME, (const char *)name_value, name_value_len);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 0; }
        return rondb_report_error(err, "dirent_del commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Readdir -- single-partition scan with explicit in-memory ordering.
 *
 * NdbScanOperation does not guarantee entry_name ordering, so the shim
 * copies all rows for the parent directory and sorts them bytewise before
 * invoking the callback.  This keeps start_after pagination stable.
 * ----------------------------------------------------------------------- */

int rondb_shim_ns_readdir(void *handle,
                          uint64_t parent_fileid,
                          const char *start_after,
                          uint32_t max_entries,
                          rondb_readdir_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    std::vector<rondb_readdir_row> rows;
    size_t first;
    size_t end;
    int rc;

    if (state == nullptr || cb == nullptr) { return -1; }

    rc = rondb_readdir_scan_parent(state, parent_fileid, &rows,
                                   "readdir startTx");
    if (rc != 0) {
        return rc;
    }

    if (rows.size() > 1) {
        rondb_readdir_sort_rows(rows);
    }

    first = rondb_readdir_start_index(rows, start_after);
    end = rondb_readdir_end_index(first, rows.size(), max_entries);

    for (size_t i = first; i < end; i++) {
        const rondb_readdir_row &row = rows[i];
        if (cb(row.child_fid, row.child_type,
               row.name.data(), (uint32_t)row.name.size(), ctx) != 0) {
            break;
        }
    }
    return 0;
}

int rondb_shim_dirent_name_for_child(void *handle,
                                     uint64_t parent_fileid,
                                     uint64_t child_fileid,
                                     char *name_out,
                                     size_t name_out_cap)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    std::vector<rondb_readdir_row> rows;
    int rc;

    if (state == nullptr || name_out == nullptr || name_out_cap == 0) {
        return -1;
    }

    rc = rondb_readdir_scan_parent(state, parent_fileid, &rows,
                                   "dirent_name_for_child startTx");
    if (rc != 0) {
        return rc;
    }

    for (const rondb_readdir_row &row : rows) {
        if (row.child_fid != child_fileid) {
            continue;
        }
        if (row.name.size() + 1 > name_out_cap) {
            return -1;
        }
        std::memcpy(name_out, row.name.data(), row.name.size());
        name_out[row.name.size()] = '\0';
        return 0;
    }
    return 1;
}

/* -----------------------------------------------------------------------
 * READDIR_PLUS -- fused dirent scan + batched inode reads in ONE
 * NdbTransaction.  The scan runs under execute(NoCommit); every row's
 * inode primary-key read is then queued on the same transaction and
 * resolved by a single execute(Commit, AO_IgnoreError).  AO_IgnoreError
 * lets per-operation 626 (NOT_FOUND) be reported per entry instead of
 * aborting the whole batch -- that covers the dirent/inode race where
 * an inode is deleted between the scan and the commit.
 *
 * Net effect: the classic N+1 round-trip cold-cache READDIR_PLUS
 * collapses to exactly two API->TC round-trips (NoCommit + Commit)
 * inside a single NdbTransaction.  TC partition locality is anchored
 * to the DIRENTS parent_fileid partition via the startTransaction
 * hint; inode reads span the INODES partitions of each child_fileid,
 * which NDB's TC fans out in parallel.
 * ----------------------------------------------------------------------- */

/**
 * Per-row state for the fused inode read.  One instance per dirent row
 * keeps the operation and its getValue() handles alive until after
 * execute(Commit) so the values can be packed into the caller's
 * fixed-layout inode buffer.
 */
struct rondb_readdir_plus_ino_set {
    NdbOperation *op;
    struct rondb_inode_attrs attrs;
};

/*
 * Shared READDIR_PLUS delivery tail.  Given an open transaction `tx`
 * (whose dirent scan has already executed under NoCommit) and the page
 * window rows[first, end), queue one fused inode read per dirent on the
 * SAME tx, commit with AO_IgnoreError (so a per-row 626 marks just that
 * entry's attrs unavailable instead of aborting the batch), materialise
 * each rondb_inode wire image, and deliver via cb.  Closes `tx` before
 * returning.  Used by both the name-order and the fileid-cursor
 * readdir_plus variants.
 *
 * The inode image comes from the shared rondb_get_inode_attrs /
 * rondb_pack_inode_attrs pair, so an entry carries exactly the same
 * bytes an inode_get or ns_lookup of the same fileid would produce,
 * trailers included.
 */
static int rondb_readdir_plus_deliver(
    rondb_shim_handle *state,
    NdbTransaction *tx,
    const NdbDictionary::Table *ino_tbl,
    const std::vector<rondb_readdir_row> &rows,
    size_t first, size_t end,
    rondb_readdir_plus_cb cb, void *ctx)
{
    NdbError err;

    /* Empty page -- close the txn cleanly without the inode batch. */
    if (first >= end) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 0;
    }

    /* Phase 2: queue one readTuple per dirent on INODES.  All ops are
     * queued on the SAME tx so execute(Commit) below drives a single
     * API->TC round-trip that fans out the reads across partitions. */
    std::vector<rondb_readdir_plus_ino_set> ino_ops(end - first);
    for (size_t i = first; i < end; i++) {
        rondb_readdir_plus_ino_set &s = ino_ops[i - first];

        s.op = tx->getNdbOperation(ino_tbl);
        if (s.op == nullptr) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "readdir_plus getInodeOp");
        }
        s.op->readTuple(NdbOperation::LM_CommittedRead);
        (void)rondb_equal_u64(s.op, RONDB_INO_COL_FILEID,
                              rows[i].child_fid);

        /* Shared fetch: the SAME column set every other inode read path
         * uses, v8 synth and v9 inline-stripe trailers included. */
        {
            int arc = rondb_get_inode_attrs(s.op, ino_tbl, &s.attrs);
            if (arc == -2) {
                err = tx->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err,
                                          "readdir_plus getValue");
            }
            if (arc != 0) {
                rondb_get_ndb(state)->closeTransaction(tx);
                return -1;
            }
        }
    }

    /* AO_IgnoreError: a per-op 626 (row missing) no longer aborts the
     * whole batch.  The txn-level error is only consulted as a secondary
     * signal; per-op errors are re-checked below for the valid flag. */
    if (tx->execute(NdbTransaction::Commit,
                    NdbOperation::AO_IgnoreError) == -1) {
        err = tx->getNdbError();
        /* 626 at the txn level is expected when some ops missed --
         * tolerate it and drive per-op inspection. */
        if (err.code != 626) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "readdir_plus batch exec");
        }
    }

    /* Phase 3: materialise each row into the rondb_inode wire image and
     * deliver it via the caller's callback.  Stopping early (cb returns
     * non-zero) is honoured. */
    for (size_t i = first; i < end; i++) {
        rondb_readdir_plus_ino_set &s = ino_ops[i - first];
        uint8_t inode_buf[RONDB_INODE_FIXED_SIZE];
        int inode_valid = (s.op->getNdbError().code == 626) ? 0 : 1;

        if (inode_valid) {
            /* Shared packer: complete image, trailers included, and it
             * zeroes its own trailing slack. */
            rondb_pack_inode_attrs(inode_buf, rows[i].child_fid,
                                   &s.attrs);
        }

        if (cb(rows[i].child_fid, rows[i].child_type,
               rows[i].name.data(), (uint32_t)rows[i].name.size(),
               inode_valid ? inode_buf : nullptr,
               inode_valid ? (uint32_t)RONDB_INODE_FIXED_SIZE : 0U,
               inode_valid, ctx) != 0) {
            break;
        }
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_ns_readdir_plus(void *handle,
                               uint64_t parent_fileid,
                               const char *start_after,
                               uint32_t max_entries,
                               rondb_readdir_plus_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *dir_tbl;
    const NdbDictionary::Table *ino_tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_name, *a_cfid, *a_ctype;
    NdbError err;
    std::vector<rondb_readdir_row> rows;
    int next_rc;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    dir_tbl = dict->getTable(RONDB_TBL_DIRENTS);
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    if (dir_tbl == nullptr || ino_tbl == nullptr) { return -1; }

    /* Start the txn on the DIRENTS partition for the parent fileid
     * so the scan is TC-local.  Subsequent INODES reads may land on
     * other partitions; NDB's TC fans those out in parallel inside
     * the same commit. */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = rondb_get_ndb(state)->startTransaction(
            dir_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(
            rondb_get_ndb(state)->getNdbError(),
            "readdir_plus startTx");
    }

    scan = tx->getNdbScanOperation(dir_tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "readdir_plus getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "readdir_plus readTuples");
    }

    {
        NdbScanFilter filter(scan);
        filter.begin(NdbScanFilter::AND);
        filter.eq(dir_tbl->getColumn(RONDB_DIR_COL_PARENT)->getColumnNo(),
                  (Uint64)parent_fileid);
        filter.end();
    }

    a_name  = scan->getValue(RONDB_DIR_COL_NAME, nullptr);
    a_cfid  = scan->getValue(RONDB_DIR_COL_CHILD_FID, nullptr);
    a_ctype = scan->getValue(RONDB_DIR_COL_CHILD_TYPE, nullptr);

    /* Phase 1: NoCommit scan -- drives one API->TC round-trip. */
    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "readdir_plus scan exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        uint64_t child_fid = a_cfid->u_64_value();
        uint8_t child_type = (uint8_t)a_ctype->u_8_value();
        const char *name_ptr = a_name->aRef();
        uint32_t name_len;
        rondb_readdir_row row;

        if (name_ptr == nullptr) { continue; }

        /* VARBINARY: 1-byte length prefix for <=255-byte names. */
        name_len = (uint32_t)(uint8_t)name_ptr[0];
        name_ptr += 1;
        row.child_fid = child_fid;
        row.child_type = child_type;
        row.name.assign(name_ptr, name_len);
        rows.push_back(row);
    }
    if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "readdir_plus scan nextResult");
    }
    scan->close();

    if (rows.size() > 1) {
        rondb_readdir_sort_rows(rows);
    }

    {
        size_t first = rondb_readdir_start_index(rows, start_after);
        size_t end = rondb_readdir_end_index(first, rows.size(),
                                             max_entries);
        return rondb_readdir_plus_deliver(state, tx, ino_tbl, rows,
                                          first, end, cb, ctx);
    }
}

/* -----------------------------------------------------------------------
 * READDIR_PLUS resumed by a child-fileid cursor.
 *
 * Range-scans the ordered index ix_dirents_parent_child for
 * parent_fileid == P AND child_fileid > start_after_fileid, ascending,
 * capped at max_entries -- O(log N + page) instead of the full scan +
 * sort of the name-order variant.  parent_fileid is the partition key
 * and the leading index column, so the scan is pruned to a single
 * fragment and SF_OrderBy returns rows globally ordered by child
 * fileid.  The fused inode batch then runs on a fresh transaction via
 * the shared delivery helper.
 *
 * Falls back to a full parent scan sorted by child_fileid when the
 * index is absent, which keeps the fileid-cursor semantics (stable
 * ordering, deleted-cookie safety) intact at the legacy O(N log N)
 * per-page cost.
 * ----------------------------------------------------------------------- */
int rondb_shim_ns_readdir_plus_from(void *handle,
                                    uint64_t parent_fileid,
                                    uint64_t start_after_fileid,
                                    uint32_t max_entries,
                                    rondb_readdir_plus_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *dir_tbl;
    const NdbDictionary::Table *ino_tbl;
    const NdbDictionary::Index *ix;
    NdbTransaction *tx;
    NdbError err;
    std::vector<rondb_readdir_row> rows;
    size_t first = 0;
    size_t end;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    dir_tbl = dict->getTable(RONDB_TBL_DIRENTS);
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    if (dir_tbl == nullptr || ino_tbl == nullptr) { return -1; }

    ix = rondb_resolve_index(dict, RONDB_IX_DIRENTS_PARENT_CHILD,
                             RONDB_TBL_DIRENTS);

    if (ix != nullptr) {
        /* Fast path: partition-pruned ordered-index range scan.  Runs
         * on its own transaction which is fully drained and closed
         * before the inode batch, so the page is bounded to at most
         * max_entries rows regardless of directory size. */
        NdbTransaction *stx;
        NdbIndexScanOperation *iscan;
        NdbRecAttr *a_name, *a_cfid, *a_ctype;
        int next_rc;

        {
            uint8_t pk_buf[8];
            rondb_put_hint_u64(pk_buf, parent_fileid);
            stx = rondb_get_ndb(state)->startTransaction(
                dir_tbl, (const char *)pk_buf, 8);
        }
        if (stx == nullptr) {
            return rondb_report_error(
                rondb_get_ndb(state)->getNdbError(),
                "readdir_plus_from startTx");
        }
        iscan = stx->getNdbIndexScanOperation(ix);
        if (iscan == nullptr) {
            err = stx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(stx);
            return rondb_report_error(err,
                "readdir_plus_from getIndexScanOp");
        }
        if (iscan->readTuples(NdbOperation::LM_CommittedRead,
                              NdbScanOperation::SF_OrderBy) != 0) {
            err = iscan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(stx);
            return rondb_report_error(err,
                "readdir_plus_from readTuples");
        }
        {
            Uint64 p = (Uint64)parent_fileid;
            Uint64 c = (Uint64)start_after_fileid;
            /* parent_fileid == P (equality on the leading index column
             * / partition key); child_fileid > cookie.  BoundLT means
             * the bound value is strictly LESS than the returned column
             * values, i.e. child_fileid > c. */
            if (iscan->setBound(RONDB_DIR_COL_PARENT,
                                NdbIndexScanOperation::BoundEQ,
                                &p) != 0 ||
                iscan->setBound(RONDB_DIR_COL_CHILD_FID,
                                NdbIndexScanOperation::BoundLT,
                                &c) != 0) {
                err = iscan->getNdbError();
                rondb_get_ndb(state)->closeTransaction(stx);
                return rondb_report_error(err,
                    "readdir_plus_from setBound");
            }
        }
        a_name  = iscan->getValue(RONDB_DIR_COL_NAME, nullptr);
        a_cfid  = iscan->getValue(RONDB_DIR_COL_CHILD_FID, nullptr);
        a_ctype = iscan->getValue(RONDB_DIR_COL_CHILD_TYPE, nullptr);
        if (stx->execute(NdbTransaction::NoCommit) == -1) {
            err = stx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(stx);
            return rondb_report_error(err,
                "readdir_plus_from scan exec");
        }
        while ((next_rc = iscan->nextResult(true)) == 0) {
            uint64_t child_fid = a_cfid->u_64_value();
            const char *name_ptr = a_name->aRef();
            uint32_t name_len;
            rondb_readdir_row row;

            /* Defence in depth: re-apply the strict cookie bound in
             * software so a misapplied NDB bound can never surface a
             * row at or below the cookie. */
            if (child_fid <= start_after_fileid) { continue; }
            if (name_ptr == nullptr) { continue; }
            name_len = (uint32_t)(uint8_t)name_ptr[0];
            row.child_fid = child_fid;
            row.child_type = (uint8_t)a_ctype->u_8_value();
            row.name.assign(name_ptr + 1, name_len);
            rows.push_back(row);
            if (max_entries > 0 &&
                rows.size() >= (size_t)max_entries) {
                break;
            }
        }
        if (next_rc < 0) {
            err = iscan->getNdbError();
            iscan->close();
            rondb_get_ndb(state)->closeTransaction(stx);
            return rondb_report_error(err,
                "readdir_plus_from nextResult");
        }
        iscan->close();
        rondb_get_ndb(state)->closeTransaction(stx);
        /* SF_OrderBy already returned rows in child_fileid order. */
        end = rows.size();
    } else {
        /* Fallback: ordered index unavailable.  Full parent scan, then
         * sort by child_fileid and resume strictly past the cookie. */
        int rc = rondb_readdir_scan_parent(state, parent_fileid, &rows,
                                           "readdir_plus_from fallback");
        if (rc != 0) { return rc; }

        std::sort(rows.begin(), rows.end(),
                  [](const rondb_readdir_row &a,
                     const rondb_readdir_row &b) {
                      return a.child_fid < b.child_fid;
                  });
        while (first < rows.size() &&
               rows[first].child_fid <= start_after_fileid) {
            first++;
        }
        end = rondb_readdir_end_index(first, rows.size(), max_entries);
    }

    /* Fused inode batch + delivery on a fresh transaction. */
    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "readdir_plus_from deliver startTx");
    }
    return rondb_readdir_plus_deliver(state, tx, ino_tbl, rows,
                                      first, end, cb, ctx);
}

/* -----------------------------------------------------------------------
 * Atomic LINK -- ONE NDB transaction, two round trips.
 *
 * Phase 1 (NoCommit): read the parent and the target inode rows under
 * LM_Exclusive, fetching only TYPE.  The locks make the validation and
 * the mutation one atomic step: a concurrent final unlink of the target
 * either commits before our read (626 -> NOTFOUND) or waits behind our
 * lock until we commit (the link then keeps the inode alive), and a
 * concurrent setattr cannot interleave a lost update because the target
 * is never rewritten as a whole row.  The parent is locked exclusively
 * too because the parent update below takes that lock anyway.
 *
 * Phase 2 (Commit): insertTuple dirent (PK conflict -> EXISTS),
 * interpreted target update (nlink + 1, change + 1, ctime = now) and the
 * interpreted parent update (change + 1, mtime/ctime; nlink delta 0).
 *
 * Before this shape the C wrapper read parent and target in two
 * separate committed-read transactions, bumped nlink in memory and
 * wrote the whole target row back here: a final unlink between the
 * read and the write surfaced as IO instead of NOTFOUND and a
 * concurrent setattr was lost.
 *
 * Returns 0 on success, 1 EXISTS (name collision), 2 NOTFOUND (parent
 * or target inode row missing), 3 ISDIR (target is a directory),
 * 4 NOTDIR (parent is not a directory), -2 transient NDB error,
 * -1 on any other error.  Every non-zero return leaves the store
 * unchanged.
 * ----------------------------------------------------------------------- */

int rondb_shim_ns_link(void *handle,
                       uint64_t parent_fileid, const char *name,
                       uint64_t target_fileid)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ino_tbl, *dir_tbl;
    NdbTransaction *tx;
    NdbOperation *op_parent, *op_target, *op;
    NdbRecAttr *a_ptype, *a_ttype;
    NdbError err;
    struct timespec now;
    uint8_t target_type;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;

    if (state == nullptr || name == nullptr) {
        return -1;
    }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_value, sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    dir_tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (ino_tbl == nullptr || dir_tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = rondb_get_ndb(state)->startTransaction(dir_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        err = rondb_get_ndb(state)->getNdbError();
        if (rondb_is_temporary(err)) { return -2; }
        return rondb_report_error(err, "ns_link startTx");
    }

    /* Phase 1: lock parent + target, fetch their types. */
    op_parent = tx->getNdbOperation(ino_tbl);
    if (op_parent == nullptr) { goto ns_link_err; }
    op_parent->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(op_parent, RONDB_INO_COL_FILEID, parent_fileid);
    a_ptype = op_parent->getValue(RONDB_INO_COL_TYPE, nullptr);
    if (a_ptype == nullptr) { goto ns_link_err; }

    op_target = tx->getNdbOperation(ino_tbl);
    if (op_target == nullptr) { goto ns_link_err; }
    op_target->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(op_target, RONDB_INO_COL_FILEID, target_fileid);
    a_ttype = op_target->getValue(RONDB_INO_COL_TYPE, nullptr);
    if (a_ttype == nullptr) { goto ns_link_err; }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 2; }
        if (rondb_is_temporary(err)) { return -2; }
        return rondb_report_error(err, "ns_link read");
    }
    /* Reads default to AO_IgnoreError: a missing row is reported on
     * the operation, not the transaction. */
    if (op_parent->getNdbError().code == 626 ||
        op_target->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 2;
    }
    if ((uint8_t)a_ptype->u_8_value() != (uint8_t)MDS_FTYPE_DIR) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 4;
    }
    target_type = (uint8_t)a_ttype->u_8_value();
    if (target_type == (uint8_t)MDS_FTYPE_DIR) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 3;
    }

    /* Phase 2a: insert dirent (PK conflict = EXISTS). */
    op = tx->getNdbOperation(dir_tbl);
    if (op == nullptr) { goto ns_link_err; }
    op->insertTuple();
    (void)rondb_equal_u64(op, RONDB_DIR_COL_PARENT, parent_fileid);
    op->equal(RONDB_DIR_COL_NAME, (const char *)name_value, name_value_len);
    (void)rondb_set_value_u64(op, RONDB_DIR_COL_CHILD_FID, target_fileid);
    op->setValue(RONDB_DIR_COL_CHILD_TYPE, (Uint32)target_type);

    /* Phase 2b: interpreted target update -- nlink + 1, change + 1 and
     * ctime at the data node; no other column is touched.  POSIX
     * link(2) updates ctime only, never mtime. */
    op = tx->getNdbOperation(ino_tbl);
    if (op == nullptr) { goto ns_link_err; }
    op->interpretedUpdateTuple();
    (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, target_fileid);
    op->incValue(RONDB_INO_COL_NLINK, (Uint32)1);
    op->incValue(RONDB_INO_COL_CHANGE, (Uint64)1);
    clock_gettime(CLOCK_REALTIME, &now);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_CTIME_SEC,
                              (uint64_t)now.tv_sec);
    op->setValue(RONDB_INO_COL_CTIME_NSEC, (Uint32)now.tv_nsec);

    /* Phase 2c: interpreted parent update (change ctr + timestamps;
     * hard links don't affect parent nlink, so delta=0). */
    if (rondb_interpreted_parent_update(tx, ino_tbl, parent_fileid,
                                        0 /* nlink_delta */) != 0) {
        goto ns_link_err;
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::ConstraintViolation) {
            return 1; /* EXISTS */
        }
        if (err.code == 626) { return 2; }
        if (rondb_is_temporary(err)) { return -2; }
        return rondb_report_error(err, "ns_link commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;

ns_link_err:
    err = tx->getNdbError();
    rondb_get_ndb(state)->closeTransaction(tx);
    if (rondb_is_temporary(err)) { return -2; }
    return rondb_report_error(err, "ns_link op");
}

/* -----------------------------------------------------------------------
 * Atomic nlink_adjust (single-row, single-transaction)
 * ----------------------------------------------------------------------- */

int rondb_shim_ns_nlink_adjust(void *handle, uint64_t fileid, int32_t delta)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbOperation *upd;
    struct rondb_inode_attrs ia;
    NdbError err;
    struct mds_inode ino;
    uint32_t shard;
    uint8_t buf[RONDB_INODE_FIXED_SIZE];

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_INODES);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "ns_nlink_adjust startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ns_nlink_adjust getReadOp");
    }

    op->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, fileid);
    /* Shared fetch -- same column set and trailers as every other
     * inode read path (see rondb_get_inode_attrs). */
    {
        int arc = rondb_get_inode_attrs(op, tbl, &ia);
        if (arc == -2) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err,
                                      "ns_nlink_adjust getValue");
        }
        if (arc != 0) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "ns_nlink_adjust read");
    }

    rondb_pack_inode_attrs(buf, fileid, &ia);

    if (rondb_inode_deserialize(buf, sizeof(buf), &ino, &shard) != 0) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }

    if (delta > 0) {
        uint32_t inc = (uint32_t)delta;

        if (inc > UINT32_MAX - ino.nlink) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
        ino.nlink += inc;
    } else if (delta < 0) {
        uint32_t dec = (uint32_t)(-(int64_t)delta);

        if (dec <= ino.nlink) {
            ino.nlink -= dec;
        } else {
            ino.nlink = 0;
        }
    } else {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 0;
    }

    /* Strict monotonicity: every mutation of this inode advertised
     * via FATTR4_CHANGE must bump `change`.  Without this, nlink
     * adjustments (hardlink create / remove) would leave `change`
     * untouched even though POSIX stat would show a different
     * nlink -- breaking the contract we make to clients via
     * FATTR4_CHANGE_ATTR_TYPE = MONOTONIC_INCR.
     *
     * POSIX requires `ctime` to update on link/unlink; do so now
     * so the client sees a coherent (change, ctime) pair. */
    {
        struct timespec now;
        clock_gettime(CLOCK_REALTIME, &now);
        ino.change += 1;
        ino.ctime = now;
    }

    upd = tx->getNdbOperation(tbl);
    if (upd == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ns_nlink_adjust getUpdateOp");
    }

    upd->updateTuple();
    (void)rondb_equal_u64(upd, RONDB_INO_COL_FILEID, fileid);
    rondb_set_inode_values(upd, &ino, shard);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ns_nlink_adjust commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Stripe map CRUD (header + entries child table)
 *
 * mds_stripe_maps: header row (fileid PK, stripe_count, stripe_unit,
 *                  mirror_count).  Partition key = fileid.
 * mds_stripe_entries: child rows (fileid PK + ordinal PK, ds_id,
 *                     nfs_fh_len, nfs_fh).  Partition key = fileid.
 *
 * Both tables share the same partition key (fileid) so all stripe
 * operations for one file hit a single data node partition.
 *
 * stripe_get: PK read on header + batched PK reads on entries by
 *             (fileid, ordinal=0..stripe_count-1), all in one NDB txn.
 * stripe_put: write header + insert N entries in one NDB transaction.
 * stripe_del: delete header + PK-delete stripe_entries by ordinal.
 * ----------------------------------------------------------------------- */

int rondb_shim_stripe_get(void *handle, uint64_t fileid,
                          uint32_t *stripe_count, uint64_t *stripe_unit,
                          uint32_t *mirror_count,
                          uint8_t *entries_buf, uint32_t entries_buflen,
                          uint32_t *entries_outlen)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *hdr_tbl, *ent_tbl;
    NdbTransaction *tx;
    NdbOperation *hdr_op;
    NdbRecAttr *a_sc, *a_su, *a_su_hi, *a_mc;
    NdbError err;
    uint32_t sc_val, n_entries;
    uint32_t required_buf;

    if (state == nullptr || stripe_count == nullptr ||
        stripe_unit == nullptr || mirror_count == nullptr ||
        entries_buf == nullptr || entries_outlen == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    hdr_tbl = dict->getTable(RONDB_TBL_STRIPE_MAPS);
    ent_tbl = dict->getTable(RONDB_TBL_STRIPE_ENTRIES);
    if (hdr_tbl == nullptr || ent_tbl == nullptr) { return -1; }

    /* TC locality hint: fileid partition. */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(hdr_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "stripe_get startTx");
    }

    /* 1. PK read on stripe_maps header. */
    hdr_op = tx->getNdbOperation(hdr_tbl);
    if (hdr_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "stripe_get hdr readOp");
    }
    hdr_op->readTuple(NdbOperation::LM_CommittedRead);
    (void)rondb_equal_u64(hdr_op, RONDB_SM_COL_FILEID, fileid);
    a_sc = hdr_op->getValue(RONDB_SM_COL_STRIPE_CNT, nullptr);
    a_su = hdr_op->getValue(RONDB_SM_COL_STRIPE_UNIT, nullptr);
    a_su_hi = rondb_sm_get_unit_hi(hdr_op, hdr_tbl);
    a_mc = hdr_op->getValue(RONDB_SM_COL_MIRROR_CNT, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "stripe_get hdr exec");
    }

    /* Check per-op error: NDB execute succeeds even if the row
     * doesn't exist; we must check the operation's NdbError. */
    {
        NdbError op_err = hdr_op->getNdbError();
        if (op_err.code == 626 ||
            op_err.classification == NdbError::NoDataFound) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1; /* NOTFOUND */
        }
    }

    sc_val = a_sc->u_32_value();
    *stripe_count = sc_val;
    if (rondb_sm_read_unit(a_su, a_su_hi, stripe_unit) != 0) {
        std::fprintf(stderr,
            "ERROR: stripe map of fileid %llu carries a zero stripe unit; "
            "refusing the corrupt header\n", (unsigned long long)fileid);
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }
    *mirror_count = a_mc->u_32_value();

    if (sc_val == 0) {
        /* No entries to read. */
        *entries_outlen = 0;
        rondb_get_ndb(state)->closeTransaction(tx);
        return 0;
    }

    required_buf = sc_val * RONDB_STRIPE_ENTRY_SIZE;
    if (entries_buflen < required_buf) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1; /* buffer too small */
    }

    /* 2. Batched PK reads on mds_stripe_entries by (fileid, ordinal).
     *
     * mds_stripe_entries has composite PK (fileid, ordinal) with fileid
     * as the partition key (see rondb_define_stripe_entries_table).
     * Issue sc_val PK reads in the same NDB transaction; they are all
     * local to the fileid partition (same TC we already picked), so a
     * single tx->execute(Commit) round-trip fetches every entry.
     *
     * This replaces a full NdbScanOperation on mds_stripe_entries,
     * which cost ~25 ms per call on even small clusters because the
     * scan walked every row on every data node before applying the
     * server-side fileid filter.  Batched PK reads finish in ~1 ms and
     * match the pattern used by rondb_shim_stripe_get_and_layout_grant
     * on the fused-layout path. */
    {
        struct pk_read_attrs {
            NdbRecAttr *a_dsid;
            NdbRecAttr *a_fhlen;
            NdbRecAttr *a_fh;
            NdbOperation *rd_op;
        };
        std::vector<pk_read_attrs> rd_attrs(sc_val);

        for (uint32_t i = 0; i < sc_val; i++) {
            NdbOperation *rd = tx->getNdbOperation(ent_tbl);
            if (rd == nullptr) {
                err = tx->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "stripe_get entry readOp");
            }
            rd->readTuple(NdbOperation::LM_CommittedRead);
            (void)rondb_equal_u64(rd, RONDB_SE_COL_FILEID, fileid);
            rd->equal(RONDB_SE_COL_ORDINAL, (Uint32)i);
            rd_attrs[i].a_dsid  = rd->getValue(RONDB_SE_COL_DS_ID, nullptr);
            rd_attrs[i].a_fhlen = rd->getValue(RONDB_SE_COL_NFS_FH_LEN, nullptr);
            rd_attrs[i].a_fh    = rd->getValue(RONDB_SE_COL_NFS_FH, nullptr);
            rd_attrs[i].rd_op   = rd;
        }

        /* Single commit round-trip for all sc_val PK reads. */
        if (tx->execute(NdbTransaction::Commit) == -1) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "stripe_get entries exec");
        }

        /* Entries are written in ordinal order by stripe_put, so results
         * come back in the same order we issued them.  Missing entries
         * (per-op 626) are skipped -- matches the fused-path behaviour. */
        n_entries = 0;
        for (uint32_t i = 0; i < sc_val; i++) {
            NdbError op_err = rd_attrs[i].rd_op->getNdbError();
            if (op_err.code == 626 ||
                op_err.classification == NdbError::NoDataFound) {
                continue;
            }

            struct mds_ds_map_entry me;
            uint32_t fh_len_val = rd_attrs[i].a_fhlen->u_32_value();
            if (fh_len_val > MDS_NFS_FH_MAX) {
                fh_len_val = MDS_NFS_FH_MAX;
            }

            me.ds_id = rd_attrs[i].a_dsid->u_32_value();
            me.nfs_fh_len = fh_len_val;
            std::memset(me.nfs_fh, 0, MDS_NFS_FH_MAX);

            /* VARBINARY(128): 1-byte length prefix + data. */
            const char *fh_ptr = rd_attrs[i].a_fh->aRef();
            if (fh_ptr != nullptr && fh_len_val > 0) {
                uint32_t vb_len = (uint32_t)(uint8_t)fh_ptr[0];
                if (vb_len > MDS_NFS_FH_MAX) {
                    vb_len = MDS_NFS_FH_MAX;
                }
                std::memcpy(me.nfs_fh, fh_ptr + 1, vb_len);
            }

            uint8_t *dst = entries_buf + (n_entries * RONDB_STRIPE_ENTRY_SIZE);
            if (rondb_stripe_entry_serialize(&me, dst,
                                            RONDB_STRIPE_ENTRY_SIZE) < 0) {
                rondb_get_ndb(state)->closeTransaction(tx);
                return -1;
            }
            n_entries++;
        }

        *entries_outlen = n_entries * RONDB_STRIPE_ENTRY_SIZE;
        rondb_get_ndb(state)->closeTransaction(tx);
    }

    return 0;
}

int rondb_shim_stripe_put(void *handle, uint64_t fileid,
                          uint32_t stripe_count, uint64_t stripe_unit,
                          uint32_t mirror_count,
                          const uint8_t *entries_buf, uint32_t entries_len)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *hdr_tbl, *ent_tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr || (stripe_count > 0 && entries_buf == nullptr)) {
        return -1;
    }
    if (stripe_count > 0 &&
        entries_len < stripe_count * RONDB_STRIPE_ENTRY_SIZE) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    hdr_tbl = dict->getTable(RONDB_TBL_STRIPE_MAPS);
    ent_tbl = dict->getTable(RONDB_TBL_STRIPE_ENTRIES);
    if (hdr_tbl == nullptr || ent_tbl == nullptr) { return -1; }

    /* TC locality: fileid partition. */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(hdr_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "stripe_put startTx");
    }

    /* 1. Write header (writeTuple = upsert). */
    op = tx->getNdbOperation(hdr_tbl);
    if (op == nullptr) { goto stripe_put_err; }
    op->writeTuple();
    (void)rondb_equal_u64(op, RONDB_SM_COL_FILEID, fileid);
    op->setValue(RONDB_SM_COL_STRIPE_CNT, stripe_count);
    if (rondb_sm_set_unit(op, hdr_tbl, stripe_unit) != 0) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }
    op->setValue(RONDB_SM_COL_MIRROR_CNT, mirror_count);

    /* 2. Insert entry rows. */
    for (uint32_t i = 0; i < stripe_count; i++) {
        const uint8_t *src = entries_buf + (i * RONDB_STRIPE_ENTRY_SIZE);
        struct mds_ds_map_entry me;
        uint8_t fh_encoded[MDS_NFS_FH_MAX + 2];
        uint32_t fh_encoded_len = 0;

        if (rondb_stripe_entry_deserialize(src, RONDB_STRIPE_ENTRY_SIZE,
                                           &me) != 0) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }

        /* Encode nfs_fh as VARBINARY(128): 1-byte length prefix. */
        if (rondb_encode_varbinary_value(me.nfs_fh, me.nfs_fh_len, 1U,
                                         fh_encoded, sizeof(fh_encoded),
                                         &fh_encoded_len) != 0) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }

        op = tx->getNdbOperation(ent_tbl);
        if (op == nullptr) { goto stripe_put_err; }
        op->writeTuple();
        (void)rondb_equal_u64(op, RONDB_SE_COL_FILEID, fileid);
        op->equal(RONDB_SE_COL_ORDINAL, i);
        op->setValue(RONDB_SE_COL_DS_ID, me.ds_id);
        op->setValue(RONDB_SE_COL_NFS_FH_LEN, me.nfs_fh_len);
        op->setValue(RONDB_SE_COL_NFS_FH,
                     (const char *)fh_encoded,
                     fh_encoded_len);
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (rondb_is_temporary(err)) {
            return -2; /* Retryable -- caller should retry */
        }
        return rondb_report_error(err, "stripe_put commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;

stripe_put_err:
    err = tx->getNdbError();
    rondb_get_ndb(state)->closeTransaction(tx);
    if (rondb_is_temporary(err)) {
        return -2;
    }
    return rondb_report_error(err, "stripe_put op");
}

/*
 * Read mds_stripe_maps.stripe_count for fileid inside an open txn.
 * Returns 0 when the header row is absent (not an error).
 */
static int rondb_txn_read_stripe_entry_count(NdbTransaction *tx,
                                             const NdbDictionary::Table *hdr_tbl,
                                             uint64_t fileid,
                                             uint32_t *stripe_count_out,
                                             NdbError *err_out)
{
    NdbOperation *hdr_op;
    NdbRecAttr *a_sc;
    NdbError err;

    if (stripe_count_out == nullptr) {
        return -1;
    }
    *stripe_count_out = 0;

    hdr_op = tx->getNdbOperation(hdr_tbl);
    if (hdr_op == nullptr) {
        if (err_out != nullptr) {
            *err_out = tx->getNdbError();
        }
        return -1;
    }
    hdr_op->readTuple(NdbOperation::LM_CommittedRead);
    (void)rondb_equal_u64(hdr_op, RONDB_SM_COL_FILEID, fileid);
    a_sc = hdr_op->getValue(RONDB_SM_COL_STRIPE_CNT, nullptr);
    if (a_sc == nullptr) {
        return -1;
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        if (err_out != nullptr) {
            *err_out = err;
        }
        if (rondb_is_temporary(err)) {
            return -2;
        }
        return -1;
    }

    err = hdr_op->getNdbError();
    if (err.code == 626 ||
        err.classification == NdbError::NoDataFound) {
        return 0;
    }
    if (err.code != 0) {
        if (err_out != nullptr) {
            *err_out = err;
        }
        if (rondb_is_temporary(err)) {
            return -2;
        }
        return -1;
    }

    *stripe_count_out = a_sc->u_32_value();
    return 0;
}

/*
 * Queue PK deletes for mds_stripe_maps + mds_stripe_entries rows.
 * Caller commits the transaction.
 *
 * stripe_count is the caller's snapshot of the geometry; the rows it
 * names may already be gone (a stripe map dropped concurrently, or a
 * caller counting stripes a file never had).  Each delete therefore
 * carries AO_IgnoreError: an absent row is a no-op for that operation
 * only -- the post-condition "no stripe rows for fileid" holds either
 * way -- instead of NDB 626 aborting the whole transaction, which for
 * ns_remove used to be misreported as an idempotent success with the
 * name still in place.
 */
static int rondb_txn_append_stripe_pk_deletes(NdbTransaction *tx,
                                              const NdbDictionary::Table *hdr_tbl,
                                              const NdbDictionary::Table *ent_tbl,
                                              uint64_t fileid,
                                              uint32_t stripe_count)
{
    NdbOperation *op;
    uint32_t capped = stripe_count;

    if (stripe_count == 0) {
        return 0;
    }
    if (capped > (uint32_t)MDS_MAX_STRIPES) {
        capped = (uint32_t)MDS_MAX_STRIPES;
    }

    op = tx->getNdbOperation(hdr_tbl);
    if (op == nullptr) {
        return -1;
    }
    if (op->deleteTuple() != 0 ||
        rondb_equal_u64(op, RONDB_SM_COL_FILEID, fileid) != 0 ||
        op->setAbortOption(NdbOperation::AO_IgnoreError) != 0) {
        return -1;
    }

    for (uint32_t i = 0; i < capped; i++) {
        op = tx->getNdbOperation(ent_tbl);
        if (op == nullptr) {
            return -1;
        }
        if (op->deleteTuple() != 0 ||
            rondb_equal_u64(op, RONDB_SE_COL_FILEID, fileid) != 0 ||
            op->equal(RONDB_SE_COL_ORDINAL, (Uint32)i) != 0 ||
            op->setAbortOption(NdbOperation::AO_IgnoreError) != 0) {
            return -1;
        }
    }
    return 0;
}

/*
 * stripe_del -- delete stripe_maps header + stripe_entries rows for fileid.
 *
 * Uses batched PK deletes on (fileid, ordinal) instead of an exclusive
 * NdbScanOperation, which deadlocked under concurrent mdtest mass-delete.
 * Transient NDB errors return -2 for the C-wrapper retry loop.
 */
int rondb_shim_stripe_del(void *handle, uint64_t fileid,
                          uint32_t max_entries)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *hdr_tbl, *ent_tbl;
    NdbTransaction *tx;
    NdbError err;
    uint32_t stripe_count = max_entries;
    int rc;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    hdr_tbl = dict->getTable(RONDB_TBL_STRIPE_MAPS);
    ent_tbl = dict->getTable(RONDB_TBL_STRIPE_ENTRIES);
    if (hdr_tbl == nullptr || ent_tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(hdr_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "stripe_del startTx");
    }

    if (stripe_count == 0) {
        rc = rondb_txn_read_stripe_entry_count(tx, hdr_tbl, fileid,
                                               &stripe_count, &err);
        if (rc == -2) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -2;
        }
        if (rc != 0) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "stripe_del hdr read");
        }
        if (stripe_count == 0) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 0;
        }
    }

    if (rondb_txn_append_stripe_pk_deletes(tx, hdr_tbl, ent_tbl,
                                           fileid, stripe_count) != 0) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "stripe_del delOp");
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626 ||
            err.classification == NdbError::NoDataFound) {
            return 0;
        }
        if (rondb_is_temporary(err)) {
            return -2;
        }
        return rondb_report_error(err, "stripe_del commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 2: Fused stripe_get + layout_grant (single NDB transaction)
 *
 * Reads stripe_maps header + entries, then writes layout_state +
 * layout_by_client + layout_by_file + ds_layout_idx -- all in one NDB
 * transaction.  Saves 1 NDB round-trip vs separate calls.
 *
 * Returns: 0 = success, 1 = stripe NOTFOUND, -1 = error.
 * ----------------------------------------------------------------------- */

int rondb_shim_stripe_get_and_layout_grant(
    void *handle, uint64_t fileid,
    uint32_t *stripe_count, uint64_t *stripe_unit, uint32_t *mirror_count,
    uint8_t *entries_buf, uint32_t entries_buflen, uint32_t *entries_outlen,
    const uint8_t stateid_other[12],
    uint64_t clientid, uint32_t iomode, uint64_t offset, uint64_t length,
    uint32_t seqid, uint32_t mds_id)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *hdr_tbl, *ent_tbl;
    const NdbDictionary::Table *ls_tbl, *lbc_tbl, *lbf_tbl;
    NdbTransaction *tx;
    NdbOperation *hdr_op, *op;
    NdbRecAttr *a_sc, *a_su, *a_su_hi, *a_mc;
    NdbError err;
    uint32_t sc_val, n_entries;
    uint8_t sid_enc[14];
    uint32_t sid_enc_len = 0;

    if (state == nullptr || stripe_count == nullptr ||
        stripe_unit == nullptr || mirror_count == nullptr ||
        entries_buf == nullptr || entries_outlen == nullptr ||
        stateid_other == nullptr) {
        return -1;
    }
    if (rondb_encode_varbinary_value(stateid_other, 12, 1U,
                                     sid_enc, sizeof(sid_enc),
                                     &sid_enc_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    hdr_tbl = dict->getTable(RONDB_TBL_STRIPE_MAPS);
    ent_tbl = dict->getTable(RONDB_TBL_STRIPE_ENTRIES);
    ls_tbl  = dict->getTable(RONDB_TBL_LAYOUT_STATE);
    lbf_tbl = dict->getTable(RONDB_TBL_LAYOUT_BY_FILE);
    lbc_tbl = nullptr; /* v6: mds_layout_by_client is gone. */
    (void)lbc_tbl;
    /* ds_layout_idx not used in fused path (written separately). */
    if (hdr_tbl == nullptr || ent_tbl == nullptr ||
        ls_tbl == nullptr || lbf_tbl == nullptr) {
        std::fprintf(stderr,
            "ERROR: fused_lg missing table(s):"
            " stripe_maps=%d stripe_entries=%d"
            " layout_state=%d layout_by_file=%d\n",
            hdr_tbl != nullptr, ent_tbl != nullptr,
            ls_tbl != nullptr, lbf_tbl != nullptr);
        return -1;
    }

    /* TC locality hint on fileid partition. */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(
            hdr_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        err = rondb_get_ndb(state)->getNdbError();
        if (rondb_is_temporary(err)) { return -2; }
        return rondb_report_error(err, "fused_lg startTx");
    }

    /* Step 1: PK read stripe header (NoCommit). */
    hdr_op = tx->getNdbOperation(hdr_tbl);
    if (hdr_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (rondb_is_temporary(err)) { return -2; }
        return rondb_report_error(err, "fused_lg hdr readOp");
    }
    hdr_op->readTuple(NdbOperation::LM_CommittedRead);
    (void)rondb_equal_u64(hdr_op, RONDB_SM_COL_FILEID, fileid);
    a_sc = hdr_op->getValue(RONDB_SM_COL_STRIPE_CNT, nullptr);
    a_su = hdr_op->getValue(RONDB_SM_COL_STRIPE_UNIT, nullptr);
    a_su_hi = rondb_sm_get_unit_hi(hdr_op, hdr_tbl);
    a_mc = hdr_op->getValue(RONDB_SM_COL_MIRROR_CNT, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (rondb_is_temporary(err)) { return -2; }
        return rondb_report_error(err, "fused_lg hdr exec");
    }

    /* Check per-op error for NOTFOUND. */
    {
        NdbError op_err = hdr_op->getNdbError();
        if (op_err.code == 626 ||
            op_err.classification == NdbError::NoDataFound) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1; /* NOTFOUND -- caller does placement */
        }
    }

    sc_val = a_sc->u_32_value();
    *stripe_count = sc_val;
    if (rondb_sm_read_unit(a_su, a_su_hi, stripe_unit) != 0) {
        std::fprintf(stderr,
            "ERROR: stripe map of fileid %llu carries a zero stripe unit; "
            "refusing the corrupt header\n", (unsigned long long)fileid);
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }
    *mirror_count = a_mc->u_32_value();

    if (sc_val == 0) {
        *entries_outlen = 0;
        rondb_get_ndb(state)->closeTransaction(tx);
        return 0;
    }

    {
        uint32_t required_buf = sc_val * RONDB_STRIPE_ENTRY_SIZE;
        if (entries_buflen < required_buf) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
    }

    /* Step 2: Batch PK reads for stripe entries by (fileid, ordinal).
     * We know ordinals are 0..stripe_count-1 from the header.
     * PK reads (unlike scans) can be mixed with subsequent writes
     * in the same NDB transaction commit. */
    {
        struct pk_read_attrs {
            NdbRecAttr *a_dsid;
            NdbRecAttr *a_fhlen;
            NdbRecAttr *a_fh;
            NdbOperation *rd_op;
        };
        std::vector<pk_read_attrs> rd_attrs(sc_val);

        for (uint32_t i = 0; i < sc_val; i++) {
            NdbOperation *rd = tx->getNdbOperation(ent_tbl);
            if (rd == nullptr) { goto fused_lg_err; }
            rd->readTuple(NdbOperation::LM_CommittedRead);
            (void)rondb_equal_u64(rd, RONDB_SE_COL_FILEID, fileid);
            rd->equal(RONDB_SE_COL_ORDINAL, (Uint32)i);
            rd_attrs[i].a_dsid  = rd->getValue(RONDB_SE_COL_DS_ID, nullptr);
            rd_attrs[i].a_fhlen = rd->getValue(RONDB_SE_COL_NFS_FH_LEN, nullptr);
            rd_attrs[i].a_fh    = rd->getValue(RONDB_SE_COL_NFS_FH, nullptr);
            rd_attrs[i].rd_op   = rd;
        }

        /* Step 3: Append layout_state + indexes to the SAME batch,
         * then commit everything in one network round-trip. */

        /* 3a. layout_state row. v6 PK = (fileid, stateid_other). */
        op = tx->getNdbOperation(ls_tbl);
        if (op == nullptr) { goto fused_lg_err; }
        op->writeTuple();
        (void)rondb_equal_u64(op, RONDB_LS_COL_FILEID, fileid);
        op->equal(RONDB_LS_COL_STATEID,
                  (const char *)sid_enc, sid_enc_len);
        (void)rondb_set_value_u64(op, RONDB_LS_COL_CLIENTID, clientid);
        op->setValue(RONDB_LS_COL_IOMODE, iomode);
        (void)rondb_set_value_u64(op, RONDB_LS_COL_OFFSET, offset);
        (void)rondb_set_value_u64(op, RONDB_LS_COL_LENGTH, length);
        op->setValue(RONDB_LS_COL_SEQID, seqid);
        if (ls_tbl->getColumn(RONDB_LS_COL_GRANT_MDS) != nullptr) {
            op->setValue(RONDB_LS_COL_GRANT_MDS, (Uint32)mds_id);
            (void)rondb_set_value_u64(op, RONDB_LS_COL_GRANT_EPOCH, (Uint64)0);
        }

        /* 3b. layout_by_file row -- required by
         *     mds_coord_layout_iter_file for byte-range
         *     CB_LAYOUTRECALL conflict detection (Mark's bug:
         *     bugs from mark/mds_byte_range_layoutrecall.md).
         *
         *     The previous version skipped this index write in the
         *     fused path on the assumption that a fallback
         *     layout_state_put would persist it.  In reality the
         *     fused path returns success directly (compound_layout.c
         *     calls catalogue_rondb_layoutget_fused, observes
         *     MDS_OK, and goes straight to fill_layoutget_result),
         *     so layout_by_file was never written for any grant
         *     that hit the fused fast path.  That left the
         *     byte-range recall scanner unable to see existing
         *     holders and silently suppressed every conflict
         *     CB_LAYOUTRECALL.
         *
         *     Adding the write here keeps the fused fast path
         *     atomic (one Commit) and matches the row set produced
         *     by the non-fused rondb_shim_layout_state_put. */
        op = tx->getNdbOperation(lbf_tbl);
        if (op == nullptr) { goto fused_lg_err; }
        op->writeTuple();
        (void)rondb_equal_u64(op, RONDB_LBF_COL_FILEID, fileid);
        op->equal(RONDB_LBF_COL_STATEID,
                  (const char *)sid_enc, sid_enc_len);

        /* 3c. ds_layout_idx is keyed on per-stripe ds_id which is
         *     not known until the entry PK reads above commit.
         *     The DS-failure recall path already tolerates a
         *     missing ds_layout_idx row by falling through to a
         *     full file scan, so leaving it written by the
         *     non-fused path (or a follow-up post-commit insert)
         *     is the conservative choice for now.  Tracked in
         *     docs/pending.md. */

        /* Commit: header PK read + entry PK reads + layout writes
         * all in ONE network round-trip (2 NDB executes total:
         * 1 NoCommit for header, 1 Commit for entries+writes). */
        if (tx->execute(NdbTransaction::Commit) == -1) {
            err = tx->getNdbError();
            bool is_transient = rondb_is_temporary(err);
            /* Diagnostic: check per-op errors when tx error is 0.
             * Skipped for transient commit errors (lock contention
             * under multi-MDS stress used to spam ~4k lines per run
             * in the 3-MDS lab); the caller retries on -2. */
            if (err.code == 0 && !is_transient) {
                for (uint32_t di = 0; di < sc_val; di++) {
                    NdbError oerr = rd_attrs[di].rd_op->getNdbError();
                    if (oerr.code != 0) {
                        std::fprintf(stderr,
                            "DIAG: fused_lg entry[%u] op err: "
                            "code=%d msg=%s\n",
                            di, oerr.code,
                            oerr.message ? oerr.message : "?");
                    }
                }
            }
            rondb_get_ndb(state)->closeTransaction(tx);
            if (is_transient) { return -2; }
            return rondb_report_error(err, "fused_lg commit");
        }

        /* Extract entry data from committed PK reads. */
        n_entries = 0;
        for (uint32_t i = 0; i < sc_val; i++) {
            NdbError op_err = rd_attrs[i].rd_op->getNdbError();
            if (op_err.code == 626) { continue; } /* entry missing */

            uint32_t ds_id_val  = rd_attrs[i].a_dsid->u_32_value();
            uint32_t fh_len_val = rd_attrs[i].a_fhlen->u_32_value();
            if (fh_len_val > MDS_NFS_FH_MAX) { fh_len_val = MDS_NFS_FH_MAX; }

            struct mds_ds_map_entry me;
            me.ds_id = ds_id_val;
            me.nfs_fh_len = fh_len_val;
            std::memset(me.nfs_fh, 0, MDS_NFS_FH_MAX);
            const char *fh_ptr = rd_attrs[i].a_fh->aRef();
            if (fh_ptr != nullptr && fh_len_val > 0) {
                uint32_t vb_len = (uint32_t)(uint8_t)fh_ptr[0];
                if (vb_len > MDS_NFS_FH_MAX) { vb_len = MDS_NFS_FH_MAX; }
                std::memcpy(me.nfs_fh, fh_ptr + 1, vb_len);
            }

            uint8_t *dst = entries_buf + (n_entries * RONDB_STRIPE_ENTRY_SIZE);
            if (rondb_stripe_entry_serialize(&me, dst,
                                            RONDB_STRIPE_ENTRY_SIZE) < 0) {
                rondb_get_ndb(state)->closeTransaction(tx);
                return -1;
            }

            /* Also write ds_layout_idx for this DS (already committed
             * via the PK write batch above -- we pre-add them before
             * knowing which entries exist, using the header count). */
            n_entries++;
        }
        *entries_outlen = n_entries * RONDB_STRIPE_ENTRY_SIZE;

        rondb_get_ndb(state)->closeTransaction(tx);
        return 0;
    }

fused_lg_err:
    err = tx->getNdbError();
    rondb_get_ndb(state)->closeTransaction(tx);
    if (rondb_is_temporary(err)) { return -2; }
    return rondb_report_error(err, "fused_lg op");
}

/* -----------------------------------------------------------------------
 * Extended attribute CRUD (composite PK: fileid + attr_name)
 *
 * mds_xattrs: fileid(PK, partition key) + attr_name(VARBINARY 255, PK)
 *             + value(LONGVARBINARY 64K).
 * attr_name uses 1-byte VARBINARY prefix; value uses 2-byte LONGVARBINARY.
 * ----------------------------------------------------------------------- */

int rondb_shim_xattr_get(void *handle, uint64_t fileid,
                         const char *name,
                         uint8_t *val_buf, uint32_t val_buflen,
                         uint32_t *val_outlen)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbBlob *blob_handle;
    NdbError err;
    uint8_t name_enc[MDS_XATTR_NAME_MAX + 2];
    uint32_t name_enc_len = 0;

    if (state == nullptr || name == nullptr || val_outlen == nullptr) {
        return -1;
    }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_enc, sizeof(name_enc),
                                      &name_enc_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_XATTRS);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "xattr_get startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_get readOp");
    }
    op->readTuple(NdbOperation::LM_CommittedRead);
    (void)rondb_equal_u64(op, RONDB_XA_COL_FILEID, fileid);
    op->equal(RONDB_XA_COL_ATTR_NAME,
              (const char *)name_enc, name_enc_len);

    /* Blob column: get handle before execute. */
    blob_handle = op->getBlobHandle(RONDB_XA_COL_VALUE);
    if (blob_handle == nullptr) {
        err = op->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_get getBlobHandle");
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "xattr_get exec");
    }

    {
        NdbError op_err = op->getNdbError();
        if (op_err.code == 626 ||
            op_err.classification == NdbError::NoDataFound) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1;
        }
    }

    /* Read blob length, then data. */
    {
        Uint64 blob_len = 0;
        int null_flag = -1;

        if (blob_handle->getNull(null_flag) != 0 || null_flag == 1) {
            *val_outlen = 0;
            rondb_get_ndb(state)->closeTransaction(tx);
            return 0;
        }
        if (blob_handle->getLength(blob_len) != 0) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
        *val_outlen = (uint32_t)blob_len;
        if (val_buf != nullptr && blob_len > 0) {
            Uint32 to_read = (blob_len > val_buflen) ? val_buflen
                                                     : (Uint32)blob_len;
            if (blob_handle->readData(val_buf, to_read) != 0) {
                rondb_get_ndb(state)->closeTransaction(tx);
                return -1;
            }
            /* Report only the bytes actually copied: callers (e.g.
             * READLINK via inline_get) NUL-terminate / memcpy using
             * *val_outlen, so reporting the full blob length for a
             * short buffer would write past the caller's buffer.  No
             * caller implements a grow-and-retry loop on this length.
             * (val_buf == NULL keeps full-length size-query semantics.) */
            *val_outlen = to_read;
        }
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_xattr_put(void *handle, uint64_t fileid,
                         const char *name,
                         const uint8_t *val, uint32_t val_len)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbBlob *blob_handle;
    NdbError err;
    uint8_t name_enc[MDS_XATTR_NAME_MAX + 2];
    uint32_t name_enc_len = 0;

    if (state == nullptr || name == nullptr ||
        (val_len > 0 && val == nullptr) ||
        val_len > MDS_XATTR_VAL_MAX) {
        return -1;
    }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_enc, sizeof(name_enc),
                                      &name_enc_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_XATTRS);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "xattr_put startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_put writeOp");
    }
    op->writeTuple();
    (void)rondb_equal_u64(op, RONDB_XA_COL_FILEID, fileid);
    op->equal(RONDB_XA_COL_ATTR_NAME,
              (const char *)name_enc, name_enc_len);

    /* Blob column: write via blob handle. */
    blob_handle = op->getBlobHandle(RONDB_XA_COL_VALUE);
    if (blob_handle == nullptr) {
        err = op->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_put getBlobHandle");
    }
    if (val_len > 0) {
        if (blob_handle->setValue(val, val_len) != 0) {
            err = blob_handle->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "xattr_put setValue");
        }
    } else {
        if (blob_handle->setValue(nullptr, 0) != 0) {
            err = blob_handle->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "xattr_put setValueNull");
        }
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_put commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/*
 * Insert-if-absent of an xattr row guarded by the owning inode, in ONE
 * NDB transaction hinted to the inode's partition (both tables are
 * partitioned by fileid):
 *
 *   1. readTuple(LM_Read) of the inode row, fetching inode_type and
 *      flags; execute(NoCommit).  626 -> verdict 2 (nothing written).
 *      The shared lock is held to the commit, so a finaliser that wants
 *      to set a deletion flag or delete the row waits behind this
 *      transaction (it takes LM_Exclusive), and one that already did is
 *      seen here: no row can be published for a file whose deletion
 *      has started.
 *   2. guard: type / required / forbidden flag bits -> verdict 2.
 *   3. insertTuple of the xattr row; execute(Commit).  A duplicate key
 *      (ConstraintViolation, 630) -> verdict 1, nothing written; a
 *      temporary error -> -2 (the commit may have landed, the caller
 *      re-sends the identical row and treats EXISTS as landed).
 *
 * Dynamic striping publishes region records with this: every head
 * inserts its own candidate and exactly one wins per name.
 */
int rondb_shim_xattr_insert_guarded(void *handle, uint64_t fileid,
                                    const char *name,
                                    const uint8_t *val, uint32_t val_len,
                                    uint8_t required_type,
                                    uint32_t required_flags,
                                    uint32_t forbidden_flags)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ino_tbl;
    const NdbDictionary::Table *xa_tbl;
    NdbTransaction *tx;
    NdbOperation *rd;
    NdbOperation *ins;
    NdbRecAttr *a_type;
    NdbRecAttr *a_flags;
    NdbBlob *blob_handle;
    NdbError err;
    uint8_t name_enc[MDS_XATTR_NAME_MAX + 2];
    uint32_t name_enc_len = 0;
    uint32_t flags;

    if (state == nullptr || name == nullptr ||
        (val_len > 0 && val == nullptr) || val_len > MDS_XATTR_VAL_MAX) {
        return -1;
    }
    if (rondb_encode_varbinary_string(name, 1U, name_enc, sizeof(name_enc),
                                      &name_enc_len) != 0) {
        return -1;
    }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    xa_tbl = dict->getTable(RONDB_TBL_XATTRS);
    if (ino_tbl == nullptr || xa_tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(ino_tbl,
                                                    (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "xattr_insert_guarded startTx");
    }

    /* 1. Inode row under a shared lock. */
    rd = tx->getNdbOperation(ino_tbl);
    if (rd == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_insert_guarded rdOp");
    }
    rd->readTuple(NdbOperation::LM_Read);
    (void)rondb_equal_u64(rd, RONDB_INO_COL_FILEID, fileid);
    a_type = rd->getValue(RONDB_INO_COL_TYPE, nullptr);
    a_flags = rd->getValue(RONDB_INO_COL_FLAGS, nullptr);
    if (a_type == nullptr || a_flags == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_insert_guarded getValue");
    }
    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 2; }
        if (rondb_is_temporary(err)) { return -2; }
        return rondb_report_error(err, "xattr_insert_guarded read");
    }
    if (rd->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 2;
    }

    /* 2. The guard. */
    flags = a_flags->u_32_value();
    if ((required_type != 0U &&
         (uint8_t)a_type->u_8_value() != required_type) ||
        (flags & required_flags) != required_flags ||
        (flags & forbidden_flags) != 0U) {
        rondb_get_ndb(state)->closeTransaction(tx);  /* abort: nothing written */
        return 2;
    }

    /* 3. Insert-only write of the xattr row. */
    ins = tx->getNdbOperation(xa_tbl);
    if (ins == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_insert_guarded insOp");
    }
    ins->insertTuple();
    (void)rondb_equal_u64(ins, RONDB_XA_COL_FILEID, fileid);
    ins->equal(RONDB_XA_COL_ATTR_NAME, (const char *)name_enc, name_enc_len);
    blob_handle = ins->getBlobHandle(RONDB_XA_COL_VALUE);
    if (blob_handle == nullptr) {
        err = ins->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_insert_guarded getBlobHandle");
    }
    if (blob_handle->setValue(val_len > 0 ? val : nullptr, val_len) != 0) {
        err = blob_handle->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_insert_guarded setValue");
    }
    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::ConstraintViolation ||
            err.code == 630) {
            return 1;
        }
        if (rondb_is_temporary(err)) { return -2; }
        return rondb_report_error(err, "xattr_insert_guarded commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_xattr_del(void *handle, uint64_t fileid,
                         const char *name)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t name_enc[MDS_XATTR_NAME_MAX + 2];
    uint32_t name_enc_len = 0;

    if (state == nullptr || name == nullptr) { return -1; }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_enc, sizeof(name_enc),
                                      &name_enc_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_XATTRS);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "xattr_del startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_del delOp");
    }
    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_XA_COL_FILEID, fileid);
    op->equal(RONDB_XA_COL_ATTR_NAME,
              (const char *)name_enc, name_enc_len);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626 ||
            err.classification == NdbError::NoDataFound) {
            return 1; /* NOTFOUND — RFC 8276 §4.2.5 requires NOXATTR */
        }
        return rondb_report_error(err, "xattr_del commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_xattr_list(void *handle, uint64_t fileid,
                          rondb_xattr_list_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_name;
    NdbError err;
    int next_rc;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_XATTRS);
    if (tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "xattr_list startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_list getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_list readTuples");
    }

    /* Filter: fileid == target. */
    {
        NdbScanFilter filter(scan);
        filter.begin(NdbScanFilter::AND);
        filter.eq(tbl->getColumn(RONDB_XA_COL_FILEID)->getColumnNo(),
                  (Uint64)fileid);
        filter.end();
    }

    a_name = scan->getValue(RONDB_XA_COL_ATTR_NAME, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_list exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        const char *name_ptr = a_name->aRef();
        uint32_t name_len;

        if (name_ptr == nullptr) { continue; }

        /* VARBINARY(255): 1-byte length prefix. */
        name_len = (uint32_t)(uint8_t)name_ptr[0];
        name_ptr += 1;

        if (cb(name_ptr, name_len, ctx) != 0) {
            break;
        }
    }
    if (next_rc != 0 && next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "xattr_list nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * DS registry CRUD (typed columns, PK = ds_id)
 *
 * mds_ds_registry: ds_id(PK, partition key, UNSIGNED) + 13 typed columns
 * matching struct mds_ds_info.  No blob serialisation -- direct column
 * access.  String fields (addr, host, export_path) are LONGVARBINARY(256)
 * with 2-byte LE length prefix.
 * ----------------------------------------------------------------------- */

/** Decode a LONGVARBINARY NdbRecAttr into a null-terminated C string. */
static void rondb_decode_lvb_string(const NdbRecAttr *attr,
                                     char *out, size_t out_cap)
{
    const char *ref;
    uint32_t data_len;
    uint32_t copy;

    if (out_cap == 0) { return; }
    out[0] = '\0';
    if (attr == nullptr) { return; }
    ref = attr->aRef();
    if (ref == nullptr) { return; }

    /* LONGVARBINARY: 2-byte LE length prefix. */
    data_len = (uint32_t)(uint8_t)ref[0] |
               ((uint32_t)(uint8_t)ref[1] << 8);
    copy = (data_len < (uint32_t)(out_cap - 1)) ? data_len
                                                  : (uint32_t)(out_cap - 1);
    std::memcpy(out, ref + 2, copy);
    out[copy] = '\0';
}

int rondb_shim_ds_registry_get(void *handle, uint32_t ds_id,
                               struct mds_ds_info *info)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *a_state, *a_tier, *a_total, *a_used, *a_port;
    NdbRecAttr *a_addr, *a_mode, *a_transport;
    NdbRecAttr *a_host, *a_export, *a_tcp_port, *a_rdma_port, *a_caps;
    NdbError err;

    if (state == nullptr || info == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DS_REGISTRY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "ds_reg_get startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_reg_get readOp");
    }
    op->readTuple(NdbOperation::LM_CommittedRead);
    op->equal(RONDB_DSR_COL_DS_ID, (Uint32)ds_id);

    a_state = op->getValue(RONDB_DSR_COL_STATE, nullptr);
    a_tier = op->getValue(RONDB_DSR_COL_TIER, nullptr);
    a_total = op->getValue(RONDB_DSR_COL_TOTAL_BYTES, nullptr);
    a_used = op->getValue(RONDB_DSR_COL_USED_BYTES, nullptr);
    a_port = op->getValue(RONDB_DSR_COL_PORT, nullptr);
    a_addr = op->getValue(RONDB_DSR_COL_ADDR, nullptr);
    a_mode = op->getValue(RONDB_DSR_COL_MODE, nullptr);
    a_transport = op->getValue(RONDB_DSR_COL_TRANSPORT, nullptr);
    a_host = op->getValue(RONDB_DSR_COL_HOST, nullptr);
    a_export = op->getValue(RONDB_DSR_COL_EXPORT_PATH, nullptr);
    a_tcp_port = op->getValue(RONDB_DSR_COL_TCP_PORT, nullptr);
    a_rdma_port = op->getValue(RONDB_DSR_COL_RDMA_PORT, nullptr);
    a_caps = op->getValue(RONDB_DSR_COL_CAPS, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626 ||
            err.classification == NdbError::NoDataFound) {
            return 1; /* NOTFOUND */
        }
        return rondb_report_error(err, "ds_reg_get exec");
    }

    {
        NdbError op_err = op->getNdbError();
        if (op_err.code == 626 ||
            op_err.classification == NdbError::NoDataFound) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1; /* NOTFOUND */
        }
    }

    std::memset(info, 0, sizeof(*info));
    info->ds_id = ds_id;
    info->state = a_state->u_32_value();
    info->tier = a_tier->u_32_value();
    info->total_bytes = a_total->u_64_value();
    info->used_bytes = a_used->u_64_value();
    info->port = (uint16_t)a_port->u_32_value();
    rondb_decode_lvb_string(a_addr, info->addr, sizeof(info->addr));
    info->mode = (uint8_t)a_mode->u_8_value();
    info->transport = (uint8_t)a_transport->u_8_value();
    rondb_decode_lvb_string(a_host, info->host, sizeof(info->host));
    rondb_decode_lvb_string(a_export, info->export_path,
                            sizeof(info->export_path));
    info->tcp_port = (uint16_t)a_tcp_port->u_32_value();
    info->rdma_port = (uint16_t)a_rdma_port->u_32_value();
    info->capabilities = a_caps->u_32_value();

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_ds_registry_put(void *handle,
                               const struct mds_ds_info *info)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t addr_enc[MDS_DS_ADDR_MAX + 4];
    uint32_t addr_enc_len = 0;
    uint8_t host_enc[MDS_DS_HOST_MAX + 4];
    uint32_t host_enc_len = 0;
    uint8_t export_enc[MDS_DS_EXPORT_MAX + 4];
    uint32_t export_enc_len = 0;

    if (state == nullptr || info == nullptr) { return -1; }

    /* Pre-encode string fields as LONGVARBINARY (2-byte LE prefix). */
    if (rondb_encode_varbinary_string(info->addr, 2U,
                                      addr_enc, sizeof(addr_enc),
                                      &addr_enc_len) != 0) {
        return -1;
    }
    if (rondb_encode_varbinary_string(info->host, 2U,
                                      host_enc, sizeof(host_enc),
                                      &host_enc_len) != 0) {
        return -1;
    }
    if (rondb_encode_varbinary_string(info->export_path, 2U,
                                      export_enc, sizeof(export_enc),
                                      &export_enc_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DS_REGISTRY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "ds_reg_put startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_reg_put writeOp");
    }
    op->writeTuple();
    op->equal(RONDB_DSR_COL_DS_ID, (Uint32)info->ds_id);
    op->setValue(RONDB_DSR_COL_STATE, (Uint32)info->state);
    op->setValue(RONDB_DSR_COL_TIER, (Uint32)info->tier);
    (void)rondb_set_value_u64(op, RONDB_DSR_COL_TOTAL_BYTES,
                              info->total_bytes);
    (void)rondb_set_value_u64(op, RONDB_DSR_COL_USED_BYTES,
                              info->used_bytes);
    op->setValue(RONDB_DSR_COL_PORT, (Uint32)info->port);
    op->setValue(RONDB_DSR_COL_ADDR,
                 (const char *)addr_enc, addr_enc_len);
    op->setValue(RONDB_DSR_COL_MODE, (Uint32)info->mode);
    op->setValue(RONDB_DSR_COL_TRANSPORT, (Uint32)info->transport);
    op->setValue(RONDB_DSR_COL_HOST,
                 (const char *)host_enc, host_enc_len);
    op->setValue(RONDB_DSR_COL_EXPORT_PATH,
                 (const char *)export_enc, export_enc_len);
    op->setValue(RONDB_DSR_COL_TCP_PORT, (Uint32)info->tcp_port);
    op->setValue(RONDB_DSR_COL_RDMA_PORT, (Uint32)info->rdma_port);
    op->setValue(RONDB_DSR_COL_CAPS, (Uint32)info->capabilities);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_reg_put commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_ds_registry_del(void *handle, uint32_t ds_id)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DS_REGISTRY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "ds_reg_del startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_reg_del delOp");
    }
    op->deleteTuple();
    op->equal(RONDB_DSR_COL_DS_ID, (Uint32)ds_id);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626 ||
            err.classification == NdbError::NoDataFound) {
            return 1; /* NOTFOUND */
        }
        return rondb_report_error(err, "ds_reg_del commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_ds_registry_list(void *handle,
                                struct mds_ds_info **list_out,
                                uint32_t *count_out)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_id, *a_state, *a_tier, *a_total, *a_used;
    NdbRecAttr *a_port, *a_addr, *a_mode, *a_transport;
    NdbRecAttr *a_host, *a_export, *a_tcp_port, *a_rdma_port, *a_caps;
    NdbError err;
    int next_rc;
    std::vector<struct mds_ds_info> entries;

    if (state == nullptr || list_out == nullptr ||
        count_out == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DS_REGISTRY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "ds_reg_list startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_reg_list getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_reg_list readTuples");
    }

    /* No filter -- full table scan for all DS entries. */
    a_id = scan->getValue(RONDB_DSR_COL_DS_ID, nullptr);
    a_state = scan->getValue(RONDB_DSR_COL_STATE, nullptr);
    a_tier = scan->getValue(RONDB_DSR_COL_TIER, nullptr);
    a_total = scan->getValue(RONDB_DSR_COL_TOTAL_BYTES, nullptr);
    a_used = scan->getValue(RONDB_DSR_COL_USED_BYTES, nullptr);
    a_port = scan->getValue(RONDB_DSR_COL_PORT, nullptr);
    a_addr = scan->getValue(RONDB_DSR_COL_ADDR, nullptr);
    a_mode = scan->getValue(RONDB_DSR_COL_MODE, nullptr);
    a_transport = scan->getValue(RONDB_DSR_COL_TRANSPORT, nullptr);
    a_host = scan->getValue(RONDB_DSR_COL_HOST, nullptr);
    a_export = scan->getValue(RONDB_DSR_COL_EXPORT_PATH, nullptr);
    a_tcp_port = scan->getValue(RONDB_DSR_COL_TCP_PORT, nullptr);
    a_rdma_port = scan->getValue(RONDB_DSR_COL_RDMA_PORT, nullptr);
    a_caps = scan->getValue(RONDB_DSR_COL_CAPS, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_reg_list exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        struct mds_ds_info entry;
        std::memset(&entry, 0, sizeof(entry));

        entry.ds_id = a_id->u_32_value();
        entry.state = a_state->u_32_value();
        entry.tier = a_tier->u_32_value();
        entry.total_bytes = a_total->u_64_value();
        entry.used_bytes = a_used->u_64_value();
        entry.port = (uint16_t)a_port->u_32_value();
        rondb_decode_lvb_string(a_addr, entry.addr,
                                sizeof(entry.addr));
        entry.mode = (uint8_t)a_mode->u_8_value();
        entry.transport = (uint8_t)a_transport->u_8_value();
        rondb_decode_lvb_string(a_host, entry.host,
                                sizeof(entry.host));
        rondb_decode_lvb_string(a_export, entry.export_path,
                                sizeof(entry.export_path));
        entry.tcp_port = (uint16_t)a_tcp_port->u_32_value();
        entry.rdma_port = (uint16_t)a_rdma_port->u_32_value();
        entry.capabilities = a_caps->u_32_value();

        entries.push_back(entry);
    }
    if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_reg_list nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);

    /* Copy to malloc'd array for C caller. */
    if (entries.empty()) {
        *list_out = nullptr;
        *count_out = 0;
    } else {
        size_t alloc_size = entries.size() * sizeof(struct mds_ds_info);
        struct mds_ds_info *arr =
            (struct mds_ds_info *)std::malloc(alloc_size);
        if (arr == nullptr) {
            return -1;
        }
        std::memcpy(arr, entries.data(), alloc_size);
        *list_out = arr;
        *count_out = (uint32_t)entries.size();
    }
    return 0;
}

/* -----------------------------------------------------------------------
 * Micro-benchmark: raw NDB inode+dirent insert throughput.
 *
 * Does the same multi-row NDB transaction as ns_create (insert inode +
 * insert dirent) in a tight loop, bypassing the entire NFS/RPC stack.
 * Measures pure NDB round-trip cost per create.
 * ----------------------------------------------------------------------- */

int rondb_shim_bench_create(void *handle, uint32_t n_ops,
                            uint64_t parent_fileid, uint64_t base_fileid,
                            uint64_t *elapsed_us, uint32_t *errors)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ino_tbl, *dir_tbl;
    uint32_t err_count = 0;

    if (state == nullptr || elapsed_us == nullptr || errors == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    dir_tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (ino_tbl == nullptr || dir_tbl == nullptr) { return -1; }

    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);

    for (uint32_t i = 0; i < n_ops; i++) {
        uint64_t fid = base_fileid + i;
        char name_buf[32];
        (void)std::snprintf(name_buf, sizeof(name_buf),
                            "b%lu", (unsigned long)fid);
        uint8_t name_enc[34];
        uint32_t name_enc_len = 0;
        if (rondb_encode_varbinary_string(name_buf, 1U,
                                          name_enc, sizeof(name_enc),
                                          &name_enc_len) != 0) {
            err_count++; continue;
        }

        Ndb *ndb = rondb_get_ndb(state);
        if (ndb == nullptr) { err_count++; continue; }

        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        NdbTransaction *tx = ndb->startTransaction(
            dir_tbl, (const char *)pk_buf, 8);
        if (tx == nullptr) { err_count++; continue; }

        NdbOperation *op = tx->getNdbOperation(dir_tbl);
        if (op == nullptr) { ndb->closeTransaction(tx); err_count++; continue; }
        op->insertTuple();
        (void)rondb_equal_u64(op, RONDB_DIR_COL_PARENT, parent_fileid);
        op->equal(RONDB_DIR_COL_NAME, (const char *)name_enc, name_enc_len);
        (void)rondb_set_value_u64(op, RONDB_DIR_COL_CHILD_FID, fid);
        op->setValue(RONDB_DIR_COL_CHILD_TYPE, (Uint32)1);

        op = tx->getNdbOperation(ino_tbl);
        if (op == nullptr) { ndb->closeTransaction(tx); err_count++; continue; }
        op->insertTuple();
        (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, fid);
        op->setValue(RONDB_INO_COL_TYPE, (Uint32)1);
        op->setValue(RONDB_INO_COL_MODE, (Uint32)0100644);
        op->setValue(RONDB_INO_COL_NLINK, (Uint32)1);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_UID, (Uint64)0);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_GID, (Uint64)0);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_FILE_SIZE, (Uint64)0);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_SPACE_USED, (Uint64)0);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_ATIME_SEC, (Uint64)0);
        op->setValue(RONDB_INO_COL_ATIME_NSEC, (Uint32)0);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_MTIME_SEC, (Uint64)0);
        op->setValue(RONDB_INO_COL_MTIME_NSEC, (Uint32)0);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_CTIME_SEC, (Uint64)0);
        op->setValue(RONDB_INO_COL_CTIME_NSEC, (Uint32)0);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_CHANGE, (Uint64)1);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_GENERATION, (Uint64)1);
        op->setValue(RONDB_INO_COL_FLAGS, (Uint32)0);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_CREATE_VERF, (Uint64)0);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_PARENT, parent_fileid);
        op->setValue(RONDB_INO_COL_HOME_SHARD, (Uint32)0);

        if (tx->execute(NdbTransaction::Commit) == -1) { err_count++; }
        ndb->closeTransaction(tx);
    }

    clock_gettime(CLOCK_MONOTONIC, &t1);
    int64_t dsec  = (int64_t)(t1.tv_sec - t0.tv_sec);
    int64_t dnsec = (int64_t)(t1.tv_nsec - t0.tv_nsec);
    uint64_t us = (uint64_t)(dsec * 1000000LL + dnsec / 1000LL);
    *elapsed_us = us;
    *errors = err_count;
    return 0;
}

/* -----------------------------------------------------------------------
 * Atomic CREATE (T2 -- single NDB transaction, multi-row)
 *
 * Inserts: child inode + dirent + updated parent inode +
 *          optional stripe header+entries.
 * Uses insertTuple for the new child inode + dirent and updateTuple for the
 * existing parent inode so missing/existing row semantics are enforced.
 * TC locality hint: parent_fileid (majority of operations).
 * ----------------------------------------------------------------------- */

int rondb_shim_ns_create(void *handle,
                         uint64_t parent_fileid, const char *name,
                         const uint8_t *child_inode_buf, uint32_t child_ino_len,
                         int32_t parent_nlink_delta,
                         const uint8_t *stripe_buf, uint32_t stripe_len,
                         uint32_t stripe_count)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ino_tbl, *dir_tbl;
    NdbTransaction *tx;
    NdbOperation *op_child, *op_dirent;
    NdbError err;
    struct mds_inode child_ino;
    uint32_t child_shard;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;
    bool inline_single = false;   /* v9: set once child_ino is built */
    /* Phase 4 async routing (see the block above startTransaction). */
    Ndb *ndb = nullptr;
    bool use_async = false;
    int async_idx = -1;

    if (state == nullptr || name == nullptr ||
        child_inode_buf == nullptr) {
        return -1;
    }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_value, sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }

    if (rondb_inode_deserialize(child_inode_buf, child_ino_len,
                                &child_ino, &child_shard) != 0) {
        return -1;
    }

    /*
     * Phase 4: when ndb_async_writes is on and the batch pipeline is
     * armed, run this transaction on the connection's shared Ndb.
     * rondb_async_lock() returns with ctx->ndb_mutex HELD; the lock
     * stays held through op definition and closeTransaction, except
     * inside rondb_async_exec() which releases it around the network
     * wait so concurrent workers' commits batch into shared
     * send/poll cycles.  If the shared Ndb is unavailable, fall back
     * to the plain synchronous thread-local path (identical to
     * async off).
     */
    if (state->async_writes.load(std::memory_order_acquire)) {
        ndb = rondb_async_lock(state, &async_idx);
        use_async = (ndb != nullptr);
    }
    if (ndb == nullptr) {
        ndb = rondb_get_ndb(state);
        if (ndb == nullptr) {
            return -1;
        }
    }

    /* Table metadata must come from the executing Ndb object's own
     * dictionary so metadata and transaction share one Ndb instance
     * in both modes. */
    dict = ndb->getDictionary();
    if (dict == nullptr) {
        (void)rondb_report_error(ndb->getNdbError(), "getDictionary()");
        if (use_async) { rondb_async_unlock(state, async_idx); }
        return -1;
    }
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    dir_tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (ino_tbl == nullptr || dir_tbl == nullptr) {
        if (use_async) { rondb_async_unlock(state, async_idx); }
        return -1;
    }

    /* Hint on parent partition (dirent + parent inode live there). */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = ndb->startTransaction(dir_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        int rc = rondb_report_error(ndb->getNdbError(),
                                    "ns_create startTx");
        if (use_async) { rondb_async_unlock(state, async_idx); }
        return rc;
    }

    /* 1. Insert dirent (insertTuple fails on PK conflict -> EXISTS). */
    op_dirent = tx->getNdbOperation(dir_tbl);
    if (op_dirent == nullptr) { goto ns_create_err; }
    op_dirent->insertTuple();
    (void)rondb_equal_u64(op_dirent, RONDB_DIR_COL_PARENT, parent_fileid);
    op_dirent->equal(RONDB_DIR_COL_NAME,
                     (const char *)name_value,
                     name_value_len);
    (void)rondb_set_value_u64(op_dirent, RONDB_DIR_COL_CHILD_FID,
                              child_ino.fileid);
    op_dirent->setValue(RONDB_DIR_COL_CHILD_TYPE, (Uint32)(uint8_t)child_ino.type);

    /* 2. Insert child inode. */
    op_child = tx->getNdbOperation(ino_tbl);
    if (op_child == nullptr) { goto ns_create_err; }
    op_child->insertTuple();
    (void)rondb_equal_u64(op_child, RONDB_INO_COL_FILEID, child_ino.fileid);
    /* v9: inline a single-stripe DS map into the inode.  Runs BEFORE
     * set_inode_values so MDS_IFLAG_INLINE_STRIPE is persisted in FLAGS;
     * when true the stripe-table writes below are skipped. */
    inline_single =
        rondb_inode_try_inline_stripe(&child_ino, stripe_buf,
                                      stripe_count, stripe_len);
    rondb_set_inode_values(op_child, &child_ino, child_shard);
    rondb_set_inode_synth(op_child, ino_tbl, &child_ino);  /* v8: stamp synth */
    rondb_set_inode_inline_stripe(op_child, ino_tbl, &child_ino); /* v9 */

    /* 3. Interpreted parent inode update (atomic nlink + change). */
    if (!(g_relax_dir_change && parent_nlink_delta == 0) &&
        rondb_interpreted_parent_update(tx, ino_tbl, parent_fileid,
                                        parent_nlink_delta) != 0) {
        goto ns_create_err;
    }

    /* 4. Stripe data -- create stripe_map header + entries in the
     *    same transaction as the inode+dirent so the file is
     *    immediately ready for LAYOUTGET without a second RT. */
    if (!inline_single &&
        stripe_buf != nullptr && stripe_count > 0 && stripe_len >= 8) {
        const NdbDictionary::Table *sm_tbl =
            dict->getTable(RONDB_TBL_STRIPE_MAPS);
        const NdbDictionary::Table *se_tbl =
            dict->getTable(RONDB_TBL_STRIPE_ENTRIES);
        if (sm_tbl != nullptr && se_tbl != nullptr) {
            /* Stripe header: fileid, stripe_count, stripe_unit, mirror_count.
             * For prealloc V1: stripe_count=1, mirror_count=1. */
            NdbOperation *op_sm = tx->getNdbOperation(sm_tbl);
            if (op_sm != nullptr) {
                op_sm->insertTuple();
                (void)rondb_equal_u64(op_sm, RONDB_SM_COL_FILEID,
                                     child_ino.fileid);
                op_sm->setValue(RONDB_SM_COL_STRIPE_CNT, (Uint32)stripe_count);
                op_sm->setValue(RONDB_SM_COL_STRIPE_UNIT, (Uint32)65536);
                op_sm->setValue(RONDB_SM_COL_MIRROR_CNT, (Uint32)1);
            }
            /* Stripe entries: one per stripe.  The wire layout (see
             * the serializer in catalogue_rondb.c) is variable-length
             * per entry -- [ds_id u32][fh_len u32][fh bytes] -- so
             * walk an offset cursor and bound every read against
             * stripe_len.  The previous fixed 8-byte stride both
             * over-read the buffer and mis-indexed entries whenever
             * stripe_count > 1. */
            uint32_t s_off = 0;
            for (uint32_t si = 0; si < stripe_count; si++) {
                if (s_off + 8 > stripe_len) {
                    ndb->closeTransaction(tx);
                    if (use_async) {
                        rondb_async_unlock(state, async_idx);
                    }
                    std::fprintf(stderr,
                        "ERROR: ns_create stripe buffer overrun: "
                        "entry %u header at %u exceeds len %u\n",
                        si, s_off, stripe_len);
                    return -1;
                }
                uint32_t ds_id = fdb_get_u32(stripe_buf + s_off);
                uint32_t fh_len = fdb_get_u32(stripe_buf + s_off + 4);
                if (fh_len > stripe_len - s_off - 8) {
                    ndb->closeTransaction(tx);
                    if (use_async) {
                        rondb_async_unlock(state, async_idx);
                    }
                    std::fprintf(stderr,
                        "ERROR: ns_create stripe buffer overrun: "
                        "entry %u fh_len %u exceeds len %u\n",
                        si, fh_len, stripe_len);
                    return -1;
                }
                NdbOperation *op_se = tx->getNdbOperation(se_tbl);
                if (op_se != nullptr) {
                    op_se->insertTuple();
                    (void)rondb_equal_u64(op_se, RONDB_SE_COL_FILEID,
                                         child_ino.fileid);
                    op_se->equal(RONDB_SE_COL_ORDINAL, (Uint32)si);
                    op_se->setValue(RONDB_SE_COL_DS_ID, (Uint32)ds_id);
                    op_se->setValue(RONDB_SE_COL_NFS_FH_LEN, (Uint32)fh_len);
                    if (fh_len > 0) {
                        uint8_t fh_vb[130];
                        uint32_t fh_vb_len = 0;
                        if (rondb_encode_varbinary_value(
                                stripe_buf + s_off + 8,
                                fh_len, 1U, fh_vb,
                                sizeof(fh_vb), &fh_vb_len) == 0) {
                            op_se->setValue(RONDB_SE_COL_NFS_FH,
                                           (const char *)fh_vb,
                                           fh_vb_len);
                        }
                    } else {
                        /* Zero-length FH placeholder: 1-byte prefix. */
                        uint8_t empty_vb[1] = {0};
                        op_se->setValue(RONDB_SE_COL_NFS_FH,
                                       (const char *)empty_vb, 1);
                    }
                }
                s_off += 8 + fh_len;
            }
        }
    }

    {
        int commit_rc = use_async
            ? rondb_async_exec(state, async_idx, tx,
                               NdbTransaction::Commit)
            : tx->execute(NdbTransaction::Commit);
        if (commit_rc == -1) {
            err = tx->getNdbError();
            ndb->closeTransaction(tx);
            if (use_async) { rondb_async_unlock(state, async_idx); }
            if (err.classification == NdbError::ConstraintViolation) {
                return 1; /* EXISTS -- dirent PK conflict */
            }
            if (rondb_is_temporary(err)) {
                return -2; /* Retryable -- caller should retry */
            }
            return rondb_report_error(err, "ns_create commit");
        }
    }

    ndb->closeTransaction(tx);
    if (use_async) { rondb_async_unlock(state, async_idx); }
    return 0;

ns_create_err:
    err = tx->getNdbError();
    ndb->closeTransaction(tx);
    if (use_async) { rondb_async_unlock(state, async_idx); }
    if (rondb_is_temporary(err)) {
        return -2;
    }
    return rondb_report_error(err, "ns_create op");
}

/* -----------------------------------------------------------------------
 * Phase 3: Fused ns_create + layout pre-grant (single NDB transaction)
 *
 * Same as ns_create but piggybacks layout_state + index writes when
 * layout_clientid != 0.  This eliminates the LAYOUTGET NDB round-trips
 * entirely for CREATE+LAYOUTGET compounds.
 * ----------------------------------------------------------------------- */

int rondb_shim_ns_create_with_layout(
    void *handle,
    uint64_t parent_fileid, const char *name,
    const uint8_t *child_inode_buf, uint32_t child_ino_len,
    int32_t parent_nlink_delta,
    const uint8_t *stripe_buf, uint32_t stripe_len, uint32_t stripe_count,
    uint64_t stripe_unit, uint32_t mirror_count,
    uint64_t layout_clientid, uint32_t layout_iomode,
    uint64_t layout_offset, uint64_t layout_length,
    const uint8_t layout_stateid_other[12], uint32_t layout_seqid,
    const uint32_t *layout_ds_ids, uint32_t layout_ds_count,
    uint32_t layout_mds_id,
    uint64_t prealloc_pool_fileid)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ino_tbl, *dir_tbl;
    NdbTransaction *tx;
    NdbOperation *op_child, *op_dirent;
    NdbError err;
    struct mds_inode child_ino;
    uint32_t child_shard;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;
    bool inline_single = false;   /* v9: set once child_ino is built */
    /* Phase 4 async routing (see the block above startTransaction). */
    Ndb *ndb = nullptr;
    bool use_async = false;
    int async_idx = -1;

    /*
     * Per-op tracking for commit-failure diagnostics.  Only emits
     * output on Commit failure, so this is zero-cost on the hot
     * success path except for the small vector allocation.  The
     * per-op labels let operators pinpoint which write NDB
     * rejected -- useful e.g. during schema evolution when a PK
     * / partition-key mismatch would otherwise surface as a
     * silent txn abort.
     */
    struct op_tag {
        NdbOperation *op;
        const char   *label;
    };
    std::vector<op_tag> ops;
    ops.reserve(16);
    auto track = [&](NdbOperation *op, const char *label) {
        if (op != nullptr) {
            ops.push_back({op, label});
        }
    };
    auto dump_op_errors = [&](const char *phase) {
        for (const op_tag &t : ops) {
            NdbError oe = t.op->getNdbError();
            if (oe.code != 0) {
                std::fprintf(stderr,
                    "ERROR fused-shim %s: op=%s code=%d class=%d msg=%s\n",
                    phase, t.label, (int)oe.code,
                    (int)oe.classification,
                    oe.message ? oe.message : "?");
            }
        }
    };

    if (state == nullptr || name == nullptr ||
        child_inode_buf == nullptr) {
        return -1;
    }
    if ((stripe_buf != nullptr || stripe_count != 0) &&
        (stripe_count == 0 || stripe_unit == 0 || mirror_count != 1)) {
        return -1;
    }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_value, sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }
    if (rondb_inode_deserialize(child_inode_buf, child_ino_len,
                                &child_ino, &child_shard) != 0) {
        return -1;
    }

    /*
     * Phase 4: same async routing as rondb_shim_ns_create -- the
     * fused create is also a single-Commit transaction, so it is
     * eligible for the batch pipeline.  rondb_async_lock() returns
     * with ctx->ndb_mutex held; rondb_async_exec() releases it
     * around the network wait.  Fall back to the synchronous
     * thread-local path when the pipeline is unavailable.
     */
    if (state->async_writes.load(std::memory_order_acquire)) {
        ndb = rondb_async_lock(state, &async_idx);
        use_async = (ndb != nullptr);
    }
    if (ndb == nullptr) {
        ndb = rondb_get_ndb(state);
        if (ndb == nullptr) {
            return -1;
        }
    }

    /* Table metadata from the executing Ndb object's own dictionary
     * (see rondb_shim_ns_create). */
    dict = ndb->getDictionary();
    if (dict == nullptr) {
        (void)rondb_report_error(ndb->getNdbError(), "getDictionary()");
        if (use_async) { rondb_async_unlock(state, async_idx); }
        return -1;
    }
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    dir_tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (ino_tbl == nullptr || dir_tbl == nullptr) {
        if (use_async) { rondb_async_unlock(state, async_idx); }
        return -1;
    }

    /* Hint on parent partition. */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = ndb->startTransaction(dir_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        int rc = rondb_report_error(ndb->getNdbError(),
                                    "ns_create_wl startTx");
        if (use_async) { rondb_async_unlock(state, async_idx); }
        return rc;
    }

    /* 1. Insert dirent. */
    op_dirent = tx->getNdbOperation(dir_tbl);
    if (op_dirent == nullptr) { goto ns_create_wl_err; }
    op_dirent->insertTuple();
    (void)rondb_equal_u64(op_dirent, RONDB_DIR_COL_PARENT, parent_fileid);
    op_dirent->equal(RONDB_DIR_COL_NAME,
                     (const char *)name_value, name_value_len);
    (void)rondb_set_value_u64(op_dirent, RONDB_DIR_COL_CHILD_FID,
                              child_ino.fileid);
    op_dirent->setValue(RONDB_DIR_COL_CHILD_TYPE,
                        (Uint32)(uint8_t)child_ino.type);
    track(op_dirent, "dirent");

    /* 2. Insert child inode. */
    op_child = tx->getNdbOperation(ino_tbl);
    if (op_child == nullptr) { goto ns_create_wl_err; }
    op_child->insertTuple();
    (void)rondb_equal_u64(op_child, RONDB_INO_COL_FILEID,
                          child_ino.fileid);
    /* v9: inline a single-stripe DS map into the inode (before
     * set_inode_values so the flag lands in FLAGS); skips the stripe
     * side tables below when true. */
    inline_single =
        rondb_inode_try_inline_stripe(&child_ino, stripe_buf,
                                      stripe_count, stripe_len);
    rondb_set_inode_values(op_child, &child_ino, child_shard);
    rondb_set_inode_synth(op_child, ino_tbl, &child_ino);  /* v8: stamp synth */
    rondb_set_inode_inline_stripe(op_child, ino_tbl, &child_ino); /* v9 */
    track(op_child, "child_inode");

    /* 3. Atomic parent update. */
    if (!(g_relax_dir_change && parent_nlink_delta == 0) &&
        rondb_interpreted_parent_update(tx, ino_tbl, parent_fileid,
                                        parent_nlink_delta) != 0) {
        goto ns_create_wl_err;
    }

    /* 4. Stripe data (same as ns_create). */
    if (!inline_single &&
        stripe_buf != nullptr && stripe_count > 0 && stripe_len >= 8) {
        const NdbDictionary::Table *sm_tbl =
            dict->getTable(RONDB_TBL_STRIPE_MAPS);
        const NdbDictionary::Table *se_tbl =
            dict->getTable(RONDB_TBL_STRIPE_ENTRIES);
        if (sm_tbl != nullptr && se_tbl != nullptr) {
            NdbOperation *op_sm = tx->getNdbOperation(sm_tbl);
            if (op_sm != nullptr) {
                op_sm->insertTuple();
                (void)rondb_equal_u64(op_sm, RONDB_SM_COL_FILEID,
                                     child_ino.fileid);
                op_sm->setValue(RONDB_SM_COL_STRIPE_CNT,
                                (Uint32)stripe_count);
                if (rondb_sm_set_unit(op_sm, sm_tbl, stripe_unit) != 0) {
                    ndb->closeTransaction(tx);
                    if (use_async) {
                        rondb_async_unlock(state, async_idx);
                    }
                    return -1;
                }
                op_sm->setValue(RONDB_SM_COL_MIRROR_CNT,
                                (Uint32)mirror_count);
                track(op_sm, "stripe_map");
            }
            /* Variable-length entry walk with bounds checks -- see the
             * matching loop in rondb_shim_ns_create above. */
            uint32_t s_off = 0;
            for (uint32_t si = 0; si < stripe_count; si++) {
                if (s_off + 8 > stripe_len) {
                    ndb->closeTransaction(tx);
                    if (use_async) {
                        rondb_async_unlock(state, async_idx);
                    }
                    std::fprintf(stderr,
                        "ERROR: ns_create_wl stripe buffer overrun: "
                        "entry %u header at %u exceeds len %u\n",
                        si, s_off, stripe_len);
                    return -1;
                }
                uint32_t ds_id = fdb_get_u32(stripe_buf + s_off);
                uint32_t fh_len = fdb_get_u32(stripe_buf + s_off + 4);
                if (fh_len > stripe_len - s_off - 8) {
                    ndb->closeTransaction(tx);
                    if (use_async) {
                        rondb_async_unlock(state, async_idx);
                    }
                    std::fprintf(stderr,
                        "ERROR: ns_create_wl stripe buffer overrun: "
                        "entry %u fh_len %u exceeds len %u\n",
                        si, fh_len, stripe_len);
                    return -1;
                }
                NdbOperation *op_se = tx->getNdbOperation(se_tbl);
                if (op_se != nullptr) {
                    op_se->insertTuple();
                    (void)rondb_equal_u64(op_se, RONDB_SE_COL_FILEID,
                                         child_ino.fileid);
                    op_se->equal(RONDB_SE_COL_ORDINAL, (Uint32)si);
                    op_se->setValue(RONDB_SE_COL_DS_ID, (Uint32)ds_id);
                    op_se->setValue(RONDB_SE_COL_NFS_FH_LEN, (Uint32)fh_len);
                    if (fh_len > 0) {
                        uint8_t fh_vb[130];
                        uint32_t fh_vb_len = 0;
                        if (rondb_encode_varbinary_value(
                                stripe_buf + s_off + 8,
                                fh_len, 1U, fh_vb,
                                sizeof(fh_vb), &fh_vb_len) == 0) {
                            op_se->setValue(RONDB_SE_COL_NFS_FH,
                                           (const char *)fh_vb, fh_vb_len);
                        }
                    } else {
                        /* Zero-length FH placeholder: 1-byte prefix. */
                        uint8_t empty_vb[1] = {0};
                        op_se->setValue(RONDB_SE_COL_NFS_FH,
                                       (const char *)empty_vb, 1);
                    }
                    track(op_se, "stripe_entry");
                }
                s_off += 8 + fh_len;
            }
        }
    }

    /*
     * Schema v6 placed layout_state / layout_by_file / ds_layout_idx
     * on the child fileid partition, matching the child inode +
     * stripe tables.  With the ds_layout_idx PK fix (all three PK
     * columns via equal()), the full queue of writes commits in a
     * single Commit -- no NoCommit flush needed.  The non-fused
     * ns_create commits the same two-partition shape (parent +
     * child) with one Commit; the fused path now matches that.
     */

    /*
     * 5. Layout pre-grant: piggyback layout_state + indexes into
     *    the same NDB transaction when layout_clientid != 0.
     *    LAYOUTGET will consume this pregrant with zero NDB RTs.
     */
    if (layout_clientid != 0 && layout_stateid_other != nullptr) {
        const NdbDictionary::Table *ls_tbl =
            dict->getTable(RONDB_TBL_LAYOUT_STATE);
        const NdbDictionary::Table *lbf_tbl =
            dict->getTable(RONDB_TBL_LAYOUT_BY_FILE);
        const NdbDictionary::Table *dli_tbl =
            dict->getTable(RONDB_TBL_DS_LAYOUT_IDX);

        if (ls_tbl != nullptr && lbf_tbl != nullptr &&
            dli_tbl != nullptr) {
            uint8_t sid_enc[14];
            uint32_t sid_enc_len = 0;

            if (rondb_encode_varbinary_value(
                    layout_stateid_other, 12, 1U,
                    sid_enc, sizeof(sid_enc), &sid_enc_len) == 0) {
                NdbOperation *lop;

                /* layout_state: PK = (fileid, stateid_other). */
                lop = tx->getNdbOperation(ls_tbl);
                if (lop != nullptr) {
                    lop->writeTuple();
                    (void)rondb_equal_u64(lop, RONDB_LS_COL_FILEID,
                                          child_ino.fileid);
                    lop->equal(RONDB_LS_COL_STATEID,
                               (const char *)sid_enc, sid_enc_len);
                    (void)rondb_set_value_u64(lop, RONDB_LS_COL_CLIENTID,
                                              layout_clientid);
                    lop->setValue(RONDB_LS_COL_IOMODE, layout_iomode);
                    (void)rondb_set_value_u64(lop, RONDB_LS_COL_OFFSET,
                                              layout_offset);
                    (void)rondb_set_value_u64(lop, RONDB_LS_COL_LENGTH,
                                              layout_length);
                    lop->setValue(RONDB_LS_COL_SEQID, layout_seqid);
                    lop->setValue(RONDB_LS_COL_GRANT_MDS,
                                  (Uint32)layout_mds_id);
                    (void)rondb_set_value_u64(lop, RONDB_LS_COL_GRANT_EPOCH,
                                              (Uint64)0);
                    track(lop, "layout_state");
                }

                /* layout_by_file: PK = (fileid, stateid_other). */
                lop = tx->getNdbOperation(lbf_tbl);
                if (lop != nullptr) {
                    lop->writeTuple();
                    (void)rondb_equal_u64(lop, RONDB_LBF_COL_FILEID,
                                          child_ino.fileid);
                    lop->equal(RONDB_LBF_COL_STATEID,
                               (const char *)sid_enc, sid_enc_len);
                    track(lop, "layout_by_file");
                }

                /*
                 * ds_layout_idx PK = (ds_id, clientid, fileid) --
                 * ALL three are PK columns and require equal().
                 * The previous version used setValue() for
                 * clientid / fileid, which NDB rejects with
                 * error 4234 "Illegal to call setValue in this
                 * state" for PK columns on insert/write tuples.
                 */
                for (uint32_t di = 0;
                     di < layout_ds_count && layout_ds_ids != nullptr;
                     di++) {
                    lop = tx->getNdbOperation(dli_tbl);
                    if (lop != nullptr) {
                        lop->writeTuple();
                        lop->equal(RONDB_DLI_COL_DS_ID,
                                   (Uint32)layout_ds_ids[di]);
                        (void)rondb_equal_u64(lop,
                            RONDB_DLI_COL_CLIENTID, layout_clientid);
                        (void)rondb_equal_u64(lop,
                            RONDB_DLI_COL_FILEID, child_ino.fileid);
                        track(lop, "ds_layout_idx");
                    }
                }
            }
        }
    }

    /*
     * 6. Delete the pre-alloc pool row for the fileid this CREATE is
     *    consuming, inside this same transaction.
     *
     *    mds_prealloc_pool is partitioned by fileid -- the same
     *    partition this transaction already writes the child inode,
     *    stripe and layout rows to -- so the delete adds no new
     *    commit participant, and the CREATE loses a whole NDB
     *    transaction.
     *
     *    AO_IgnoreError: produce_slot()'s pool insert is best-effort
     *    and its result discarded, so a ring slot can name a fileid
     *    whose row was never written and this delete can legitimately
     *    hit a 626.  Ignoring per-op errors keeps that from aborting
     *    the CREATE.  Note the cost: NDB ignores ALL errors on the
     *    operation, not just 626, so a delete that fails for another
     *    reason is swallowed and leaves the row behind.
     *
     *    A caller holding no reservation -- the ring-empty fallback,
     *    which allocates its fileid inline -- passes 0, and the op is
     *    skipped.
     */
    if (prealloc_pool_fileid != 0) {
        const NdbDictionary::Table *pp_tbl =
            dict->getTable(RONDB_TBL_PREALLOC_POOL);
        if (pp_tbl != nullptr) {
            NdbOperation *pp_op = tx->getNdbOperation(pp_tbl);
            if (pp_op != nullptr) {
                pp_op->deleteTuple();
                (void)rondb_equal_u64(pp_op, RONDB_PP_COL_FILEID,
                                      prealloc_pool_fileid);
                (void)pp_op->setAbortOption(
                    NdbOperation::AO_IgnoreError);
                track(pp_op, "prealloc_pool_delete");
            }
        }
    }

    /* Single Commit covering dirent + inode + parent + stripe + layout
     * + pre-alloc pool delete.
     * Async mode routes it through the batch pipeline. */
    {
        int commit_rc = use_async
            ? rondb_async_exec(state, async_idx, tx,
                               NdbTransaction::Commit)
            : tx->execute(NdbTransaction::Commit);
        if (commit_rc == -1) {
            err = tx->getNdbError();
            dump_op_errors("Commit");
            ndb->closeTransaction(tx);
            if (use_async) { rondb_async_unlock(state, async_idx); }
            if (err.classification == NdbError::ConstraintViolation) {
                return 1; /* EXISTS */
            }
            if (rondb_is_temporary(err)) {
                return -2;
            }
            return rondb_report_error(err, "ns_create_wl commit");
        }
    }

    ndb->closeTransaction(tx);
    if (use_async) { rondb_async_unlock(state, async_idx); }
    return 0;

ns_create_wl_err:
    err = tx->getNdbError();
    ndb->closeTransaction(tx);
    if (use_async) { rondb_async_unlock(state, async_idx); }
    return rondb_report_error(err, "ns_create_wl op");
}

int rondb_shim_ns_create_wide(
    void *handle,
    uint64_t parent_fileid,
    const char *name,
    const uint8_t *child_inode_buf,
    uint32_t child_ino_len,
    uint32_t stripe_count,
    uint64_t stripe_unit,
    uint32_t mirror_count,
    const uint8_t *stripe_buf,
    uint32_t stripe_len)
{
    return rondb_shim_ns_create_with_layout(
        handle, parent_fileid, name, child_inode_buf, child_ino_len,
        0, stripe_buf, stripe_len, stripe_count, stripe_unit, mirror_count,
        0, 0, 0, 0, nullptr, 0, nullptr, 0, 0,
        /* prealloc_pool_fileid */ 0);
}

/* -----------------------------------------------------------------------
 * RMDIR guard (contract C3): directory emptiness is decided INSIDE the
 * transaction that removes the directory -- ns_remove of a directory
 * and a rename over an existing directory -- never by a separate read.
 *
 * Locking argument.  Every namespace write that adds a name under a
 * directory D -- ns_create, ns_create_with_layout / ns_create_wide,
 * ns_link and a rename into D -- carries an interpreted update of D's
 * inode row (rondb_interpreted_parent_update) in the SAME NDB
 * transaction as its dirent insert.  So once the removing transaction
 * holds D's inode row under LM_Exclusive:
 *   - a creator that committed earlier left a committed dirent, which
 *     the probe below sees -> NOTEMPTY;
 *   - a creator still in flight cannot commit until its parent update
 *     gets past our lock; when we then delete D's row that update fails
 *     with 626 and the creator's whole transaction, dirent included,
 *     aborts -> no orphan dirent.
 * The probe reads LM_CommittedRead on purpose, not LM_Read: an in-flight
 * creator may already hold the lock on its own uncommitted dirent row
 * while it waits for our lock on D, so a locking scan would deadlock
 * both sides until the lock-wait timeout.  Correctness comes from the
 * D-row lock, not from locking the scanned rows.
 *
 * Not covered: PNFS_RELAX_DIR_CHANGE=1 (g_relax_dir_change) skips the
 * parent update for FILE creates/removes, and the raw dirent_put /
 * dirent_insert slots never touch the parent row; under either, a
 * concurrent file create under D can still slip past this guard.
 *
 * Returns 0 when D is locked and empty, 1 when D's inode row is gone
 * (626: a prior remove already won), 2 when D has at least one entry,
 * -1 on an NDB error (left on the transaction for the caller to read).
 * ----------------------------------------------------------------------- */
static int rondb_txn_rmdir_guard(NdbTransaction *tx,
                                 NdbDictionary::Dictionary *dict,
                                 const NdbDictionary::Table *ino_tbl,
                                 const NdbDictionary::Table *dir_tbl,
                                 uint64_t dir_fileid)
{
    NdbOperation *lock_op;
    NdbRecAttr *a_type;
    const NdbDictionary::Index *ix;
    int next_rc;

    /* 1. Lock D's inode row exclusively (one NoCommit round trip). */
    lock_op = tx->getNdbOperation(ino_tbl);
    if (lock_op == nullptr) { return -1; }
    lock_op->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(lock_op, RONDB_INO_COL_FILEID, dir_fileid);
    a_type = lock_op->getValue(RONDB_INO_COL_TYPE, nullptr);
    if (a_type == nullptr) { return -1; }
    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        if (tx->getNdbError().code == 626) { return 1; }
        return -1;
    }
    if (lock_op->getNdbError().code == 626) { return 1; }
    if ((uint8_t)a_type->u_8_value() != (uint8_t)MDS_FTYPE_DIR) {
        std::fprintf(stderr,
            "ERROR: rmdir guard: inode %llu is not a directory\n",
            (unsigned long long)dir_fileid);
        return -1;
    }

    /* 2. Bounded probe: the first dirent with parent == D, if any.
     *    ix_dirents_parent_child is partition-pruned on the parent;
     *    a legacy cluster without the index falls back to a filtered
     *    table scan.  Either way one row per batch and we stop at the
     *    first result. */
    ix = rondb_resolve_index(dict, RONDB_IX_DIRENTS_PARENT_CHILD,
                             RONDB_TBL_DIRENTS);
    if (ix != nullptr) {
        NdbIndexScanOperation *iscan = tx->getNdbIndexScanOperation(ix);
        Uint64 p = (Uint64)dir_fileid;

        if (iscan == nullptr) { return -1; }
        /* (lock_mode, scan_flags, parallel, batch): one row per batch. */
        if (iscan->readTuples(NdbOperation::LM_CommittedRead, (Uint32)0,
                              (Uint32)0, (Uint32)1) != 0 ||
            iscan->setBound(RONDB_DIR_COL_PARENT,
                            NdbIndexScanOperation::BoundEQ, &p) != 0 ||
            iscan->getValue(RONDB_DIR_COL_CHILD_FID, nullptr) == nullptr) {
            return -1;
        }
        if (tx->execute(NdbTransaction::NoCommit) == -1) { return -1; }
        next_rc = iscan->nextResult(true);
        iscan->close();
    } else {
        NdbScanOperation *scan = tx->getNdbScanOperation(dir_tbl);

        if (scan == nullptr) { return -1; }
        if (scan->readTuples(NdbOperation::LM_CommittedRead, (Uint32)0,
                             (Uint32)0, (Uint32)1) != 0) {
            return -1;
        }
        {
            NdbScanFilter filter(scan);
            filter.begin(NdbScanFilter::AND);
            filter.eq(dir_tbl->getColumn(RONDB_DIR_COL_PARENT)->getColumnNo(),
                      (Uint64)dir_fileid);
            filter.end();
        }
        if (scan->getValue(RONDB_DIR_COL_CHILD_FID, nullptr) == nullptr) {
            return -1;
        }
        if (tx->execute(NdbTransaction::NoCommit) == -1) { return -1; }
        next_rc = scan->nextResult(true);
        scan->close();
    }
    if (next_rc == 0) { return 2; }   /* at least one entry under D */
    if (next_rc == 1) { return 0; }   /* end of scan: D is empty */
    return -1;
}

/* -----------------------------------------------------------------------
 * Atomic REMOVE (T2 -- single NDB transaction, multi-row)
 *
 * Deletes dirent + updates/deletes child inode + updates parent inode.
 * On final unlink (delete_child), stripe_maps + stripe_entries rows for
 * the child fileid are removed in the same NDB transaction.
 * A directory target is guarded by rondb_txn_rmdir_guard (NOTEMPTY ->
 * rc 3) and, having exactly one name, is always deleted outright:
 * delete_child is overridden for it.
 *
 * The caller's picture of the child (fileid, nlink) is a SNAPSHOT taken
 * outside this transaction, so both mutations are guarded at the data
 * node by interpreted programs -- no extra round trip on the common
 * path, and a stale snapshot can never delete the wrong row:
 *
 *   dirent   deleted only if child_fileid still equals the snapshot's
 *            fileid; otherwise the name was replaced (remove+create or
 *            rename-over) and the transaction aborts with 6002 -> rc 4.
 *   inode    final unlink (delete) only if nlink == 1; non-final
 *            (nlink -1) only if nlink != 1.  A link or another unlink
 *            that landed since the snapshot aborts with 6003 -> rc 5
 *            and the caller re-reads and decides again.
 *
 * fileids are never reused (per-thread batches off a monotonic counter),
 * so the fileid guard subsumes a generation guard.  Directories skip the
 * nlink guard: rondb_txn_rmdir_guard already holds their inode row.
 * ----------------------------------------------------------------------- */

/* interpret_exit_nok codes (NdbOperation reserves 6000-6999 and 626 for
 * user exit codes; 6001 is the create-time parent-type guard). */
static const Uint32 k_rm_dirent_mismatch = 6002;  /* name -> other fileid */
static const Uint32 k_rm_nlink_mismatch  = 6003;  /* nlink shape changed */

/* Interpreted equality guard: abort the operation with @nok_code unless
 * column @col_name of the row equals @expected (@len bytes in the
 * column's native layout).  Same program shape as the node-registry
 * epoch guard; must come after equal() and before any setValue(). */
static int rondb_emit_col_eq_guard(NdbOperation *op,
                                   const NdbDictionary::Table *tbl,
                                   const char *col_name,
                                   const void *expected, Uint32 len,
                                   Uint32 nok_code)
{
    const NdbDictionary::Column *col = tbl->getColumn(col_name);

    if (col == nullptr) { return -1; }
    if (op->branch_col_eq((Uint32)col->getColumnNo(), expected, len,
                          false, 0U) != 0 ||
        op->interpret_exit_nok(nok_code) != 0 ||
        op->def_label(0) < 0 ||
        op->interpret_exit_ok() != 0) {
        return -1;
    }
    return 0;
}

static int rondb_shim_ns_remove_once(void *handle,
                         uint64_t parent_fileid, const char *name,
                         uint64_t child_fileid,
                         const uint8_t *child_inode_buf, uint32_t child_ino_len,
                         int delete_child,
                         int32_t parent_nlink_delta,
                         uint32_t stripe_count,
                         const struct rondb_gc_row *gc_rows,
                         uint32_t gc_row_count,
                         uint32_t owner_mds_id)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ino_tbl, *dir_tbl;
    const NdbDictionary::Table *sm_hdr_tbl, *sm_ent_tbl;
    const NdbDictionary::Table *gc_tbl = nullptr;
    NdbTransaction *tx;
    NdbOperation *op_dirent, *op_child;
    NdbError err;
    struct mds_inode child_ino;
    uint32_t child_shard;
    uint32_t stripe_entry_count = stripe_count;
    uint8_t name_value[MDS_MAX_NAME + 2];
    uint32_t name_value_len = 0;
    int stripe_rc;

    if (state == nullptr || name == nullptr ||
        child_inode_buf == nullptr) {
        return -1;
    }
    /* Validate the fused GC rows BEFORE the transaction starts so a
     * malformed row can never abort a half-built remove txn. */
    if (gc_row_count > 0) {
        if (gc_rows == nullptr) { return -1; }
        for (uint32_t gi = 0; gi < gc_row_count; gi++) {
            if (gc_rows[gi].fh_len > MDS_NFS_FH_MAX ||
                (gc_rows[gi].fh_len > 0 &&
                 gc_rows[gi].nfs_fh == nullptr)) {
                return -1;
            }
        }
    }
    if (rondb_encode_varbinary_string(name, 1U,
                                      name_value, sizeof(name_value),
                                      &name_value_len) != 0) {
        return -1;
    }

    if (rondb_inode_deserialize(child_inode_buf, child_ino_len,
                                &child_ino, &child_shard) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    dir_tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (ino_tbl == nullptr || dir_tbl == nullptr) { return -1; }
    sm_hdr_tbl = dict->getTable(RONDB_TBL_STRIPE_MAPS);
    sm_ent_tbl = dict->getTable(RONDB_TBL_STRIPE_ENTRIES);
    if (gc_row_count > 0) {
        gc_tbl = dict->getTable(RONDB_TBL_GC_QUEUE);
        if (gc_tbl == nullptr) { return -1; }
    }

    /* v9: a single-stripe inode carries its DS entry inline -- there are no
     * mds_stripe_maps/entries rows to read the count from or to delete, so
     * skip both the stripe-count read and the stripe PK deletes below.
     * A directory has no stripe rows either. */
    const bool child_is_dir = (child_ino.type == MDS_FTYPE_DIR);
    const bool child_inline = child_is_dir ||
        (child_ino.flags & MDS_IFLAG_INLINE_STRIPE) != 0;

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, parent_fileid);
        tx = rondb_get_ndb(state)->startTransaction(dir_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        err = rondb_get_ndb(state)->getNdbError();
        if (err.code == 266 || err.code == 274) { return err.code; }
        return rondb_report_error(err, "ns_remove startTx");
    }

    if (child_is_dir) {
        int grc = rondb_txn_rmdir_guard(tx, dict, ino_tbl, dir_tbl,
                                        child_fileid);

        if (grc == 1) {
            /* Directory inode already gone: a prior remove committed
             * (duplicate / retransmitted RMDIR) -- idempotent success,
             * same as the 626 mapping at commit below. */
            rondb_get_ndb(state)->closeTransaction(tx);
            return 0;
        }
        if (grc == 2) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 3;   /* NOTEMPTY -- nothing was mutated */
        }
        if (grc != 0) { goto ns_remove_err; }
        /* A directory has exactly one name, so RMDIR is always its final
         * remove.  The caller derives delete_child from nlink (2 -> 1 for
         * a directory), which would leave an orphan nlink=1 inode row
         * that a stale filehandle keeps resolving; delete the row. */
        delete_child = 1;
    }

    if (!child_inline &&
        delete_child && sm_hdr_tbl != nullptr && sm_ent_tbl != nullptr &&
        stripe_entry_count == 0) {
        stripe_rc = rondb_txn_read_stripe_entry_count(
            tx, sm_hdr_tbl, child_fileid, &stripe_entry_count, &err);
        if (stripe_rc == -2) {
            goto ns_remove_err;
        }
        if (stripe_rc != 0) {
            goto ns_remove_err;
        }
    }

    /* 1. Delete dirent -- only while it still names the snapshot's
     *    child (6002 otherwise: the name was replaced under us). */
    op_dirent = tx->getNdbOperation(dir_tbl);
    if (op_dirent == nullptr) { goto ns_remove_err; }
    {
        const Uint64 expect_fid = (Uint64)child_fileid;

        if (op_dirent->interpretedDeleteTuple() != 0 ||
            rondb_equal_u64(op_dirent, RONDB_DIR_COL_PARENT,
                            parent_fileid) != 0 ||
            op_dirent->equal(RONDB_DIR_COL_NAME,
                             (const char *)name_value,
                             name_value_len) != 0 ||
            rondb_emit_col_eq_guard(op_dirent, dir_tbl,
                                    RONDB_DIR_COL_CHILD_FID,
                                    &expect_fid, sizeof(expect_fid),
                                    k_rm_dirent_mismatch) != 0) {
            goto ns_remove_err;
        }
    }

    /* 2. Child inode: delete or interpreted-update, each guarded by
     *    the LIVE nlink (6003 when the snapshot's shape is stale).
     *
     * For delete_child (the nlink==1 common case) we emit an
     * interpreted delete that only fires while nlink == 1: a link
     * that landed since the caller's read must not lose its inode.
     *
     * For the hardlink case (nlink > 1) we emit an
     * interpretedUpdateTuple that subtracts 1 from nlink, increments
     * the change counter, and stamps ctime -- all atomically at the
     * data node -- but only while nlink != 1: if another unlink made
     * this the last name, decrementing would leave a nameless nlink=0
     * row, so the caller must re-read and delete instead.  Symmetric
     * to the interpreted parent update used on ns_create.  Wins vs.
     * the previous full-row updateTuple:
     *   * No read-modify-write race with a concurrent setattr/link on
     *     the same inode (WAW lost-update gone).
     *   * Wire payload for the hardlink-remove case shrinks from the
     *     full 137-byte inode record to three atomic opcodes.
     *   * mtime is intentionally NOT touched -- POSIX says unlink()
     *     only updates ctime; the full updateTuple path was rewriting
     *     mtime from the caller's snapshot, which is harmless but
     *     wrong-shaped.
     *
     * A directory is deleted unguarded: rondb_txn_rmdir_guard holds
     * its row LM_Exclusive and proved it empty inside this transaction.
     *
     * The child_ino / child_shard deserialised from child_inode_buf
     * stay available for other future refinements; they are unused
     * on this path today. */
    op_child = tx->getNdbOperation(ino_tbl);
    if (op_child == nullptr) { goto ns_remove_err; }
    if (delete_child && child_is_dir) {
        op_child->deleteTuple();
        (void)rondb_equal_u64(op_child, RONDB_INO_COL_FILEID, child_fileid);
    } else if (delete_child) {
        const Uint32 final_nlink = 1;

        if (op_child->interpretedDeleteTuple() != 0 ||
            rondb_equal_u64(op_child, RONDB_INO_COL_FILEID,
                            child_fileid) != 0 ||
            rondb_emit_col_eq_guard(op_child, ino_tbl, RONDB_INO_COL_NLINK,
                                    &final_nlink, sizeof(final_nlink),
                                    k_rm_nlink_mismatch) != 0) {
            goto ns_remove_err;
        }
    } else {
        const NdbDictionary::Column *nlink_col =
            ino_tbl->getColumn(RONDB_INO_COL_NLINK);
        const Uint32 final_nlink = 1;
        struct timespec now;

        if (nlink_col == nullptr) { goto ns_remove_err; }
        if (op_child->interpretedUpdateTuple() != 0 ||
            rondb_equal_u64(op_child, RONDB_INO_COL_FILEID,
                            child_fileid) != 0 ||
            /* nlink == 1 -> label 0 -> exit_nok(6003). */
            op_child->branch_col_eq((Uint32)nlink_col->getColumnNo(),
                                    &final_nlink, sizeof(final_nlink),
                                    false, 0U) != 0 ||
            op_child->subValue(RONDB_INO_COL_NLINK, (Uint32)1) != 0 ||
            op_child->incValue(RONDB_INO_COL_CHANGE, (Uint64)1) != 0 ||
            op_child->interpret_exit_ok() != 0 ||
            op_child->def_label(0) < 0 ||
            op_child->interpret_exit_nok(k_rm_nlink_mismatch) != 0) {
            goto ns_remove_err;
        }
        clock_gettime(CLOCK_REALTIME, &now);
        (void)rondb_set_value_u64(op_child, RONDB_INO_COL_CTIME_SEC,
                                  (uint64_t)now.tv_sec);
        op_child->setValue(RONDB_INO_COL_CTIME_NSEC,
                           (Uint32)now.tv_nsec);
        (void)child_ino;
        (void)child_shard;
    }

    /* 3. Interpreted parent inode update (atomic nlink + change). */
    if (!(g_relax_dir_change && parent_nlink_delta == 0) &&
        rondb_interpreted_parent_update(tx, ino_tbl, parent_fileid,
                                        parent_nlink_delta) != 0) {
        goto ns_remove_err;
    }

    if (!child_inline &&
        delete_child && stripe_entry_count > 0 &&
        sm_hdr_tbl != nullptr && sm_ent_tbl != nullptr) {
        if (rondb_txn_append_stripe_pk_deletes(tx, sm_hdr_tbl, sm_ent_tbl,
                                               child_fileid,
                                               stripe_entry_count) != 0) {
            goto ns_remove_err;
        }
    }

    /* 4. Fused GC enqueue: insert the caller's pre-minted
     * mds_gc_queue rows in the SAME transaction as the namespace
     * remove.  A committed final unlink therefore always has its DS
     * objects queued -- the separate gc_enqueue commit (one NDB
     * round-trip per unique DS) and its crash window are gone.
     * Rows were validated before the transaction started; the same
     * varbinary encoding as rondb_shim_gc_enqueue applies.  NDB
     * copies attribute values at setValue() time, so the loop-local
     * encode buffer does not need to outlive the iteration. */
    for (uint32_t gi = 0; gi < gc_row_count; gi++) {
        uint8_t fh_enc[MDS_NFS_FH_MAX + 2];
        uint32_t fh_enc_len = 0;
        uint32_t fh_len = gc_rows[gi].fh_len;
        NdbOperation *gop;

        if (fh_len > 0) {
            if (rondb_encode_varbinary_value(gc_rows[gi].nfs_fh,
                                             fh_len, 1U,
                                             fh_enc, sizeof(fh_enc),
                                             &fh_enc_len) != 0) {
                goto ns_remove_err;
            }
        } else {
            fh_enc[0] = 0;
            fh_enc_len = 1;
        }

        gop = tx->getNdbOperation(gc_tbl);
        if (gop == nullptr) { goto ns_remove_err; }
        gop->insertTuple();
        (void)rondb_set_value_u64(gop, RONDB_GC_COL_SEQ,
                                  gc_rows[gi].gc_seq);
        (void)rondb_set_value_u64(gop, RONDB_GC_COL_FILEID,
                                  child_fileid);
        gop->setValue(RONDB_GC_COL_DS_ID, (Uint32)gc_rows[gi].ds_id);
        gop->setValue(RONDB_GC_COL_NFS_FH_LEN, (Uint32)fh_len);
        gop->setValue(RONDB_GC_COL_NFS_FH,
                      (const char *)fh_enc, fh_enc_len);
        gop->setValue(RONDB_GC_COL_OWNER_MDS, (Uint32)owner_mds_id);
        /* Column-guarded, mirroring rondb_shim_gc_enqueue. */
        if (gc_tbl->getColumn(RONDB_GC_COL_SWEEP_HINT) != nullptr) {
            gop->setValue(RONDB_GC_COL_SWEEP_HINT,
                          (Uint32)gc_rows[gi].sweep_hint);
        }
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        const NdbOperation *failed_op = tx->getNdbErrorOperation();

        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 266 || err.code == 274) { return err.code; }
        /* Guard verdicts (nothing was mutated: the whole transaction
         * aborted at the data node). */
        if (err.code == k_rm_dirent_mismatch) { return 4; }
        if (err.code == k_rm_nlink_mismatch) { return 5; }
        /* 626 "Tuple did not exist" on the DIRENT: the name (and,
         * atomically with it, the child inode / stripe / parent rows)
         * was already removed by a prior committed ns_remove -- a
         * duplicate or retransmitted REMOVE, seen on the referral path
         * under a concurrent -N cross-client delete storm. The unlink
         * post-condition (name absent) already holds, so this is an
         * idempotent success, not an I/O error. Mirrors the idempotency
         * ds_gc already relies on and stops the client-visible
         * "unlink() failed" reports without leaving orphaned state.
         * Fused GC rows (if any) were aborted with the transaction;
         * the earlier winning remove already queued its own.
         *
         * 626 on any OTHER operation (the dirent is still there but
         * the inode it names is gone) is a stale plan, not a replay:
         * report rc 4 so the caller re-resolves the name. */
        if (err.code == 626) {
            return (failed_op == op_dirent) ? 0 : 4;
        }
        return rondb_report_error(err, "ns_remove commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;

ns_remove_err:
    err = tx->getNdbError();
    rondb_get_ndb(state)->closeTransaction(tx);
    if (err.code == 266 || err.code == 274) { return err.code; }
    if (err.code == 626) { return 0; }  /* already gone: idempotent */
    return rondb_report_error(err, "ns_remove op");
}

int rondb_shim_ns_remove(void *handle,
                         uint64_t parent_fileid, const char *name,
                         uint64_t child_fileid,
                         const uint8_t *child_inode_buf, uint32_t child_ino_len,
                         int delete_child,
                         int32_t parent_nlink_delta,
                         uint32_t stripe_count)
{
    return rondb_shim_ns_remove_gc(handle, parent_fileid, name,
                                   child_fileid, child_inode_buf,
                                   child_ino_len, delete_child,
                                   parent_nlink_delta, stripe_count,
                                   nullptr, 0, 0);
}

int rondb_shim_ns_remove_gc(void *handle,
                            uint64_t parent_fileid, const char *name,
                            uint64_t child_fileid,
                            const uint8_t *child_inode_buf,
                            uint32_t child_ino_len,
                            int delete_child,
                            int32_t parent_nlink_delta,
                            uint32_t stripe_count,
                            const struct rondb_gc_row *gc_rows,
                            uint32_t gc_row_count,
                            uint32_t owner_mds_id)
{
    for (int attempt = 0; attempt < NDB_RETRY_MAX; attempt++) {
        int rc = rondb_shim_ns_remove_once(
                handle, parent_fileid, name,
                child_fileid, child_inode_buf, child_ino_len,
                delete_child, parent_nlink_delta, stripe_count,
                gc_rows, gc_row_count, owner_mds_id);
        if (rc == 0) { return 0; }
        if (rc != 266 && rc != 274) { return rc; }
        struct timespec _ts;
        _ts.tv_sec  = 0;
        _ts.tv_nsec = (long)(NDB_RETRY_DELAY_US * (attempt + 1)
                             + rondb_retry_jitter_us()) * 1000L;
        nanosleep(&_ts, nullptr);
    }
    return -2;  /* exhausted retries — signal MDS_ERR_BUSY to caller */
}

/* -----------------------------------------------------------------------
 * Atomic RENAME (T2 -- single NDB transaction, multi-row)
 *
 * Option A (single-cluster model): any MDS executes the rename
 * directly as one NDB transaction.  No MDS-level 2PC.
 *
 * Operations (all batched before one execute(Commit)):
 *   0. If the overwritten destination is a directory: lock its inode
 *      row and probe its emptiness (rondb_txn_rmdir_guard, NoCommit)
 *   1. Delete src dirent
 *   2. Write dst dirent
 *   3. Update src parent inode
 *   4. Update dst parent inode (if cross-dir)
 *   5. Update src child inode (ctime, change; parent_fileid for cross-dir)
 *   6. If overwrite: update/delete dst child inode.  A directory
 *      victim has exactly one name and is always deleted.
 *
 * The caller resolved source and destination OUTSIDE this transaction,
 * so -- as in rondb_shim_ns_remove_once -- every mutation that depends
 * on that snapshot is guarded at the data node, with no extra round
 * trip on the common path:
 *   src dirent   interpreted delete only while child_fileid == the
 *                source the caller resolved (6002)
 *   dst dirent   no victim: insertTuple, so a name that appeared since
 *                the prologue is a PK conflict (630); victim:
 *                interpreted update only while child_fileid == the
 *                victim the caller resolved (6002)
 *   victim inode final unlink: interpreted delete only while nlink == 1;
 *                kept (hard link / keep-orphan): interpreted decrement
 *                only while nlink == the count the plan was derived
 *                from (6003).  A directory victim is locked and proven
 *                empty by the rmdir guard instead.
 *   src child    interpreted ctime/change(/parent) update -- never the
 *                full-row rewrite from the snapshot the previous shape
 *                did, which lost a concurrent LINK's nlink bump.
 * Any guard failure aborts the whole transaction with nothing mutated
 * and is reported as rc 4: the caller re-resolves and tries again.
 *
 * TC locality hint: src_parent (majority of ops touch that partition).
 * ----------------------------------------------------------------------- */

int rondb_shim_rename(void *handle,
                     uint64_t src_parent, const char *src_name,
                     uint64_t dst_parent, const char *dst_name,
                     int32_t src_parent_nlink_delta,
                     int32_t dst_parent_nlink_delta,
                     const uint8_t *src_child_buf, uint32_t sc_len,
                     uint64_t src_child_fid, uint8_t src_child_type,
                     int dst_exists,
                     const uint8_t *dst_child_buf, uint32_t dc_len,
                     uint64_t dst_child_fid, uint8_t dst_child_type,
                     int delete_dst_child)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ino_tbl, *dir_tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    struct mds_inode sc_ino, dc_ino;
    uint32_t sc_shard, dc_shard;
    bool cross_dir;
    bool dst_is_dir;
    uint8_t src_name_value[MDS_MAX_NAME + 2];
    uint8_t dst_name_value[MDS_MAX_NAME + 2];
    uint32_t src_name_value_len = 0;
    uint32_t dst_name_value_len = 0;

    if (state == nullptr || src_name == nullptr || dst_name == nullptr ||
        src_child_buf == nullptr) {
        return -1;
    }
    dst_is_dir = (dst_exists != 0 &&
                  dst_child_type == (uint8_t)MDS_FTYPE_DIR);
    if (dst_is_dir) {
        delete_dst_child = 1;   /* one name: replacing it deletes it */
    }
    if (rondb_encode_varbinary_string(src_name, 1U,
                                      src_name_value, sizeof(src_name_value),
                                      &src_name_value_len) != 0 ||
        rondb_encode_varbinary_string(dst_name, 1U,
                                      dst_name_value, sizeof(dst_name_value),
                                      &dst_name_value_len) != 0) {
        return -1;
    }

    cross_dir = (src_parent != dst_parent);

    /* Deserialise inode buffers (only child inodes; parent updates
     * are now handled by interpreted atomic operations). */
    if (rondb_inode_deserialize(src_child_buf, sc_len,
                                &sc_ino, &sc_shard) != 0) {
        return -1;
    }
    /* A victim that keeps its row is described by dst_child_buf (its
     * post-rename nlink and flags); step 6 derives its guard from it. */
    if (dst_exists && !delete_dst_child) {
        if (dst_child_buf == nullptr ||
            rondb_inode_deserialize(dst_child_buf, dc_len,
                                    &dc_ino, &dc_shard) != 0) {
            return -1;
        }
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    ino_tbl = dict->getTable(RONDB_TBL_INODES);
    dir_tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (ino_tbl == nullptr || dir_tbl == nullptr) { return -1; }

    /* TC hint on src_parent partition. */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, src_parent);
        tx = rondb_get_ndb(state)->startTransaction(dir_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "rename startTx");
    }

    /* 0. Directory victim: emptiness is decided here, under the
     *    victim's exclusive row lock, in the transaction that replaces
     *    it (C3) -- see rondb_txn_rmdir_guard for the locking
     *    argument.  Nothing below has been defined yet, so the guard's
     *    NoCommit rounds carry only its own reads. */
    if (dst_is_dir) {
        int grc = rondb_txn_rmdir_guard(tx, dict, ino_tbl, dir_tbl,
                                        dst_child_fid);

        if (grc != 0) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            if (grc == 2) { return 3; }   /* NOTEMPTY */
            /* 1: the victim's inode row vanished since the caller
             * resolved it (a concurrent remove/rename won); the
             * caller's plan is stale -- re-resolve and retry. */
            if (grc == 1 || rondb_is_temporary(err)) { return -2; }
            return rondb_report_error(err, "rename rmdir guard");
        }
    }

    /* 1. Delete src dirent -- only while it still names the source
     *    the caller resolved. */
    op = tx->getNdbOperation(dir_tbl);
    if (op == nullptr) { goto rename_err; }
    {
        const Uint64 expect_src = (Uint64)src_child_fid;

        if (op->interpretedDeleteTuple() != 0 ||
            rondb_equal_u64(op, RONDB_DIR_COL_PARENT, src_parent) != 0 ||
            op->equal(RONDB_DIR_COL_NAME,
                      (const char *)src_name_value,
                      src_name_value_len) != 0 ||
            rondb_emit_col_eq_guard(op, dir_tbl, RONDB_DIR_COL_CHILD_FID,
                                    &expect_src, sizeof(expect_src),
                                    k_rm_dirent_mismatch) != 0) {
            goto rename_err;
        }
    }

    /* 2. Dst dirent.  No victim: insert, so a destination that appeared
     *    since the prologue is a PK conflict, not a silent overwrite of
     *    a name (and inode) the caller never saw.  Victim: update only
     *    while the row still names the victim the caller resolved, so
     *    a replaced victim is never repointed (nor its inode deleted
     *    in step 6). */
    op = tx->getNdbOperation(dir_tbl);
    if (op == nullptr) { goto rename_err; }
    if (dst_exists == 0) {
        if (op->insertTuple() != 0 ||
            rondb_equal_u64(op, RONDB_DIR_COL_PARENT, dst_parent) != 0 ||
            op->equal(RONDB_DIR_COL_NAME,
                      (const char *)dst_name_value,
                      dst_name_value_len) != 0) {
            goto rename_err;
        }
    } else {
        const Uint64 expect_dst = (Uint64)dst_child_fid;

        if (op->interpretedUpdateTuple() != 0 ||
            rondb_equal_u64(op, RONDB_DIR_COL_PARENT, dst_parent) != 0 ||
            op->equal(RONDB_DIR_COL_NAME,
                      (const char *)dst_name_value,
                      dst_name_value_len) != 0 ||
            rondb_emit_col_eq_guard(op, dir_tbl, RONDB_DIR_COL_CHILD_FID,
                                    &expect_dst, sizeof(expect_dst),
                                    k_rm_dirent_mismatch) != 0) {
            goto rename_err;
        }
    }
    (void)rondb_set_value_u64(op, RONDB_DIR_COL_CHILD_FID, src_child_fid);
    op->setValue(RONDB_DIR_COL_CHILD_TYPE, (Uint32)src_child_type);

    /* 3. Interpreted src parent inode update (atomic nlink + change). */
    if (rondb_interpreted_parent_update(tx, ino_tbl, src_parent,
                                        src_parent_nlink_delta) != 0) {
        goto rename_err;
    }

    /* 4. Interpreted dst parent inode update (if cross-directory). */
    if (cross_dir) {
        if (rondb_interpreted_parent_update(tx, ino_tbl, dst_parent,
                                            dst_parent_nlink_delta) != 0) {
            goto rename_err;
        }
    }

    /* 5. Src child inode: ctime + change (+ parent_fileid when it moves
     *    between directories), applied at the data node.  POSIX
     *    rename(2) touches ctime only; nothing else of the row is
     *    rename's to write. */
    op = tx->getNdbOperation(ino_tbl);
    if (op == nullptr) { goto rename_err; }
    {
        struct timespec now;

        if (op->interpretedUpdateTuple() != 0 ||
            rondb_equal_u64(op, RONDB_INO_COL_FILEID, src_child_fid) != 0 ||
            op->incValue(RONDB_INO_COL_CHANGE, (Uint64)1) != 0) {
            goto rename_err;
        }
        clock_gettime(CLOCK_REALTIME, &now);
        (void)rondb_set_value_u64(op, RONDB_INO_COL_CTIME_SEC,
                                  (uint64_t)now.tv_sec);
        op->setValue(RONDB_INO_COL_CTIME_NSEC, (Uint32)now.tv_nsec);
        if (cross_dir) {
            (void)rondb_set_value_u64(op, RONDB_INO_COL_PARENT, dst_parent);
        }
        (void)sc_ino;
        (void)sc_shard;
    }

    /* 6. Overwrite: update or delete dst child inode. */
    if (dst_exists) {
        op = tx->getNdbOperation(ino_tbl);
        if (op == nullptr) { goto rename_err; }
        if (dst_is_dir) {
            /* Locked and proven empty by the rmdir guard above. */
            op->deleteTuple();
            (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, dst_child_fid);
        } else if (delete_dst_child) {
            const Uint32 final_nlink = 1;

            if (op->interpretedDeleteTuple() != 0 ||
                rondb_equal_u64(op, RONDB_INO_COL_FILEID,
                                dst_child_fid) != 0 ||
                rondb_emit_col_eq_guard(op, ino_tbl, RONDB_INO_COL_NLINK,
                                        &final_nlink, sizeof(final_nlink),
                                        k_rm_nlink_mismatch) != 0) {
                goto rename_err;
            }
        } else {
            /* The victim keeps its row: a hard link loses one name
             * (nlink n -> n-1) or the last link becomes a keep-orphan
             * (nlink 1 -> 0 + MDS_IFLAG_UNLINK_ORPHAN, set by the
             * caller in dc_ino.flags).  The caller derived that plan
             * from nlink == dc_ino.nlink + 1; refuse when the live
             * count moved. */
            const NdbDictionary::Column *nlink_col =
                ino_tbl->getColumn(RONDB_INO_COL_NLINK);
            const Uint32 expect_nlink = (Uint32)dc_ino.nlink + 1U;
            struct timespec now;

            if (nlink_col == nullptr) { goto rename_err; }
            if (op->interpretedUpdateTuple() != 0 ||
                rondb_equal_u64(op, RONDB_INO_COL_FILEID,
                                dst_child_fid) != 0 ||
                op->branch_col_eq((Uint32)nlink_col->getColumnNo(),
                                  &expect_nlink, sizeof(expect_nlink),
                                  false, 0U) != 0 ||
                op->interpret_exit_nok(k_rm_nlink_mismatch) != 0 ||
                op->def_label(0) < 0 ||
                op->subValue(RONDB_INO_COL_NLINK, (Uint32)1) != 0 ||
                op->incValue(RONDB_INO_COL_CHANGE, (Uint64)1) != 0 ||
                op->interpret_exit_ok() != 0) {
                goto rename_err;
            }
            clock_gettime(CLOCK_REALTIME, &now);
            (void)rondb_set_value_u64(op, RONDB_INO_COL_CTIME_SEC,
                                      (uint64_t)now.tv_sec);
            op->setValue(RONDB_INO_COL_CTIME_NSEC, (Uint32)now.tv_nsec);
            if ((dc_ino.flags & MDS_IFLAG_UNLINK_ORPHAN) != 0U) {
                op->setValue(RONDB_INO_COL_FLAGS, (Uint32)dc_ino.flags);
            }
            (void)dc_shard;
        }
    }

    /* Commit all operations atomically. */
    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (rondb_is_temporary(err)) { return -2; }
        /* The caller's plan no longer matches the store; nothing was
         * mutated.  Guard verdicts (6002 / 6003), a row the plan relies
         * on that is gone (626: source name, victim name or an inode),
         * or a destination that appeared under a no-victim plan (630,
         * the insert's PK conflict).  The caller re-resolves. */
        if (err.code == k_rm_dirent_mismatch ||
            err.code == k_rm_nlink_mismatch ||
            err.code == 626 ||
            err.classification == NdbError::ConstraintViolation) {
            return 4;
        }
        return rondb_report_error(err, "rename commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;

rename_err:
    err = tx->getNdbError();
    rondb_get_ndb(state)->closeTransaction(tx);
    if (rondb_is_temporary(err)) { return -2; }
    return rondb_report_error(err, "rename op");
}

/* -----------------------------------------------------------------------
 * Stage E -- namespace intent lock operations.
 *
 * Acquire = create/update a resource row plus a per-holder row.
 * Release = delete a holder row and shrink/remove the resource row.
 * Test    = readTuple of the aggregate resource row.
 * ----------------------------------------------------------------------- */

static int rondb_shim_lock_acquire_once(void *handle,
                                        uint64_t partition_hint,
                                        uint8_t resource_class,
                                        const uint8_t *resource_key,
                                        uint32_t key_len,
                                        uint8_t lock_mode,
                                        uint32_t owner_mds_id,
                                        uint64_t owner_epoch,
                                        uint64_t fencing_epoch,
                                        uint32_t ttl_ms)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *res_tbl;
    const NdbDictionary::Table *holder_tbl;
    NdbTransaction *tx;
    NdbOperation *res_read;
    NdbOperation *holder_read;
    NdbRecAttr *res_part_hint_attr;
    NdbRecAttr *res_mode_attr;
    NdbRecAttr *res_holder_count_attr;
    NdbRecAttr *res_owner_mds_attr;
    NdbRecAttr *res_owner_epoch_attr;
    NdbRecAttr *res_fence_attr;
    NdbRecAttr *res_ttl_attr;
    NdbRecAttr *holder_mode_attr;
    NdbError err;
    NdbError res_read_err;
    NdbError holder_read_err;
    bool res_exists;
    bool holder_exists;
    uint64_t now_ns;
    uint64_t expected_part_hint = 0;
    uint64_t stored_part_hint = 0;
    uint8_t resource_key_value[RONDB_LOCK_KEY_MAX + 2];
    uint32_t resource_key_value_len = 0;
    uint64_t res_owner_epoch = 0;
    uint64_t res_fence = 0;
    uint32_t res_holder_count = 0;
    uint32_t res_owner_mds = 0;
    uint32_t res_ttl = 0;
    uint8_t res_mode = 0;
    uint8_t holder_mode = 0;

    if (state == nullptr || resource_key == nullptr || key_len == 0 ||
        key_len > RONDB_LOCK_KEY_MAX || !rondb_lock_mode_valid(lock_mode)) {
        return -1;
    }
    if (rondb_lock_partition_hint_from_key(resource_class, resource_key,
                                           key_len, &expected_part_hint) != 0 ||
        expected_part_hint != partition_hint) {
        std::fprintf(stderr,
                     "ERROR: lock_acquire received invalid partition_hint for "
                     "resource_class=%u\n",
                     (unsigned)resource_class);
        return -1;
    }
    if (rondb_encode_varbinary_value(resource_key, key_len, 2U,
                                     resource_key_value,
                                     sizeof(resource_key_value),
                                     &resource_key_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    res_tbl = dict->getTable(RONDB_TBL_NS_LOCKS);
    holder_tbl = dict->getTable(RONDB_TBL_NS_LOCK_HOLDERS);
    if (res_tbl == nullptr || holder_tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "lock_acquire startTx");
    }

    res_read = tx->getNdbOperation(res_tbl);
    if (res_read == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_acquire getResRead");
    }
    res_read->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(res_read, RONDB_LK_COL_PART_HINT, partition_hint);
    res_read->equal(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    res_read->equal(RONDB_LK_COL_RES_KEY,
                    (const char *)resource_key_value,
                    resource_key_value_len);
    res_part_hint_attr = res_read->getValue(RONDB_LK_COL_PART_HINT, nullptr);
    res_mode_attr = res_read->getValue(RONDB_LK_COL_LOCK_MODE, nullptr);
    res_holder_count_attr = res_read->getValue(RONDB_LK_COL_HOLDER_COUNT, nullptr);
    res_owner_mds_attr = res_read->getValue(RONDB_LK_COL_OWNER_MDS, nullptr);
    res_owner_epoch_attr = res_read->getValue(RONDB_LK_COL_OWNER_EPOCH, nullptr);
    res_fence_attr = res_read->getValue(RONDB_LK_COL_FENCE_EPOCH, nullptr);
    res_ttl_attr = res_read->getValue(RONDB_LK_COL_TTL_MS, nullptr);

    holder_read = tx->getNdbOperation(holder_tbl);
    if (holder_read == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_acquire getHolderRead");
    }
    holder_read->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(holder_read, RONDB_LK_COL_PART_HINT, partition_hint);
    holder_read->equal(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    holder_read->equal(RONDB_LK_COL_RES_KEY,
                       (const char *)resource_key_value,
                       resource_key_value_len);
    holder_read->equal(RONDB_LK_COL_OWNER_MDS, owner_mds_id);
    (void)rondb_equal_u64(holder_read, RONDB_LK_COL_OWNER_EPOCH, owner_epoch);
    holder_mode_attr = holder_read->getValue(RONDB_LK_COL_LOCK_MODE, nullptr);

    if (res_part_hint_attr == nullptr || res_mode_attr == nullptr ||
        res_holder_count_attr == nullptr || res_owner_mds_attr == nullptr ||
        res_owner_epoch_attr == nullptr || res_fence_attr == nullptr ||
        res_ttl_attr == nullptr || holder_mode_attr == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_acquire getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit, NdbOperation::AO_IgnoreError) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_acquire readPhase");
    }

    res_read_err = res_read->getNdbError();
    holder_read_err = holder_read->getNdbError();
    res_exists = !rondb_lock_row_not_found(res_read_err);
    holder_exists = !rondb_lock_row_not_found(holder_read_err);

    if (res_read_err.code != 0 && !rondb_lock_row_not_found(res_read_err)) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(res_read_err, "lock_acquire resourceRead");
    }
    if (holder_read_err.code != 0 && !rondb_lock_row_not_found(holder_read_err)) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(holder_read_err, "lock_acquire holderRead");
    }

    if (res_exists) {
        stored_part_hint = res_part_hint_attr->u_64_value();
        res_mode = (uint8_t)res_mode_attr->u_8_value();
        res_holder_count = res_holder_count_attr->u_32_value();
        res_owner_mds = res_owner_mds_attr->u_32_value();
        res_owner_epoch = res_owner_epoch_attr->u_64_value();
        res_fence = res_fence_attr->u_64_value();
        res_ttl = res_ttl_attr->u_32_value();

        if (stored_part_hint != partition_hint) {
            std::fprintf(stderr,
                         "ERROR: lock_acquire partition_hint mismatch for "
                         "resource_class=%u\n",
                         (unsigned)resource_class);
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
        if (!rondb_lock_mode_valid(res_mode) || res_holder_count == 0U) {
            std::fprintf(stderr,
                         "ERROR: lock_acquire observed invalid resource row "
                         "state for resource_class=%u\n",
                         (unsigned)resource_class);
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
        if (res_mode == RONDB_LOCK_MODE_EXCLUSIVE) {
            if (res_holder_count != 1U) {
                std::fprintf(stderr,
                             "ERROR: lock_acquire observed invalid exclusive "
                             "resource row for resource_class=%u\n",
                             (unsigned)resource_class);
                rondb_get_ndb(state)->closeTransaction(tx);
                return -1;
            }
        } else if (res_owner_mds != 0U || res_owner_epoch != 0ULL) {
            std::fprintf(stderr,
                         "ERROR: shared resource row carried exclusive owner "
                         "identity for resource_class=%u\n",
                         (unsigned)resource_class);
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
    }

    if (holder_exists) {
        holder_mode = (uint8_t)holder_mode_attr->u_8_value();
        if (!res_exists) {
            std::fprintf(stderr,
                         "ERROR: lock_acquire saw holder row without resource row\n");
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
        if (holder_mode != lock_mode || res_mode != lock_mode) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1;
        }
        if (res_mode == RONDB_LOCK_MODE_EXCLUSIVE &&
            (res_owner_mds != owner_mds_id || res_owner_epoch != owner_epoch)) {
            std::fprintf(stderr,
                         "ERROR: exclusive resource owner does not match holder row\n");
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
    }

    if (rondb_now_ns(&now_ns) != 0) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }

    if (!res_exists) {
        uint32_t resource_owner_mds =
            (lock_mode == RONDB_LOCK_MODE_EXCLUSIVE) ? owner_mds_id : 0U;
        uint64_t resource_owner_epoch =
            (lock_mode == RONDB_LOCK_MODE_EXCLUSIVE) ? owner_epoch : 0ULL;

        if (rondb_add_lock_resource_insert(tx, res_tbl, partition_hint,
                                           resource_class, resource_key_value,
                                           resource_key_value_len,
                                           lock_mode, 1U, resource_owner_mds,
                                           resource_owner_epoch, fencing_epoch,
                                           now_ns, ttl_ms) != 0 ||
            rondb_add_lock_holder_insert(tx, holder_tbl, partition_hint,
                                         resource_class, resource_key_value,
                                         resource_key_value_len,
                                         lock_mode, owner_mds_id, owner_epoch,
                                         fencing_epoch, now_ns, ttl_ms) != 0) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "lock_acquire insertPhase");
        }
    } else if (holder_exists) {
        uint64_t resource_fence = fencing_epoch;
        uint32_t resource_ttl = ttl_ms;
        uint32_t resource_owner_mds = owner_mds_id;
        uint64_t resource_owner_epoch = owner_epoch;

        if (lock_mode == RONDB_LOCK_MODE_SHARED) {
            resource_fence = rondb_u64_max(res_fence, fencing_epoch);
            resource_ttl = rondb_u32_max(res_ttl, ttl_ms);
            resource_owner_mds = 0U;
            resource_owner_epoch = 0ULL;
        }

        if (rondb_add_lock_holder_update(tx, holder_tbl, partition_hint,
                                         resource_class, resource_key_value,
                                         resource_key_value_len,
                                         lock_mode, owner_mds_id, owner_epoch,
                                         fencing_epoch, now_ns, ttl_ms) != 0 ||
            rondb_add_lock_resource_update(tx, res_tbl, partition_hint,
                                           resource_class, resource_key_value,
                                           resource_key_value_len,
                                           lock_mode, res_holder_count,
                                           resource_owner_mds,
                                           resource_owner_epoch,
                                           resource_fence, now_ns,
                                           resource_ttl) != 0) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "lock_acquire renewPhase");
        }
    } else if (lock_mode == RONDB_LOCK_MODE_SHARED &&
               res_mode == RONDB_LOCK_MODE_SHARED) {
        if (rondb_add_lock_resource_update(tx, res_tbl, partition_hint,
                                           resource_class, resource_key_value,
                                           resource_key_value_len,
                                           RONDB_LOCK_MODE_SHARED,
                                           res_holder_count + 1U, 0U, 0ULL,
                                           rondb_u64_max(res_fence, fencing_epoch),
                                           now_ns,
                                           rondb_u32_max(res_ttl, ttl_ms)) != 0 ||
            rondb_add_lock_holder_insert(tx, holder_tbl, partition_hint,
                                         resource_class, resource_key_value,
                                         resource_key_value_len,
                                         RONDB_LOCK_MODE_SHARED,
                                         owner_mds_id, owner_epoch,
                                         fencing_epoch, now_ns, ttl_ms) != 0) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "lock_acquire sharedJoinPhase");
        }
    } else {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1;
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::ConstraintViolation) {
            return 2;
        }
        return rondb_report_error(err, "lock_acquire commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_lock_acquire(void *handle,
                            uint64_t partition_hint,
                            uint8_t resource_class,
                            const uint8_t *resource_key, uint32_t key_len,
                            uint8_t lock_mode,
                            uint32_t owner_mds_id, uint64_t owner_epoch,
                            uint64_t fencing_epoch,
                            uint32_t ttl_ms)
{
    int attempt;

    for (attempt = 0; attempt < 4; attempt++) {
        int rc = rondb_shim_lock_acquire_once(handle, partition_hint,
                                              resource_class, resource_key,
                                              key_len, lock_mode, owner_mds_id,
                                              owner_epoch, fencing_epoch,
                                              ttl_ms);
        if (rc != 2) {
            return rc;
        }
    }

    return 1;
}

int rondb_shim_lock_release(void *handle,
                            uint8_t resource_class,
                            const uint8_t *resource_key, uint32_t key_len,
                            uint32_t owner_mds_id, uint64_t owner_epoch)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *res_tbl;
    const NdbDictionary::Table *holder_tbl;
    NdbTransaction *tx;
    NdbOperation *res_read;
    NdbOperation *holder_read;
    NdbRecAttr *res_part_hint_attr;
    NdbRecAttr *res_mode_attr;
    NdbRecAttr *res_holder_count_attr;
    NdbRecAttr *res_owner_mds_attr;
    NdbRecAttr *res_owner_epoch_attr;
    NdbRecAttr *res_fence_attr;
    NdbRecAttr *res_granted_attr;
    NdbRecAttr *res_ttl_attr;
    NdbError err;
    NdbError res_read_err;
    NdbError holder_read_err;
    bool res_exists;
    bool holder_exists;
    uint64_t partition_hint = 0;
    uint8_t resource_key_value[RONDB_LOCK_KEY_MAX + 2];
    uint32_t resource_key_value_len = 0;
    uint64_t res_owner_epoch = 0;
    uint64_t res_fence = 0;
    uint64_t res_granted_at = 0;
    uint32_t res_holder_count = 0;
    uint32_t res_owner_mds = 0;
    uint32_t res_ttl = 0;
    uint8_t res_mode = 0;

    if (state == nullptr || resource_key == nullptr || key_len == 0 ||
        key_len > RONDB_LOCK_KEY_MAX) {
        return -1;
    }
    if (rondb_lock_partition_hint_from_key(resource_class, resource_key,
                                           key_len, &partition_hint) != 0) {
        std::fprintf(stderr,
                     "ERROR: lock_release received invalid resource key for "
                     "resource_class=%u\n",
                     (unsigned)resource_class);
        return -1;
    }
    if (rondb_encode_varbinary_value(resource_key, key_len, 2U,
                                     resource_key_value,
                                     sizeof(resource_key_value),
                                     &resource_key_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    res_tbl = dict->getTable(RONDB_TBL_NS_LOCKS);
    holder_tbl = dict->getTable(RONDB_TBL_NS_LOCK_HOLDERS);
    if (res_tbl == nullptr || holder_tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "lock_release startTx");
    }

    res_read = tx->getNdbOperation(res_tbl);
    if (res_read == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_release getResRead");
    }
    res_read->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(res_read, RONDB_LK_COL_PART_HINT, partition_hint);
    res_read->equal(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    res_read->equal(RONDB_LK_COL_RES_KEY,
                    (const char *)resource_key_value,
                    resource_key_value_len);
    res_part_hint_attr = res_read->getValue(RONDB_LK_COL_PART_HINT, nullptr);
    res_mode_attr = res_read->getValue(RONDB_LK_COL_LOCK_MODE, nullptr);
    res_holder_count_attr = res_read->getValue(RONDB_LK_COL_HOLDER_COUNT, nullptr);
    res_owner_mds_attr = res_read->getValue(RONDB_LK_COL_OWNER_MDS, nullptr);
    res_owner_epoch_attr = res_read->getValue(RONDB_LK_COL_OWNER_EPOCH, nullptr);
    res_fence_attr = res_read->getValue(RONDB_LK_COL_FENCE_EPOCH, nullptr);
    res_granted_attr = res_read->getValue(RONDB_LK_COL_GRANTED_AT, nullptr);
    res_ttl_attr = res_read->getValue(RONDB_LK_COL_TTL_MS, nullptr);

    holder_read = tx->getNdbOperation(holder_tbl);
    if (holder_read == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_release getHolderRead");
    }
    holder_read->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(holder_read, RONDB_LK_COL_PART_HINT, partition_hint);
    holder_read->equal(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    holder_read->equal(RONDB_LK_COL_RES_KEY,
                       (const char *)resource_key_value,
                       resource_key_value_len);
    holder_read->equal(RONDB_LK_COL_OWNER_MDS, owner_mds_id);
    (void)rondb_equal_u64(holder_read, RONDB_LK_COL_OWNER_EPOCH, owner_epoch);

    if (res_part_hint_attr == nullptr || res_mode_attr == nullptr ||
        res_holder_count_attr == nullptr || res_owner_mds_attr == nullptr ||
        res_owner_epoch_attr == nullptr || res_fence_attr == nullptr ||
        res_granted_attr == nullptr || res_ttl_attr == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_release getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit, NdbOperation::AO_IgnoreError) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_release readPhase");
    }

    res_read_err = res_read->getNdbError();
    holder_read_err = holder_read->getNdbError();
    res_exists = !rondb_lock_row_not_found(res_read_err);
    holder_exists = !rondb_lock_row_not_found(holder_read_err);

    if (res_read_err.code != 0 && !rondb_lock_row_not_found(res_read_err)) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(res_read_err, "lock_release resourceRead");
    }
    if (holder_read_err.code != 0 &&
        !rondb_lock_row_not_found(holder_read_err)) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(holder_read_err, "lock_release holderRead");
    }

    if (!holder_exists) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 0;
    }
    if (!res_exists) {
        rondb_get_ndb(state)->closeTransaction(tx);
        std::fprintf(stderr,
                     "ERROR: lock_release saw holder row without resource row\n");
        return -1;
    }

    partition_hint = res_part_hint_attr->u_64_value();
    res_mode = (uint8_t)res_mode_attr->u_8_value();
    res_holder_count = res_holder_count_attr->u_32_value();
    res_owner_mds = res_owner_mds_attr->u_32_value();
    res_owner_epoch = res_owner_epoch_attr->u_64_value();
    res_fence = res_fence_attr->u_64_value();
    res_granted_at = res_granted_attr->u_64_value();
    res_ttl = res_ttl_attr->u_32_value();

    if (!rondb_lock_mode_valid(res_mode) || res_holder_count == 0U) {
        rondb_get_ndb(state)->closeTransaction(tx);
        std::fprintf(stderr,
                     "ERROR: lock_release observed invalid resource row state\n");
        return -1;
    }

    if (rondb_add_lock_holder_delete(tx, holder_tbl, partition_hint,
                                     resource_class, resource_key_value,
                                     resource_key_value_len,
                                     owner_mds_id, owner_epoch) != 0) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_release deleteHolder");
    }

    if (res_mode == RONDB_LOCK_MODE_EXCLUSIVE) {
        if (res_holder_count != 1U || res_owner_mds != owner_mds_id ||
            res_owner_epoch != owner_epoch) {
            rondb_get_ndb(state)->closeTransaction(tx);
            std::fprintf(stderr,
                         "ERROR: lock_release exclusive owner mismatch\n");
            return -1;
        }
        if (rondb_add_lock_resource_delete(tx, res_tbl, partition_hint,
                                           resource_class, resource_key_value,
                                           resource_key_value_len) != 0) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "lock_release deleteResource");
        }
    } else if (res_holder_count == 1U) {
        if (rondb_add_lock_resource_delete(tx, res_tbl, partition_hint,
                                           resource_class, resource_key_value,
                                           resource_key_value_len) != 0) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err,
                                      "lock_release deleteSharedResource");
        }
    } else {
        if (rondb_add_lock_resource_update(tx, res_tbl, partition_hint,
                                           resource_class, resource_key_value,
                                           resource_key_value_len,
                                           RONDB_LOCK_MODE_SHARED,
                                           res_holder_count - 1U, 0U, 0ULL,
                                           res_fence, res_granted_at,
                                           res_ttl) != 0) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "lock_release shrinkShared");
        }
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_release commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_lock_test(void *handle,
                         uint8_t resource_class,
                         const uint8_t *resource_key, uint32_t key_len,
                         uint8_t *lock_mode_out,
                         uint32_t *holder_count_out,
                         uint64_t *fencing_epoch_out,
                         uint32_t *owner_mds_out,
                         uint64_t *owner_epoch_out)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *a_mode, *a_count, *a_fence, *a_mds, *a_epoch;
    NdbError err;
    uint64_t partition_hint = 0;
    uint8_t resource_key_value[RONDB_LOCK_KEY_MAX + 2];
    uint32_t resource_key_value_len = 0;
    uint8_t mode;

    if (state == nullptr || resource_key == nullptr || key_len == 0 ||
        key_len > RONDB_LOCK_KEY_MAX) {
        return -1;
    }
    if (rondb_lock_partition_hint_from_key(resource_class, resource_key,
                                           key_len, &partition_hint) != 0) {
        std::fprintf(stderr,
                     "ERROR: lock_test received invalid resource key for "
                     "resource_class=%u\n",
                     (unsigned)resource_class);
        return -1;
    }
    if (rondb_encode_varbinary_value(resource_key, key_len, 2U,
                                     resource_key_value,
                                     sizeof(resource_key_value),
                                     &resource_key_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_NS_LOCKS);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "lock_test startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_test getOp");
    }

    op->readTuple(NdbOperation::LM_CommittedRead);
    (void)rondb_equal_u64(op, RONDB_LK_COL_PART_HINT, partition_hint);
    op->equal(RONDB_LK_COL_RES_CLASS, (Uint32)resource_class);
    op->equal(RONDB_LK_COL_RES_KEY,
              (const char *)resource_key_value,
              resource_key_value_len);

    a_mode = op->getValue(RONDB_LK_COL_LOCK_MODE, nullptr);
    a_count = op->getValue(RONDB_LK_COL_HOLDER_COUNT, nullptr);
    a_fence = op->getValue(RONDB_LK_COL_FENCE_EPOCH, nullptr);
    a_mds = op->getValue(RONDB_LK_COL_OWNER_MDS, nullptr);
    a_epoch = op->getValue(RONDB_LK_COL_OWNER_EPOCH, nullptr);

    if (a_mode == nullptr || a_count == nullptr || a_fence == nullptr ||
        a_mds == nullptr || a_epoch == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_test getValue");
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "lock_test commit");
    }

    mode = (uint8_t)a_mode->u_8_value();
    if (!rondb_lock_mode_valid(mode) || a_count->u_32_value() == 0U) {
        rondb_get_ndb(state)->closeTransaction(tx);
        std::fprintf(stderr, "ERROR: lock_test observed invalid resource row\n");
        return -1;
    }

    if (lock_mode_out != nullptr) {
        *lock_mode_out = mode;
    }
    if (holder_count_out != nullptr) {
        *holder_count_out = a_count->u_32_value();
    }
    if (fencing_epoch_out != nullptr) {
        *fencing_epoch_out = a_fence->u_64_value();
    }
    if (owner_mds_out != nullptr) {
        *owner_mds_out = (mode == RONDB_LOCK_MODE_EXCLUSIVE) ?
                         a_mds->u_32_value() : 0U;
    }
    if (owner_epoch_out != nullptr) {
        *owner_epoch_out = (mode == RONDB_LOCK_MODE_EXCLUSIVE) ?
                           a_epoch->u_64_value() : 0ULL;
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 8A -- DS provisioning CRUD (mds_ds_provision: PK=ds_id)
 * ----------------------------------------------------------------------- */

int rondb_shim_ds_provision_get(void *handle, uint32_t ds_id,
                                uint8_t *secret_buf, uint32_t secret_buflen,
                                uint32_t *secret_outlen, uint64_t *epoch)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *a_secret, *a_epoch;
    NdbError err;

    if (state == nullptr || secret_outlen == nullptr || epoch == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DS_PROVISION);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "ds_prov_get startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_prov_get readOp");
    }
    op->readTuple(NdbOperation::LM_CommittedRead);
    op->equal(RONDB_DSP_COL_DS_ID, (Uint32)ds_id);
    a_secret = op->getValue(RONDB_DSP_COL_SECRET, nullptr);
    a_epoch  = op->getValue(RONDB_DSP_COL_EPOCH, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "ds_prov_get exec");
    }

    {
        NdbError op_err = op->getNdbError();
        if (op_err.code == 626 ||
            op_err.classification == NdbError::NoDataFound) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1;
        }
    }

    *epoch = a_epoch->u_64_value();

    /* VARBINARY(256): 2-byte LE length prefix. */
    {
        const char *ref = a_secret->aRef();
        uint32_t data_len = 0;

        if (ref != nullptr) {
            data_len = (uint32_t)(uint8_t)ref[0] |
                       ((uint32_t)(uint8_t)ref[1] << 8);
            if (secret_buf != nullptr && data_len > 0) {
                uint32_t copy = (data_len > secret_buflen) ? secret_buflen
                                                          : data_len;
                std::memcpy(secret_buf, ref + 2, copy);
            }
        }
        *secret_outlen = data_len;
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_ds_provision_put(void *handle, uint32_t ds_id,
                                const uint8_t *secret, uint32_t secret_len,
                                uint64_t epoch)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t secret_enc[256 + 4];
    uint32_t secret_enc_len = 0;

    if (state == nullptr || (secret_len > 0 && secret == nullptr) ||
        secret_len > 256) {
        return -1;
    }
    if (rondb_encode_varbinary_value(secret, secret_len, 2U,
                                     secret_enc, sizeof(secret_enc),
                                     &secret_enc_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DS_PROVISION);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "ds_prov_put startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_prov_put writeOp");
    }
    op->writeTuple();
    op->equal(RONDB_DSP_COL_DS_ID, (Uint32)ds_id);
    op->setValue(RONDB_DSP_COL_SECRET,
                 (const char *)secret_enc, secret_enc_len);
    (void)rondb_set_value_u64(op, RONDB_DSP_COL_EPOCH, epoch);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_prov_put commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_ds_provision_del(void *handle, uint32_t ds_id)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DS_PROVISION);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "ds_prov_del startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "ds_prov_del delOp");
    }
    op->deleteTuple();
    op->equal(RONDB_DSP_COL_DS_ID, (Uint32)ds_id);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 0; }
        return rondb_report_error(err, "ds_prov_del commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 8A -- Quota rules CRUD (mds_quota_rules: PK=(scope_type, scope_id))
 * ----------------------------------------------------------------------- */

int rondb_shim_quota_rule_get(void *handle, uint8_t scope_type,
                              uint64_t scope_id,
                              struct mds_quota_rule *rule)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *a_hb, *a_sb, *a_hi, *a_si, *a_grace;
    NdbError err;

    if (state == nullptr || rule == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_QUOTA_RULES);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "qrule_get startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "qrule_get readOp");
    }
    op->readTuple(NdbOperation::LM_CommittedRead);
    op->equal(RONDB_QR_COL_SCOPE_TYPE, (Uint32)scope_type);
    (void)rondb_equal_u64(op, RONDB_QR_COL_SCOPE_ID, scope_id);
    a_hb    = op->getValue(RONDB_QR_COL_HARD_BYTES, nullptr);
    a_sb    = op->getValue(RONDB_QR_COL_SOFT_BYTES, nullptr);
    a_hi    = op->getValue(RONDB_QR_COL_HARD_INODES, nullptr);
    a_si    = op->getValue(RONDB_QR_COL_SOFT_INODES, nullptr);
    a_grace = op->getValue(RONDB_QR_COL_GRACE_SEC, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "qrule_get exec");
    }

    {
        NdbError op_err = op->getNdbError();
        if (op_err.code == 626 ||
            op_err.classification == NdbError::NoDataFound) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1;
        }
    }

    std::memset(rule, 0, sizeof(*rule));
    rule->hard_bytes  = a_hb->u_64_value();
    rule->soft_bytes  = a_sb->u_64_value();
    rule->hard_inodes = a_hi->u_64_value();
    rule->soft_inodes = a_si->u_64_value();
    rule->grace_sec   = a_grace->u_32_value();

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_quota_rule_put(void *handle, uint8_t scope_type,
                              uint64_t scope_id,
                              const struct mds_quota_rule *rule)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr || rule == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_QUOTA_RULES);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "qrule_put startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "qrule_put writeOp");
    }
    op->writeTuple();
    op->equal(RONDB_QR_COL_SCOPE_TYPE, (Uint32)scope_type);
    (void)rondb_equal_u64(op, RONDB_QR_COL_SCOPE_ID, scope_id);
    (void)rondb_set_value_u64(op, RONDB_QR_COL_HARD_BYTES, rule->hard_bytes);
    (void)rondb_set_value_u64(op, RONDB_QR_COL_SOFT_BYTES, rule->soft_bytes);
    (void)rondb_set_value_u64(op, RONDB_QR_COL_HARD_INODES, rule->hard_inodes);
    (void)rondb_set_value_u64(op, RONDB_QR_COL_SOFT_INODES, rule->soft_inodes);
    op->setValue(RONDB_QR_COL_GRACE_SEC, rule->grace_sec);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "qrule_put commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 8A -- Quota usage CRUD (mds_quota_usage: PK=(usage_type, scope_id))
 * ----------------------------------------------------------------------- */

int rondb_shim_quota_usage_get(void *handle, uint8_t usage_type,
                               uint64_t scope_id,
                               struct mds_quota_usage *usage)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *a_ub, *a_ui, *a_gb, *a_gi;
    NdbError err;

    if (state == nullptr || usage == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_QUOTA_USAGE);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "qusage_get startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "qusage_get readOp");
    }
    op->readTuple(NdbOperation::LM_CommittedRead);
    op->equal(RONDB_QU_COL_USAGE_TYPE, (Uint32)usage_type);
    (void)rondb_equal_u64(op, RONDB_QU_COL_SCOPE_ID, scope_id);
    a_ub = op->getValue(RONDB_QU_COL_USED_BYTES, nullptr);
    a_ui = op->getValue(RONDB_QU_COL_USED_INODES, nullptr);
    a_gb = op->getValue(RONDB_QU_COL_GRACE_BYTES, nullptr);
    a_gi = op->getValue(RONDB_QU_COL_GRACE_INODES, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "qusage_get exec");
    }

    {
        NdbError op_err = op->getNdbError();
        if (op_err.code == 626 ||
            op_err.classification == NdbError::NoDataFound) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1;
        }
    }

    std::memset(usage, 0, sizeof(*usage));
    usage->used_bytes        = a_ub->u_64_value();
    usage->used_inodes       = a_ui->u_64_value();
    /* grace_start fields stored as BIGUNSIGNED, reinterpret as int64_t. */
    usage->grace_start_bytes  = (int64_t)a_gb->u_64_value();
    usage->grace_start_inodes = (int64_t)a_gi->u_64_value();

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_quota_usage_put(void *handle, uint8_t usage_type,
                               uint64_t scope_id,
                               const struct mds_quota_usage *usage)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr || usage == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_QUOTA_USAGE);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "qusage_put startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "qusage_put writeOp");
    }
    op->writeTuple();
    op->equal(RONDB_QU_COL_USAGE_TYPE, (Uint32)usage_type);
    (void)rondb_equal_u64(op, RONDB_QU_COL_SCOPE_ID, scope_id);
    (void)rondb_set_value_u64(op, RONDB_QU_COL_USED_BYTES,
                              usage->used_bytes);
    (void)rondb_set_value_u64(op, RONDB_QU_COL_USED_INODES,
                              usage->used_inodes);
    (void)rondb_set_value_u64(op, RONDB_QU_COL_GRACE_BYTES,
                              (uint64_t)usage->grace_start_bytes);
    (void)rondb_set_value_u64(op, RONDB_QU_COL_GRACE_INODES,
                              (uint64_t)usage->grace_start_inodes);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "qusage_put commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 8A -- GC queue (mds_gc_queue: PK=gc_seq, FIFO via mds_meta counter)
 * ----------------------------------------------------------------------- */

/*
 * Block-cached gc_seq allocation.
 *
 * The mds_gc_queue PK gc_seq comes from a single global mds_meta counter
 * row.  Bumping it once per remove made that row hot: under mass-delete
 * every MDS thread took an exclusive lock on the same tuple, serialising
 * the remove phase and driving NDB 266/274 lock-timeouts + retry backoff
 * (the remove-latency tail).  Instead each process grabs a contiguous
 * block of RONDB_GC_SEQ_BLOCK seqs per counter bump and hands them out
 * from a local cache, cutting counter round-trips (and its contention) by
 * the block factor.  gc_seq only has to be unique + increasing -- gaps are
 * fine -- so a crash simply leaks the unused tail of the current block.
 */
#define RONDB_GC_SEQ_BLOCK  4096
static std::mutex   g_gc_seq_lock;
static uint64_t     g_gc_seq_next = 0;   /* next seq to hand out          */
static uint64_t     g_gc_seq_hi   = 0;   /* one past the cached block end */

/* Reserve `count` contiguous seqs from the global counter in one txn,
 * returning the first via *base_out.  Same exclusive read-modify-write as
 * the original per-seq path, just incrementing by `count`. */
static int rondb_gc_seq_alloc_block(rondb_shim_handle *state,
                                    uint64_t count, uint64_t *base_out)
{
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *val_attr;
    NdbError err;
    uint64_t old_val;
    char key_buf[64];

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_META);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "gc_seq_alloc startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_seq_alloc readOp");
    }
    op->readTuple(NdbOperation::LM_Exclusive);
    std::memset(key_buf, ' ', sizeof(key_buf));
    std::strncpy(key_buf, RONDB_META_KEY_GC_SEQ, sizeof(key_buf) - 1);
    op->equal(RONDB_META_COL_KEY, key_buf);
    val_attr = op->getValue(RONDB_META_COL_VAL, nullptr);
    if (val_attr == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_seq_alloc getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_seq_alloc read exec");
    }

    old_val = val_attr->u_64_value();

    {
        NdbOperation *upd = tx->getNdbOperation(tbl);
        if (upd == nullptr) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "gc_seq_alloc updOp");
        }
        upd->updateTuple();
        upd->equal(RONDB_META_COL_KEY, key_buf);
        (void)rondb_set_value_u64(upd, RONDB_META_COL_VAL, old_val + count);
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_seq_alloc commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    *base_out = old_val;
    return 0;
}

int rondb_shim_gc_seq_alloc(void *handle, uint64_t *seq_out)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);

    if (state == nullptr || seq_out == nullptr) { return -1; }

    std::lock_guard<std::mutex> lk(g_gc_seq_lock);
    if (g_gc_seq_next >= g_gc_seq_hi) {
        uint64_t base = 0;
        int rc = rondb_gc_seq_alloc_block(state, RONDB_GC_SEQ_BLOCK, &base);
        if (rc != 0) { return rc; }
        g_gc_seq_next = base;
        g_gc_seq_hi   = base + RONDB_GC_SEQ_BLOCK;
    }
    *seq_out = g_gc_seq_next++;
    return 0;
}

/* Legacy single-seq path retained (unused) for reference / rollback. */
__attribute__((unused))
static int rondb_shim_gc_seq_alloc_unbatched(void *handle, uint64_t *seq_out)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *val_attr;
    NdbError err;
    uint64_t old_val;
    char key_buf[64];

    if (state == nullptr || seq_out == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_META);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "gc_seq_alloc startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_seq_alloc readOp");
    }
    op->readTuple(NdbOperation::LM_Exclusive);
    std::memset(key_buf, ' ', sizeof(key_buf));
    std::strncpy(key_buf, RONDB_META_KEY_GC_SEQ, sizeof(key_buf) - 1);
    op->equal(RONDB_META_COL_KEY, key_buf);
    val_attr = op->getValue(RONDB_META_COL_VAL, nullptr);
    /* See fileid_batch_alloc: NULL NdbRecAttr must abort before use. */
    if (val_attr == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_seq_alloc getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_seq_alloc read exec");
    }

    old_val = val_attr->u_64_value();

    {
        NdbOperation *upd = tx->getNdbOperation(tbl);
        if (upd == nullptr) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "gc_seq_alloc updOp");
        }
        upd->updateTuple();
        upd->equal(RONDB_META_COL_KEY, key_buf);
        (void)rondb_set_value_u64(upd, RONDB_META_COL_VAL, old_val + 1);
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_seq_alloc commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    *seq_out = old_val;
    return 0;
}

/* Encode an NFS file handle for a VARBINARY column with a 1-byte length
 * prefix; an empty handle becomes a zero-length value.  Returns 0 or -1. */
static int rondb_encode_fh_column(const uint8_t *nfs_fh, uint32_t fh_len,
                                  uint8_t *encoded, uint32_t encoded_cap,
                                  uint32_t *encoded_len)
{
    if (fh_len > MDS_NFS_FH_MAX || (fh_len > 0U && nfs_fh == nullptr)) {
        return -1;
    }
    return rondb_encode_varbinary_value(nfs_fh, fh_len, 1U, encoded,
                                        encoded_cap, encoded_len);
}

/* Define @op as the insert of one mds_gc_queue row.  Shared by
 * gc_enqueue and the atomic pre-creation reclaim so both write the same
 * row format. */
static void rondb_fill_gc_row(NdbOperation *op,
                              const NdbDictionary::Table *tbl,
                              uint64_t gc_seq, uint64_t fileid,
                              uint32_t ds_id, const uint8_t *fh_enc,
                              uint32_t fh_enc_len, uint32_t fh_len,
                              uint32_t owner_mds_id, uint32_t sweep_hint)
{
    op->insertTuple();
    (void)rondb_set_value_u64(op, RONDB_GC_COL_SEQ, gc_seq);
    (void)rondb_set_value_u64(op, RONDB_GC_COL_FILEID, fileid);
    op->setValue(RONDB_GC_COL_DS_ID, static_cast<Uint32>(ds_id));
    op->setValue(RONDB_GC_COL_NFS_FH_LEN, static_cast<Uint32>(fh_len));
    op->setValue(RONDB_GC_COL_NFS_FH,
                 reinterpret_cast<const char *>(fh_enc), fh_enc_len);
    op->setValue(RONDB_GC_COL_OWNER_MDS, static_cast<Uint32>(owner_mds_id));
    /* Column-guarded (online ALTER may have failed): a row without the
     * hint reads back NULL and takes the legacy dense sweep. */
    if (tbl->getColumn(RONDB_GC_COL_SWEEP_HINT) != nullptr) {
        op->setValue(RONDB_GC_COL_SWEEP_HINT, static_cast<Uint32>(sweep_hint));
    }
}

int rondb_shim_gc_enqueue(void *handle, uint64_t gc_seq,
                          uint64_t fileid, uint32_t ds_id,
                          const uint8_t *nfs_fh, uint32_t fh_len,
                          uint32_t owner_mds_id,
                          uint32_t sweep_hint)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t fh_enc[MDS_NFS_FH_MAX + 2];
    uint32_t fh_enc_len = 0;

    if (state == nullptr ||
        rondb_encode_fh_column(nfs_fh, fh_len, fh_enc, sizeof(fh_enc),
                               &fh_enc_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_GC_QUEUE);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "gc_enqueue startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_enqueue insertOp");
    }
    rondb_fill_gc_row(op, tbl, gc_seq, fileid, ds_id, fh_enc, fh_enc_len,
                      fh_len, owner_mds_id, sweep_hint);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_enqueue commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_gc_peek(void *handle, struct mds_gc_entry *entry)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_seq, *a_fid, *a_dsid, *a_fhlen, *a_fh;
    NdbRecAttr *a_hint = nullptr;
    NdbError err;
    int next_rc;
    bool found = false;
    uint64_t min_seq = UINT64_MAX;

    if (state == nullptr || entry == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_GC_QUEUE);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "gc_peek startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_peek getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_peek readTuples");
    }

    a_seq   = scan->getValue(RONDB_GC_COL_SEQ, nullptr);
    a_fid   = scan->getValue(RONDB_GC_COL_FILEID, nullptr);
    a_dsid  = scan->getValue(RONDB_GC_COL_DS_ID, nullptr);
    a_fhlen = scan->getValue(RONDB_GC_COL_NFS_FH_LEN, nullptr);
    a_fh    = scan->getValue(RONDB_GC_COL_NFS_FH, nullptr);
    if (tbl->getColumn(RONDB_GC_COL_SWEEP_HINT) != nullptr) {
        a_hint = scan->getValue(RONDB_GC_COL_SWEEP_HINT, nullptr);
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_peek exec");
    }

    /* Scan all rows, keep the one with the smallest gc_seq. */
    std::memset(entry, 0, sizeof(*entry));
    while ((next_rc = scan->nextResult(true)) == 0) {
        uint64_t seq = a_seq->u_64_value();
        if (seq < min_seq) {
            min_seq = seq;
            entry->gc_seq  = seq;
            entry->fileid  = a_fid->u_64_value();
            entry->ds_id   = a_dsid->u_32_value();
            entry->nfs_fh_len = a_fhlen->u_32_value();
            if (entry->nfs_fh_len > MDS_NFS_FH_MAX) {
                entry->nfs_fh_len = MDS_NFS_FH_MAX;
            }
            /* NULL on legacy rows -> 0 (legacy dense sweep). */
            entry->sweep_hint =
                (a_hint != nullptr && !a_hint->isNULL())
                    ? a_hint->u_32_value() : 0U;
            std::memset(entry->nfs_fh, 0, MDS_NFS_FH_MAX);
            const char *fh_ptr = a_fh->aRef();
            if (fh_ptr != nullptr && entry->nfs_fh_len > 0) {
                uint32_t vb_len = (uint32_t)(uint8_t)fh_ptr[0];
                if (vb_len > MDS_NFS_FH_MAX) {
                    vb_len = MDS_NFS_FH_MAX;
                }
                std::memcpy(entry->nfs_fh, fh_ptr + 1, vb_len);
            }
            found = true;
        }
    }
    if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_peek nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return found ? 0 : 1;
}

/*
 * Batched peek: walk the GC queue once and return the lowest-`cap`
 * entries by gc_seq.  The single full-table scan replaces N separate
 * scans the drainer would otherwise do, dropping per-entry peek cost
 * from O(N) to O(N / cap) on a backlog of N rows.
 *
 * The candidate set is maintained as a max-heap by gc_seq, capped at
 * `cap` slots.  For each row:
 *   - if the heap has room, push and re-heapify.
 *   - else if the row's seq is strictly less than the current max
 *     (heap.front()), replace the max with this row and re-heapify.
 *   - else skip -- this row cannot displace the worst already kept.
 * After the scan we sort ascending by seq so the caller dequeues in
 * the same FIFO order today's single rondb_shim_gc_peek caller saw.
 *
 * Memory: bounded by `cap` * sizeof(struct mds_gc_entry).  We
 * defensively reserve at most 4096 entries up front; if the caller
 * passes a larger cap, the algorithm is still correct, the vector
 * just realloc-grows to it.
 */
int rondb_shim_gc_peek_batch(void *handle, struct mds_gc_entry *entries,
                             uint32_t cap, uint32_t *n_out,
                             uint32_t self_mds_id)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_seq, *a_fid, *a_dsid, *a_fhlen, *a_fh, *a_owner;
    NdbRecAttr *a_hint = nullptr;
    NdbError err;
    int next_rc;
    std::vector<struct mds_gc_entry> heap;
    auto cmp_max = [](const struct mds_gc_entry &a,
                      const struct mds_gc_entry &b) {
        /* max-heap by gc_seq: heap.front() holds the largest. */
        return a.gc_seq < b.gc_seq;
    };

    if (n_out != nullptr) { *n_out = 0; }
    if (state == nullptr || entries == nullptr || cap == 0 ||
        n_out == nullptr) {
        return -1;
    }
    heap.reserve(cap <= 4096U ? cap : 4096U);

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_GC_QUEUE);
    if (tbl == nullptr) { return -1; }

    /*
     * Fast path: ordered-index scan on gc_seq.  SF_OrderBy returns rows
     * ascending by gc_seq across fragments, so we read the oldest owned
     * entries directly and stop after `cap` -- O(cap) instead of a full
     * scan of a queue that can be millions of rows during a delete burst.
     * `examine_cap` bounds the rows visited so an MDS that owns only a
     * sparse slice of the oldest entries still returns promptly; any
     * setup/scan failure falls through to the full-scan path below.
     */
    {
        const NdbDictionary::Index *ix =
            rondb_resolve_index(dict, RONDB_IX_GC_SEQ, RONDB_TBL_GC_QUEUE);
        if (ix != nullptr) {
            NdbTransaction *itx = rondb_get_ndb(state)->startTransaction();
            if (itx != nullptr) {
                NdbIndexScanOperation *iscan =
                    itx->getNdbIndexScanOperation(ix);
                if (iscan != nullptr &&
                    iscan->readTuples(NdbOperation::LM_CommittedRead,
                                      NdbScanOperation::SF_OrderBy) == 0) {
                    NdbRecAttr *i_seq =
                        iscan->getValue(RONDB_GC_COL_SEQ, nullptr);
                    NdbRecAttr *i_fid =
                        iscan->getValue(RONDB_GC_COL_FILEID, nullptr);
                    NdbRecAttr *i_dsid =
                        iscan->getValue(RONDB_GC_COL_DS_ID, nullptr);
                    NdbRecAttr *i_fhlen =
                        iscan->getValue(RONDB_GC_COL_NFS_FH_LEN, nullptr);
                    NdbRecAttr *i_fh =
                        iscan->getValue(RONDB_GC_COL_NFS_FH, nullptr);
                    NdbRecAttr *i_owner =
                        iscan->getValue(RONDB_GC_COL_OWNER_MDS, nullptr);
                    NdbRecAttr *i_hint =
                        (tbl->getColumn(RONDB_GC_COL_SWEEP_HINT) != nullptr)
                            ? iscan->getValue(RONDB_GC_COL_SWEEP_HINT,
                                              nullptr)
                            : nullptr;
                    if (itx->execute(NdbTransaction::NoCommit) != -1) {
                        uint32_t got = 0;
                        uint64_t examined = 0;
                        uint64_t examine_cap = (uint64_t)cap * 256ULL + 4096ULL;
                        int irc;
                        while (got < cap && examined < examine_cap &&
                               (irc = iscan->nextResult(true)) == 0) {
                            examined++;
                            uint32_t owner = (i_owner != nullptr) ?
                                i_owner->u_32_value() : 0U;
                            if (self_mds_id != 0U && owner != 0U &&
                                owner != self_mds_id) {
                                continue;
                            }
                            struct mds_gc_entry e;
                            std::memset(&e, 0, sizeof(e));
                            e.gc_seq       = i_seq->u_64_value();
                            e.fileid       = i_fid->u_64_value();
                            e.ds_id        = i_dsid->u_32_value();
                            e.owner_mds_id = owner;
                            e.sweep_hint   =
                                (i_hint != nullptr && !i_hint->isNULL())
                                    ? i_hint->u_32_value() : 0U;
                            e.nfs_fh_len   = i_fhlen->u_32_value();
                            if (e.nfs_fh_len > MDS_NFS_FH_MAX) {
                                e.nfs_fh_len = MDS_NFS_FH_MAX;
                            }
                            const char *fh_ptr = i_fh->aRef();
                            if (fh_ptr != nullptr && e.nfs_fh_len > 0) {
                                uint32_t vb_len =
                                    (uint32_t)(uint8_t)fh_ptr[0];
                                if (vb_len > MDS_NFS_FH_MAX) {
                                    vb_len = MDS_NFS_FH_MAX;
                                }
                                std::memcpy(e.nfs_fh, fh_ptr + 1, vb_len);
                            }
                            entries[got++] = e;   /* already gc_seq order */
                        }
                        iscan->close();
                        rondb_get_ndb(state)->closeTransaction(itx);
                        *n_out = got;
                        return 0;
                    }
                }
                rondb_get_ndb(state)->closeTransaction(itx);
            }
        }
        /* Index unavailable -- fall through to the full-scan heap path. */
    }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "gc_peek_batch startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_peek_batch getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_peek_batch readTuples");
    }

    a_seq   = scan->getValue(RONDB_GC_COL_SEQ, nullptr);
    a_fid   = scan->getValue(RONDB_GC_COL_FILEID, nullptr);
    a_dsid  = scan->getValue(RONDB_GC_COL_DS_ID, nullptr);
    a_fhlen = scan->getValue(RONDB_GC_COL_NFS_FH_LEN, nullptr);
    a_fh    = scan->getValue(RONDB_GC_COL_NFS_FH, nullptr);
    a_owner = scan->getValue(RONDB_GC_COL_OWNER_MDS, nullptr);
    a_hint  = (tbl->getColumn(RONDB_GC_COL_SWEEP_HINT) != nullptr)
                  ? scan->getValue(RONDB_GC_COL_SWEEP_HINT, nullptr)
                  : nullptr;

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_peek_batch exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        uint64_t seq = a_seq->u_64_value();

        /*
         * Per-MDS isolation: only drain rows this MDS owns.  owner==0
         * is a legacy/unassigned row (pre-migration) that any MDS may
         * reclaim.  self_mds_id==0 means "drain everything" (single-MDS
         * deployments / callers that opt out of partitioning).
         */
        uint32_t owner = (a_owner != nullptr) ? a_owner->u_32_value() : 0U;
        if (self_mds_id != 0U && owner != 0U && owner != self_mds_id) {
            continue;
        }

        /*
         * Skip cheaply when this row cannot improve the heap.
         * gc_seq is the unique PK so >= max means "no better".
         */
        if (heap.size() == (size_t)cap &&
            seq >= heap.front().gc_seq) {
            continue;
        }

        /* Candidate -- copy out of NDB's cursor buffer.  aRef()
         * pointer becomes invalid on the next nextResult() call. */
        struct mds_gc_entry e;
        std::memset(&e, 0, sizeof(e));
        e.gc_seq       = seq;
        e.fileid       = a_fid->u_64_value();
        e.ds_id        = a_dsid->u_32_value();
        e.owner_mds_id = owner;
        e.sweep_hint   = (a_hint != nullptr && !a_hint->isNULL())
                             ? a_hint->u_32_value() : 0U;
        e.nfs_fh_len   = a_fhlen->u_32_value();
        if (e.nfs_fh_len > MDS_NFS_FH_MAX) {
            e.nfs_fh_len = MDS_NFS_FH_MAX;
        }
        const char *fh_ptr = a_fh->aRef();
        if (fh_ptr != nullptr && e.nfs_fh_len > 0) {
            uint32_t vb_len = (uint32_t)(uint8_t)fh_ptr[0];
            if (vb_len > MDS_NFS_FH_MAX) { vb_len = MDS_NFS_FH_MAX; }
            std::memcpy(e.nfs_fh, fh_ptr + 1, vb_len);
        }

        if (heap.size() < (size_t)cap) {
            heap.push_back(e);
            std::push_heap(heap.begin(), heap.end(), cmp_max);
        } else {
            std::pop_heap(heap.begin(), heap.end(), cmp_max);
            heap.back() = e;
            std::push_heap(heap.begin(), heap.end(), cmp_max);
        }
    }
    if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_peek_batch nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);

    /* Sort the kept rows ascending by gc_seq so callers dequeue in
     * the same FIFO order the single-row peek delivered. */
    std::sort(heap.begin(), heap.end(),
              [](const struct mds_gc_entry &a,
                 const struct mds_gc_entry &b) {
                  return a.gc_seq < b.gc_seq;
              });
    for (size_t i = 0; i < heap.size(); i++) {
        entries[i] = heap[i];
    }
    *n_out = (uint32_t)heap.size();
    return 0;
}

int rondb_shim_gc_dequeue(void *handle, uint64_t gc_seq)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_GC_QUEUE);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "gc_dequeue startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_dequeue delOp");
    }
    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_GC_COL_SEQ, gc_seq);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 0; }
        return rondb_report_error(err, "gc_dequeue commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_gc_count(void *handle, uint32_t *count, uint32_t self_mds_id)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_owner = nullptr;
    NdbError err;
    int next_rc;
    uint32_t n = 0;

    if (state == nullptr || count == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_GC_QUEUE);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "gc_count startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_count getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_count readTuples");
    }

    /* PK column drives the row count; owner column drives per-MDS filter. */
    (void)scan->getValue(RONDB_GC_COL_SEQ, nullptr);
    a_owner = scan->getValue(RONDB_GC_COL_OWNER_MDS, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_count exec");
    }

    /*
     * Exact count of this MDS's queued rows.  This is a full scan, but
     * the ds_gc coordinator only refreshes the gauge every Nth tick
     * (DS_GC_GAUGE_EVERY), so the cost is amortised and shrinks as the
     * backlog drains; the drain hot path itself uses the cheap
     * ordered-index peek, not this count.  An earlier "examine cap" made
     * this scan stop early, which turned the gauge into a noisy
     * under-estimate on a large queue -- removed.
     */
    while ((next_rc = scan->nextResult(true)) == 0) {
        uint32_t owner = (a_owner != nullptr) ? a_owner->u_32_value() : 0U;
        if (!(self_mds_id != 0U && owner != 0U && owner != self_mds_id)) {
            n++;
        }
    }
    if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "gc_count nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    *count = n;
    return 0;
}

/* -----------------------------------------------------------------------
 * DS prealloc pool (mds_prealloc_pool: PK=fileid)
 * ----------------------------------------------------------------------- */

int rondb_shim_prealloc_pool_insert(void *handle, uint64_t fileid,
                                    uint32_t ds_id, const uint8_t *nfs_fh,
                                    uint32_t fh_len, uint32_t owner_mds_id,
                                    uint32_t stripe_unit)
{
    /* NOTE: v8 synth_suid/synth_sgid pool persistence is deferred; the
     * columns exist (written as NULL) so a recovered slot's synth is 0 and
     * that file falls back to the legacy owner-chown path.  In-ring slots
     * created this run carry synth directly (produce_slot), so steady-state
     * prestage is unaffected. */
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t fh_enc[MDS_NFS_FH_MAX + 2];
    uint32_t fh_enc_len = 0;

    if (state == nullptr || (fh_len > 0 && nfs_fh == nullptr) ||
        fh_len > MDS_NFS_FH_MAX) {
        return -1;
    }
    if (fh_len > 0) {
        if (rondb_encode_varbinary_value(nfs_fh, fh_len, 1U, fh_enc,
                                         sizeof(fh_enc), &fh_enc_len) != 0) {
            return -1;
        }
    } else {
        fh_enc[0] = 0;
        fh_enc_len = 1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_PREALLOC_POOL);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "prealloc_pool_insert startTx");
    }
    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "prealloc_pool_insert insertOp");
    }
    op->insertTuple();
    (void)rondb_set_value_u64(op, RONDB_PP_COL_FILEID, fileid);
    op->setValue(RONDB_PP_COL_DS_ID, (Uint32)ds_id);
    op->setValue(RONDB_PP_COL_OWNER_MDS, (Uint32)owner_mds_id);
    op->setValue(RONDB_PP_COL_STRIPE_UNIT, (Uint32)stripe_unit);
    op->setValue(RONDB_PP_COL_NFS_FH_LEN, (Uint32)fh_len);
    op->setValue(RONDB_PP_COL_NFS_FH, (const char *)fh_enc, fh_enc_len);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        /* 630 = tuple already exists: a prior incarnation's row for this
         * fileid; harmless (the recovery path will reconcile). */
        if (err.code == 630) { return 0; }
        return rondb_report_error(err, "prealloc_pool_insert commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_prealloc_pool_delete(void *handle, uint64_t fileid)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_PREALLOC_POOL);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "prealloc_pool_delete startTx");
    }
    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "prealloc_pool_delete delOp");
    }
    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_PP_COL_FILEID, fileid);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 0; }   /* already gone */
        return rondb_report_error(err, "prealloc_pool_delete commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_prealloc_pool_scan(void *handle, uint32_t owner_mds_id,
                                  struct mds_prealloc_pool_row **rows_out,
                                  uint32_t *n_out)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_fid, *a_dsid, *a_owner, *a_su, *a_fhlen, *a_fh;
    NdbRecAttr *a_ssuid, *a_ssgid;
    NdbError err;
    int next_rc;
    std::vector<struct mds_prealloc_pool_row> rows;

    if (n_out != nullptr) { *n_out = 0; }
    if (rows_out != nullptr) { *rows_out = nullptr; }
    if (state == nullptr || rows_out == nullptr || n_out == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_PREALLOC_POOL);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "prealloc_pool_scan startTx");
    }
    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "prealloc_pool_scan getScanOp");
    }
    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "prealloc_pool_scan readTuples");
    }
    a_fid   = scan->getValue(RONDB_PP_COL_FILEID, nullptr);
    a_dsid  = scan->getValue(RONDB_PP_COL_DS_ID, nullptr);
    a_owner = scan->getValue(RONDB_PP_COL_OWNER_MDS, nullptr);
    a_su    = scan->getValue(RONDB_PP_COL_STRIPE_UNIT, nullptr);
    a_fhlen = scan->getValue(RONDB_PP_COL_NFS_FH_LEN, nullptr);
    a_fh    = scan->getValue(RONDB_PP_COL_NFS_FH, nullptr);
    a_ssuid = scan->getValue(RONDB_PP_COL_SYNTH_SUID, nullptr);
    a_ssgid = scan->getValue(RONDB_PP_COL_SYNTH_SGID, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "prealloc_pool_scan exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        uint32_t owner = (a_owner != nullptr) ? a_owner->u_32_value() : 0U;
        if (owner_mds_id != 0U && owner != 0U && owner != owner_mds_id) {
            continue;
        }
        struct mds_prealloc_pool_row r;
        std::memset(&r, 0, sizeof(r));
        r.fileid       = a_fid->u_64_value();
        r.ds_id        = a_dsid->u_32_value();
        r.owner_mds_id = owner;
        r.stripe_unit  = a_su->u_32_value();
        r.nfs_fh_len   = a_fhlen->u_32_value();
        if (r.nfs_fh_len > MDS_NFS_FH_MAX) { r.nfs_fh_len = MDS_NFS_FH_MAX; }
        const char *fh_ptr = a_fh->aRef();
        if (fh_ptr != nullptr && r.nfs_fh_len > 0) {
            uint32_t vb_len = (uint32_t)(uint8_t)fh_ptr[0];
            if (vb_len > MDS_NFS_FH_MAX) { vb_len = MDS_NFS_FH_MAX; }
            std::memcpy(r.nfs_fh, fh_ptr + 1, vb_len);
        }
        r.synth_suid = (a_ssuid != nullptr && !a_ssuid->isNULL())
                        ? a_ssuid->u_32_value() : 0U;
        r.synth_sgid = (a_ssgid != nullptr && !a_ssgid->isNULL())
                        ? a_ssgid->u_32_value() : 0U;
        rows.push_back(r);
    }
    if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "prealloc_pool_scan nextResult");
    }
    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);

    if (!rows.empty()) {
        struct mds_prealloc_pool_row *out =
            (struct mds_prealloc_pool_row *)malloc(
                rows.size() * sizeof(*out));
        if (out == nullptr) { return -1; }
        std::memcpy(out, rows.data(), rows.size() * sizeof(*out));
        *rows_out = out;
        *n_out = (uint32_t)rows.size();
    }
    return 0;
}

/*
 * Reclaim one pre-created slot in ONE transaction: insert the GC row that
 * will unlink its DS file and delete its mds_prealloc_pool row.  The
 * delete keeps the default abort-on-error, so a missing row (626: the
 * slot was consumed by a CREATE or already reclaimed) aborts the whole
 * transaction and the GC row is never written.  The pool row and the GC
 * record therefore never both exist, and a slot that is still owned can
 * never have its file reclaimed.
 */
int rondb_shim_prealloc_pool_reclaim(void *handle, uint64_t gc_seq,
                                     uint64_t fileid, uint32_t ds_id,
                                     const uint8_t *nfs_fh, uint32_t fh_len,
                                     uint32_t owner_mds_id,
                                     uint32_t sweep_hint)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *gc_tbl;
    const NdbDictionary::Table *pp_tbl;
    NdbTransaction *tx;
    NdbOperation *gc_op;
    NdbOperation *pp_op;
    NdbError err;
    uint8_t fh_enc[MDS_NFS_FH_MAX + 2];
    uint32_t fh_enc_len = 0;

    if (state == nullptr ||
        rondb_encode_fh_column(nfs_fh, fh_len, fh_enc, sizeof(fh_enc),
                               &fh_enc_len) != 0) {
        return -1;
    }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    gc_tbl = dict->getTable(RONDB_TBL_GC_QUEUE);
    pp_tbl = dict->getTable(RONDB_TBL_PREALLOC_POOL);
    if (gc_tbl == nullptr || pp_tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "prealloc_pool_reclaim startTx");
    }
    gc_op = tx->getNdbOperation(gc_tbl);
    pp_op = (gc_op != nullptr) ? tx->getNdbOperation(pp_tbl) : nullptr;
    if (gc_op == nullptr || pp_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "prealloc_pool_reclaim getOp");
    }
    rondb_fill_gc_row(gc_op, gc_tbl, gc_seq, fileid, ds_id, fh_enc,
                      fh_enc_len, fh_len, owner_mds_id, sweep_hint);
    pp_op->deleteTuple();
    (void)rondb_equal_u64(pp_op, RONDB_PP_COL_FILEID, fileid);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) {
            return 1;   /* row already gone: nothing was written */
        }
        return rondb_report_error(err, "prealloc_pool_reclaim commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* Primary-key reads queued on one transaction by rondb_shim_inodes_exist. */
static constexpr uint32_t RONDB_INODES_EXIST_BATCH = 256U;

/*
 * exists_out[i] = 1 when an mds_inodes row exists for fileids[i], else 0.
 * Reads are queued RONDB_INODES_EXIST_BATCH at a time on one transaction
 * and resolved by a single execute(Commit, AO_IgnoreError), so a missing
 * row (626) marks only its own entry; ceil(count / batch) round trips.
 */
int rondb_shim_inodes_exist(void *handle, const uint64_t *fileids,
                            uint32_t count, uint8_t *exists_out)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;

    if (state == nullptr ||
        (count > 0U && (fileids == nullptr || exists_out == nullptr))) {
        return -1;
    }
    if (count == 0U) {
        return 0;
    }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_INODES);
    if (tbl == nullptr) { return -1; }

    for (uint32_t base = 0; base < count; base += RONDB_INODES_EXIST_BATCH) {
        uint32_t batch = (count - base < RONDB_INODES_EXIST_BATCH)
                         ? count - base : RONDB_INODES_EXIST_BATCH;
        std::vector<NdbOperation *> ops(batch, nullptr);
        NdbTransaction *tx = rondb_get_ndb(state)->startTransaction();
        NdbError err;

        if (tx == nullptr) {
            return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                      "inodes_exist startTx");
        }
        for (uint32_t idx = 0; idx < batch; idx++) {
            NdbOperation *op = tx->getNdbOperation(tbl);

            if (op == nullptr ||
                op->readTuple(NdbOperation::LM_CommittedRead) != 0 ||
                rondb_equal_u64(op, RONDB_INO_COL_FILEID,
                                fileids[base + idx]) != 0 ||
                op->getValue(RONDB_INO_COL_FILEID, nullptr) == nullptr) {
                err = (op != nullptr) ? op->getNdbError() : tx->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "inodes_exist readOp");
            }
            ops[idx] = op;
        }
        if (tx->execute(NdbTransaction::Commit,
                        NdbOperation::AO_IgnoreError) == -1) {
            err = tx->getNdbError();
            if (err.code != 626) {
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "inodes_exist exec");
            }
        }
        for (uint32_t idx = 0; idx < batch; idx++) {
            int code = ops[idx]->getNdbError().code;

            if (code != 0 && code != 626) {
                err = ops[idx]->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "inodes_exist read");
            }
            exists_out[base + idx] = (code == 0) ? 1U : 0U;
        }
        rondb_get_ndb(state)->closeTransaction(tx);
    }
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 8A -- Shared 2PC journal CRUD
 * ----------------------------------------------------------------------- */

int rondb_shim_journal_put(void *handle,
                           const struct mds_coord_journal_record *record)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t src_name_value[MDS_MAX_NAME + 2];
    uint32_t src_name_value_len = 0;
    uint8_t dst_name_value[MDS_MAX_NAME + 2];
    uint32_t dst_name_value_len = 0;
    uint8_t payload_value[RONDB_RJ_PAYLOAD_MAX + 2];
    uint32_t payload_value_len = 0;

    if (state == nullptr || record == nullptr ||
        record->payload_len > sizeof(record->payload)) {
        return -1;
    }
    if (rondb_encode_varbinary_string(record->src_name, 1U,
                                      src_name_value,
                                      sizeof(src_name_value),
                                      &src_name_value_len) != 0) {
        return -1;
    }
    if (rondb_encode_varbinary_string(record->dst_name, 1U,
                                      dst_name_value,
                                      sizeof(dst_name_value),
                                      &dst_name_value_len) != 0) {
        return -1;
    }
    if (rondb_encode_varbinary_value(record->payload,
                                     record->payload_len,
                                     2U,
                                     payload_value,
                                     sizeof(payload_value),
                                     &payload_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_RENAME_JOURNAL);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "journal_put startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "journal_put writeOp");
    }

    op->writeTuple();
    (void)rondb_equal_u64(op, RONDB_RJ_COL_TXN_ID, record->txn_id);
    op->equal(RONDB_RJ_COL_ROLE, (Uint32)record->role);
    op->setValue(RONDB_RJ_COL_STATE, (Uint32)record->state);
    op->setValue(RONDB_RJ_COL_COORD_MDS,
                 (Uint32)record->remote_mds_id);
    (void)rondb_set_value_u64(op, RONDB_RJ_COL_SRC_PARENT,
                              record->src_parent_fileid);
    (void)rondb_set_value_u64(op, RONDB_RJ_COL_DST_PARENT,
                              record->dst_parent_fileid);
    (void)rondb_set_value_u64(op, RONDB_RJ_COL_SRC_CHILD,
                              record->src_child_fileid);
    op->setValue(RONDB_RJ_COL_SRC_NAME,
                 (const char *)src_name_value, src_name_value_len);
    op->setValue(RONDB_RJ_COL_DST_NAME,
                 (const char *)dst_name_value, dst_name_value_len);
    op->setValue(RONDB_RJ_COL_INODE_SNAP,
                 (const char *)payload_value, payload_value_len);
    (void)rondb_set_value_u64(op, RONDB_RJ_COL_CREATED_AT,
                              record->created_at_ns);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "journal_put commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_journal_get(void *handle, uint64_t txn_id, uint8_t role,
                           struct mds_coord_journal_record *record)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *a_state, *a_remote, *a_src_parent, *a_dst_parent;
    NdbRecAttr *a_src_child, *a_src_name, *a_dst_name, *a_payload;
    NdbRecAttr *a_created_at;
    NdbError err;

    if (state == nullptr || record == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_RENAME_JOURNAL);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "journal_get startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "journal_get readOp");
    }

    op->readTuple(NdbOperation::LM_CommittedRead);
    (void)rondb_equal_u64(op, RONDB_RJ_COL_TXN_ID, txn_id);
    op->equal(RONDB_RJ_COL_ROLE, (Uint32)role);

    a_state = op->getValue(RONDB_RJ_COL_STATE, nullptr);
    a_remote = op->getValue(RONDB_RJ_COL_COORD_MDS, nullptr);
    a_src_parent = op->getValue(RONDB_RJ_COL_SRC_PARENT, nullptr);
    a_dst_parent = op->getValue(RONDB_RJ_COL_DST_PARENT, nullptr);
    a_src_child = op->getValue(RONDB_RJ_COL_SRC_CHILD, nullptr);
    a_src_name = op->getValue(RONDB_RJ_COL_SRC_NAME, nullptr);
    a_dst_name = op->getValue(RONDB_RJ_COL_DST_NAME, nullptr);
    a_payload = op->getValue(RONDB_RJ_COL_INODE_SNAP, nullptr);
    a_created_at = op->getValue(RONDB_RJ_COL_CREATED_AT, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626 ||
            err.classification == NdbError::NoDataFound) {
            return 1;
        }
        return rondb_report_error(err, "journal_get exec");
    }

    {
        NdbError op_err = op->getNdbError();
        if (op_err.code == 626 ||
            op_err.classification == NdbError::NoDataFound) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1;
        }
    }

    std::memset(record, 0, sizeof(*record));
    record->txn_id = txn_id;
    record->role = role;
    record->state = (uint8_t)a_state->u_32_value();
    record->remote_mds_id = a_remote->u_32_value();
    record->src_parent_fileid = a_src_parent->u_64_value();
    record->dst_parent_fileid = a_dst_parent->u_64_value();
    record->src_child_fileid = a_src_child->u_64_value();
    record->created_at_ns = a_created_at->u_64_value();

    if (rondb_decode_varbinary_string_attr(a_src_name,
                                           record->src_name,
                                           sizeof(record->src_name)) != 0 ||
        rondb_decode_varbinary_string_attr(a_dst_name,
                                           record->dst_name,
                                           sizeof(record->dst_name)) != 0 ||
        rondb_decode_lvb_value_attr(a_payload,
                                    record->payload,
                                    (uint32_t)sizeof(record->payload),
                                    &record->payload_len) != 0) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_journal_del(void *handle, uint64_t txn_id, uint8_t role)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_RENAME_JOURNAL);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "journal_del startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "journal_del delOp");
    }

    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_RJ_COL_TXN_ID, txn_id);
    op->equal(RONDB_RJ_COL_ROLE, (Uint32)role);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626 ||
            err.classification == NdbError::NoDataFound) {
            return 1;
        }
        return rondb_report_error(err, "journal_del commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_journal_scan(void *handle,
                            rondb_journal_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_txn, *a_role, *a_state, *a_remote;
    NdbRecAttr *a_src_parent, *a_dst_parent, *a_src_child;
    NdbRecAttr *a_src_name, *a_dst_name, *a_payload, *a_created_at;
    NdbError err;
    int next_rc;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_RENAME_JOURNAL);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                  "journal_scan startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "journal_scan getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "journal_scan readTuples");
    }

    a_txn = scan->getValue(RONDB_RJ_COL_TXN_ID, nullptr);
    a_role = scan->getValue(RONDB_RJ_COL_ROLE, nullptr);
    a_state = scan->getValue(RONDB_RJ_COL_STATE, nullptr);
    a_remote = scan->getValue(RONDB_RJ_COL_COORD_MDS, nullptr);
    a_src_parent = scan->getValue(RONDB_RJ_COL_SRC_PARENT, nullptr);
    a_dst_parent = scan->getValue(RONDB_RJ_COL_DST_PARENT, nullptr);
    a_src_child = scan->getValue(RONDB_RJ_COL_SRC_CHILD, nullptr);
    a_src_name = scan->getValue(RONDB_RJ_COL_SRC_NAME, nullptr);
    a_dst_name = scan->getValue(RONDB_RJ_COL_DST_NAME, nullptr);
    a_payload = scan->getValue(RONDB_RJ_COL_INODE_SNAP, nullptr);
    a_created_at = scan->getValue(RONDB_RJ_COL_CREATED_AT, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "journal_scan exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        struct mds_coord_journal_record record;

        std::memset(&record, 0, sizeof(record));
        record.txn_id = a_txn->u_64_value();
        record.role = (uint8_t)a_role->u_32_value();
        record.state = (uint8_t)a_state->u_32_value();
        record.remote_mds_id = a_remote->u_32_value();
        record.src_parent_fileid = a_src_parent->u_64_value();
        record.dst_parent_fileid = a_dst_parent->u_64_value();
        record.src_child_fileid = a_src_child->u_64_value();
        record.created_at_ns = a_created_at->u_64_value();

        if (rondb_decode_varbinary_string_attr(a_src_name,
                                               record.src_name,
                                               sizeof(record.src_name)) != 0 ||
            rondb_decode_varbinary_string_attr(a_dst_name,
                                               record.dst_name,
                                               sizeof(record.dst_name)) != 0 ||
            rondb_decode_lvb_value_attr(
                a_payload, record.payload,
                (uint32_t)sizeof(record.payload),
                &record.payload_len) != 0) {
            scan->close();
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }

        if (cb(&record, ctx) != 0) {
            break;
        }
    }
    if (next_rc != 0 && next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "journal_scan nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Layout state CRUD (schema v6)
 *   mds_layout_state   : PK=(fileid BIGUNSIGNED, stateid_other VARBINARY 12),
 *                        partition by fileid
 *   mds_layout_by_file : PK=(fileid, stateid_other) -- legacy index kept
 *   mds_ds_layout_idx  : PK=(ds_id, clientid, fileid), partition by fileid
 *
 * mds_layout_by_client was removed in v6; ix_layout_state_clientid
 * covers scan-by-clientid via an ordered index on the base table.
 * ----------------------------------------------------------------------- */

static int rondb_shim_layout_state_put_once(
    void *handle,
    const uint8_t sid_enc[14], uint32_t sid_enc_len,
    uint64_t clientid, uint64_t fileid,
    uint32_t iomode, uint64_t offset, uint64_t length, uint32_t seqid,
    const uint32_t *ds_ids, uint32_t ds_count)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ls_tbl, *lbf_tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    ls_tbl  = dict->getTable(RONDB_TBL_LAYOUT_STATE);
    lbf_tbl = dict->getTable(RONDB_TBL_LAYOUT_BY_FILE);
    if (ls_tbl == nullptr || lbf_tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(
            ls_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        err = rondb_get_ndb(state)->getNdbError();
        if (err.code == 266 || err.code == 274) { return err.code; }
        return rondb_report_error(err, "layout_put startTx");
    }

    op = tx->getNdbOperation(ls_tbl);
    if (op == nullptr) { goto layout_put_once_err; }
    op->writeTuple();
    (void)rondb_equal_u64(op, RONDB_LS_COL_FILEID, fileid);
    op->equal(RONDB_LS_COL_STATEID, (const char *)sid_enc, sid_enc_len);
    (void)rondb_set_value_u64(op, RONDB_LS_COL_CLIENTID, clientid);
    op->setValue(RONDB_LS_COL_IOMODE, iomode);
    (void)rondb_set_value_u64(op, RONDB_LS_COL_OFFSET, offset);
    (void)rondb_set_value_u64(op, RONDB_LS_COL_LENGTH, length);
    op->setValue(RONDB_LS_COL_SEQID, seqid);
    if (ls_tbl->getColumn(RONDB_LS_COL_GRANT_MDS) != nullptr) {
        op->setValue(RONDB_LS_COL_GRANT_MDS, (Uint32)0);
        (void)rondb_set_value_u64(op, RONDB_LS_COL_GRANT_EPOCH, (Uint64)0);
    }

    op = tx->getNdbOperation(lbf_tbl);
    if (op == nullptr) { goto layout_put_once_err; }
    op->writeTuple();
    (void)rondb_equal_u64(op, RONDB_LBF_COL_FILEID, fileid);
    op->equal(RONDB_LBF_COL_STATEID, (const char *)sid_enc, sid_enc_len);

    (void)ds_ids; (void)ds_count;

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 266 || err.code == 274) { return err.code; }
        return rondb_report_error(err, "layout_put commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;

layout_put_once_err:
    err = tx->getNdbError();
    rondb_get_ndb(state)->closeTransaction(tx);
    if (err.code == 266 || err.code == 274) { return err.code; }
    return rondb_report_error(err, "layout_put op");
}

/*
 * Renewal union-put (single NDB transaction).
 *
 * Reads the layout_state row under an exclusive lock, unions the byte
 * range with the caller's window, keeps the seqid monotonic and the
 * iomode RW-dominant, then updates in place.  The exclusive read makes
 * concurrent renewals of the same stateid serialize at the data node,
 * so no interleaving can lose a range or regress the seqid.
 *
 * Returns 0 on success, 3 when the row is absent (caller falls back to
 * the full insert), 266/274 on retryable NDB errors, -1 on hard error.
 */
static int rondb_shim_layout_state_union_once(
    void *handle,
    const uint8_t sid_enc[14], uint32_t sid_enc_len,
    uint64_t clientid, uint64_t fileid,
    uint32_t iomode, uint64_t offset, uint64_t length, uint32_t seqid)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ls_tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *a_off, *a_len, *a_seq, *a_mode;
    NdbError err;
    uint64_t u_off = 0;
    uint64_t u_len = 0;
    uint32_t u_seq;
    uint32_t u_mode;

    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    ls_tbl = dict->getTable(RONDB_TBL_LAYOUT_STATE);
    if (ls_tbl == nullptr) { return -1; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(
            ls_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        err = rondb_get_ndb(state)->getNdbError();
        if (err.code == 266 || err.code == 274) { return err.code; }
        return rondb_report_error(err, "layout_union startTx");
    }

    op = tx->getNdbOperation(ls_tbl);
    if (op == nullptr) { goto layout_union_err; }
    op->readTuple(NdbOperation::LM_Exclusive);
    (void)rondb_equal_u64(op, RONDB_LS_COL_FILEID, fileid);
    op->equal(RONDB_LS_COL_STATEID, (const char *)sid_enc, sid_enc_len);
    a_off  = op->getValue(RONDB_LS_COL_OFFSET, nullptr);
    a_len  = op->getValue(RONDB_LS_COL_LENGTH, nullptr);
    a_seq  = op->getValue(RONDB_LS_COL_SEQID, nullptr);
    a_mode = op->getValue(RONDB_LS_COL_IOMODE, nullptr);
    if (a_off == nullptr || a_len == nullptr ||
        a_seq == nullptr || a_mode == nullptr) {
        goto layout_union_err;
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 3; } /* row absent: full insert */
        if (err.code == 266 || err.code == 274) { return err.code; }
        return rondb_report_error(err, "layout_union read");
    }
    if (op->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 3;
    }

    layout_range_union_saturating(a_off->u_64_value(),
                                  a_len->u_64_value(),
                                  offset, length,
                                  &u_off, &u_len);
    u_seq = rondb_u32_max(a_seq->u_32_value(), seqid);
    /* RW dominates: a stateid ever granted RW must keep advertising
     * RW coverage to the recall scanner.  2 == LAYOUTIOMODE4_RW
     * (compound.h / layout_types.h; both are C-only headers this
     * C++ TU cannot include). */
    {
        const uint32_t k_iomode_rw = 2U;

        u_mode = (a_mode->u_32_value() == k_iomode_rw ||
                  iomode == k_iomode_rw)
                 ? k_iomode_rw : iomode;
    }

    op = tx->getNdbOperation(ls_tbl);
    if (op == nullptr) { goto layout_union_err; }
    op->updateTuple();
    (void)rondb_equal_u64(op, RONDB_LS_COL_FILEID, fileid);
    op->equal(RONDB_LS_COL_STATEID, (const char *)sid_enc, sid_enc_len);
    (void)rondb_set_value_u64(op, RONDB_LS_COL_CLIENTID, clientid);
    op->setValue(RONDB_LS_COL_IOMODE, u_mode);
    (void)rondb_set_value_u64(op, RONDB_LS_COL_OFFSET, u_off);
    (void)rondb_set_value_u64(op, RONDB_LS_COL_LENGTH, u_len);
    op->setValue(RONDB_LS_COL_SEQID, u_seq);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 266 || err.code == 274) { return err.code; }
        return rondb_report_error(err, "layout_union commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;

layout_union_err:
    err = tx->getNdbError();
    rondb_get_ndb(state)->closeTransaction(tx);
    if (err.code == 266 || err.code == 274) { return err.code; }
    return rondb_report_error(err, "layout_union op");
}

int rondb_shim_layout_state_union_put(void *handle,
                                      const uint8_t stateid_other[12],
                                      uint64_t clientid, uint64_t fileid,
                                      uint32_t iomode, uint64_t offset,
                                      uint64_t length, uint32_t seqid,
                                      const uint32_t *ds_ids,
                                      uint32_t ds_count)
{
    uint8_t sid_enc[14];
    uint32_t sid_enc_len = 0;
    int rc = -1;

    if (handle == nullptr || stateid_other == nullptr) { return -1; }
    if (rondb_encode_varbinary_value(stateid_other, 12, 1U,
                                     sid_enc, sizeof(sid_enc),
                                     &sid_enc_len) != 0) {
        return -1;
    }

    for (int attempt = 0; attempt < NDB_RETRY_MAX; attempt++) {
        rc = rondb_shim_layout_state_union_once(
                handle, sid_enc, sid_enc_len,
                clientid, fileid, iomode, offset, length, seqid);
        if (rc == 0) { return 0; }
        if (rc == 3) {
            /* Row absent (first grant with this stateid, or a
             * post-restart renewal): full insert, which also lays
             * down the layout_by_file row and the best-effort
             * ds_layout_idx rows. */
            return rondb_shim_layout_state_put(handle, stateid_other,
                                               clientid, fileid,
                                               iomode, offset, length,
                                               seqid, ds_ids, ds_count);
        }
        if (rc != 266 && rc != 274) { return rc; }
        struct timespec _ts;
        _ts.tv_sec  = 0;
        _ts.tv_nsec = (long)(NDB_RETRY_DELAY_US * (attempt + 1)
                             + rondb_retry_jitter_us()) * 1000L;
        nanosleep(&_ts, nullptr);
    }
    return -2;  /* exhausted retries */
}

/* Best-effort post-commit write of ds_layout_idx rows.  Decoupled from
 * the layout_state / layout_by_file transaction to reduce NDB row-lock
 * contention on the critical path (2 ops vs 2+N).  Failure is logged
 * but not propagated -- missing rows are tolerated by layout_state_del
 * (626=NoDataFound is explicitly ignored there) and by DS failover
 * (which can rebuild the index from a scan). */
static void rondb_shim_ds_layout_idx_put_best_effort(
    void *handle,
    uint64_t clientid, uint64_t fileid,
    const uint32_t *ds_ids, uint32_t ds_count)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *dli_tbl;
    NdbTransaction *tx;
    NdbOperation *op;

    if (state == nullptr || ds_ids == nullptr || ds_count == 0) { return; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return; }
    dli_tbl = dict->getTable(RONDB_TBL_DS_LAYOUT_IDX);
    if (dli_tbl == nullptr) { return; }

    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(
            dli_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) { return; }

    for (uint32_t i = 0; i < ds_count; i++) {
        op = tx->getNdbOperation(dli_tbl);
        if (op == nullptr) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return;
        }
        op->writeTuple();
        op->equal(RONDB_DLI_COL_DS_ID, (Uint32)ds_ids[i]);
        (void)rondb_equal_u64(op, RONDB_DLI_COL_CLIENTID, clientid);
        (void)rondb_equal_u64(op, RONDB_DLI_COL_FILEID, fileid);
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        NdbError idx_err = tx->getNdbError();
        if (idx_err.code != 0) {
            (void)rondb_report_error(idx_err, "layout_put ds_idx best_effort");
        }
    }
    rondb_get_ndb(state)->closeTransaction(tx);
}

int rondb_shim_layout_state_put(void *handle,
                                const uint8_t stateid_other[12],
                                uint64_t clientid, uint64_t fileid,
                                uint32_t iomode, uint64_t offset,
                                uint64_t length, uint32_t seqid,
                                const uint32_t *ds_ids, uint32_t ds_count)
{
    uint8_t sid_enc[14];
    uint32_t sid_enc_len = 0;
    int rc;

    if (handle == nullptr || stateid_other == nullptr) { return -1; }
    if (rondb_encode_varbinary_value(stateid_other, 12, 1U,
                                     sid_enc, sizeof(sid_enc),
                                     &sid_enc_len) != 0) {
        return -1;
    }

    for (int attempt = 0; attempt < NDB_RETRY_MAX; attempt++) {
        rc = rondb_shim_layout_state_put_once(
                handle, sid_enc, sid_enc_len,
                clientid, fileid,
                iomode, offset, length, seqid,
                ds_ids, ds_count);
        if (rc == 0) {
            rondb_shim_ds_layout_idx_put_best_effort(
                handle, clientid, fileid, ds_ids, ds_count);
            return 0;
        }
        if (rc != 266 && rc != 274) { return rc; }
        {
            struct timespec _ts;
            _ts.tv_sec  = 0;
            _ts.tv_nsec = (long)(NDB_RETRY_DELAY_US * (attempt + 1)
                             + rondb_retry_jitter_us()) * 1000L;
            nanosleep(&_ts, nullptr);
        }
    }
    {
        NdbError synth_err = {};
        synth_err.code = rc;
        synth_err.classification = (rc == 274)
            ? NdbError::TimeoutExpired
            : NdbError::TemporaryResourceError;
        synth_err.message = (rc == 266) ? "Lock wait timeout / deadlock"
                                        : "Time-out in NDB";
        (void)rondb_report_error(synth_err, "layout_put retry-exhausted");
    }
    return -1;
}


static int rondb_shim_layout_state_del_once(void *handle,
                                const uint8_t stateid_other[12],
                                uint64_t clientid, uint64_t fileid,
                                const uint32_t *ds_ids, uint32_t ds_count)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ls_tbl, *lbf_tbl, *dli_tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t sid_enc[14];
    uint32_t sid_enc_len = 0;

    if (state == nullptr || stateid_other == nullptr) { return -1; }
    if (rondb_encode_varbinary_value(stateid_other, 12, 1U,
                                     sid_enc, sizeof(sid_enc),
                                     &sid_enc_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    ls_tbl  = dict->getTable(RONDB_TBL_LAYOUT_STATE);
    lbf_tbl = dict->getTable(RONDB_TBL_LAYOUT_BY_FILE);
    dli_tbl = dict->getTable(RONDB_TBL_DS_LAYOUT_IDX);
    if (ls_tbl == nullptr || lbf_tbl == nullptr ||
        dli_tbl == nullptr) {
        return -1;
    }

    /* Hint on fileid partition. */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(
            ls_tbl, (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "layout_del startTx");
    }

    /* 1. Delete layout_state row. */
    op = tx->getNdbOperation(ls_tbl);
    if (op == nullptr) { goto layout_del_err; }
    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_LS_COL_FILEID, fileid);
    op->equal(RONDB_LS_COL_STATEID,
              (const char *)sid_enc, sid_enc_len);

    /* 2. Delete layout_by_file index row. */
    op = tx->getNdbOperation(lbf_tbl);
    if (op == nullptr) { goto layout_del_err; }
    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_LBF_COL_FILEID, fileid);
    op->equal(RONDB_LBF_COL_STATEID,
              (const char *)sid_enc, sid_enc_len);

    /* 3. Delete ds_layout_idx rows. Sort ds_ids so concurrent layout
     *    deletes take the shared ds_layout_idx locks in a consistent
     *    global order -- removes the lock-ordering deadlocks (NDB 266)
     *    when many removes contend on the same DS stripes. */
    (void)clientid;
    {
        std::vector<uint32_t> sorted_ds(ds_ids, ds_ids + ds_count);
        std::sort(sorted_ds.begin(), sorted_ds.end());
        for (uint32_t i = 0; i < ds_count; i++) {
            op = tx->getNdbOperation(dli_tbl);
            if (op == nullptr) { goto layout_del_err; }
            op->deleteTuple();
            op->equal(RONDB_DLI_COL_DS_ID, (Uint32)sorted_ds[i]);
            (void)rondb_equal_u64(op, RONDB_DLI_COL_CLIENTID, clientid);
            (void)rondb_equal_u64(op, RONDB_DLI_COL_FILEID, fileid);
        }
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        /* Ignore 626 (some rows may not exist). */
        if (err.code == 626 ||
            err.classification == NdbError::NoDataFound) {
            return 0;
        }
        /* 266/274 are retryable -- signal the wrapper to back off + retry. */
        if (err.code == 266 || err.code == 274) { return err.code; }
        return rondb_report_error(err, "layout_del commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;

layout_del_err:
    err = tx->getNdbError();
    rondb_get_ndb(state)->closeTransaction(tx);
    if (err.code == 266 || err.code == 274) { return err.code; }
    return rondb_report_error(err, "layout_del op");
}

/* Retry wrapper for layout_state_del. The delete spans multiple partitions
 * (layout_state / layout_by_file keyed by fileid; ds_layout_idx keyed by
 * ds_id), so under a concurrent multi-shard remove storm the shared
 * ds_layout_idx locks collide (NDB 266/274). Retry with jittered backoff so
 * transient deadlocks resolve instead of surfacing as errors and stalling
 * the remove phase. */
int rondb_shim_layout_state_del(void *handle,
                                const uint8_t stateid_other[12],
                                uint64_t clientid, uint64_t fileid,
                                const uint32_t *ds_ids, uint32_t ds_count)
{
    for (int attempt = 0; attempt < NDB_RETRY_MAX; attempt++) {
        int rc = rondb_shim_layout_state_del_once(
                handle, stateid_other, clientid, fileid, ds_ids, ds_count);
        if (rc != 266 && rc != 274) { return rc; }
        struct timespec _ts;
        _ts.tv_sec  = 0;
        _ts.tv_nsec = (long)(NDB_RETRY_DELAY_US * (attempt + 1)
                             + rondb_retry_jitter_us()) * 1000L;
        nanosleep(&_ts, nullptr);
    }
    {
        NdbError synth_err = {};
        synth_err.code = 266;
        synth_err.classification = NdbError::TimeoutExpired;
        synth_err.message = "layout_del retry-exhausted (266/274)";
        (void)rondb_report_error(synth_err, "layout_del retry-exhausted");
    }
    return -1;
}

/*
 * Schema v6: layout_state PK is (fileid, stateid_other).
 *
 * The stateid-only API (OP_TEST_STATEID, OP_LAYOUTCOMMIT) does not
 * carry fileid, so a single-row PK read is not possible.  The schema
 * defines an ordered index `ix_layout_state_stateid` on stateid_other
 * (rondb_schema.h); use a bounded index scan on that index to prune
 * to only the rows matching the requested stateid.  This is O(matches)
 * rather than O(total layout rows).  Falls back to a full table scan
 * with an NdbScanFilter when the index is absent (clusters without
 * ndb_index_stat system tables -- see createIndex code 4714 note).
 */
int rondb_shim_layout_get_by_stateid(void *handle,
                                     const uint8_t stateid_other[12],
                                     uint64_t *clientid, uint64_t *fileid,
                                     uint32_t *iomode, uint64_t *offset,
                                     uint64_t *length, uint32_t *seqid)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan = nullptr;
    NdbIndexScanOperation *iscan;
    NdbRecAttr *a_cid, *a_fid, *a_io, *a_off, *a_len, *a_seq, *a_sid;
    NdbError err;
    uint8_t sid_enc[14];
    uint32_t sid_enc_len = 0;
    int rc = 1; /* default: NOTFOUND */

    if (state == nullptr || stateid_other == nullptr) { return -1; }
    if (rondb_encode_varbinary_value(stateid_other, 12, 1U,
                                     sid_enc, sizeof(sid_enc),
                                     &sid_enc_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_LAYOUT_STATE);
    if (tbl == nullptr) { return -1; }

    /* Two attempts: the bounded index scan on ix_layout_state_stateid
     * first, then a table scan with a pushed-down stateid filter.
     *
     * The index attempt can fail in two distinct ways.  Creating the
     * scan operation returns nullptr when the index is absent from this
     * connection's dictionary cache -- handled inline below.  But the
     * operation can also be created and then fail at execute() time,
     * typically when the ndb_index_stat system tables were never
     * created (a deployment step, see docs/pnfs-lab-deploy-guide.md):
     * NDB reports 4243 and aborts the transaction, and every later
     * error on it surfaces as 4350 "Transaction already aborted".
     * Erroring out there made a missing deployment step look like a
     * server fault and, because this probe backs layout-stateid
     * renewal, cost the seqid continuity RFC 8881 S12.5.3 expects.
     * Retry the same lookup on the table-scan path instead: the result
     * is identical, only slower, and layout_state is small.
     */
    for (int attempt = 0; attempt < 2; attempt++) {
        const bool use_index = (attempt == 0);

        scan = nullptr;
        iscan = nullptr;

        tx = rondb_get_ndb(state)->startTransaction();
        if (tx == nullptr) {
            return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                     "layout_get_sid startTx");
        }

        if (use_index) {
            iscan = tx->getNdbIndexScanOperation(
                RONDB_IX_LS_STATEID, RONDB_TBL_LAYOUT_STATE);
            if (iscan == nullptr) {
                /* Index absent from this connection's cache: go
                 * straight to the table scan, no error worth
                 * reporting. */
                rondb_get_ndb(state)->closeTransaction(tx);
                continue;
            }
            if (iscan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
                err = iscan->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "layout_get_sid idx readTuples");
            }
            if (iscan->setBound(RONDB_LS_COL_STATEID,
                                NdbIndexScanOperation::BoundEQ,
                                sid_enc, sid_enc_len) != 0) {
                err = iscan->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "layout_get_sid setBound");
            }
            scan = iscan;
        } else {
            scan = tx->getNdbScanOperation(tbl);
            if (scan == nullptr) {
                err = tx->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "layout_get_sid getScanOp");
            }
            if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
                err = scan->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "layout_get_sid readTuples");
            }
            {
                NdbScanFilter filter(scan);
                filter.begin(NdbScanFilter::AND);
                filter.cmp(NdbScanFilter::COND_EQ,
                           tbl->getColumn(RONDB_LS_COL_STATEID)->getColumnNo(),
                           sid_enc, (Uint32)sid_enc_len);
                filter.end();
            }
        }

        a_cid = scan->getValue(RONDB_LS_COL_CLIENTID, nullptr);
        a_fid = scan->getValue(RONDB_LS_COL_FILEID, nullptr);
        a_io  = scan->getValue(RONDB_LS_COL_IOMODE, nullptr);
        a_off = scan->getValue(RONDB_LS_COL_OFFSET, nullptr);
        a_len = scan->getValue(RONDB_LS_COL_LENGTH, nullptr);
        a_seq = scan->getValue(RONDB_LS_COL_SEQID, nullptr);
        a_sid = scan->getValue(RONDB_LS_COL_STATEID, nullptr);
        if (a_cid == nullptr || a_fid == nullptr || a_io == nullptr ||
            a_off == nullptr || a_len == nullptr || a_seq == nullptr ||
            a_sid == nullptr) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }

        if (tx->execute(NdbTransaction::NoCommit) == -1) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            if (use_index) {
                /* Warn once per 64 occurrences: this is a persistent
                 * cluster-configuration condition, not a per-request
                 * event, and the retry keeps the lookup correct. */
                static int _sid_ix_warn = 0;
                if ((_sid_ix_warn++ & 0x3F) == 0) {
                    std::fprintf(stderr,
                        "WARN: layout_get_sid: index %s unusable "
                        "(code=%d), falling back to table scan -- create "
                        "the ndb_index_stat system tables "
                        "(ndb_index_stat --sys-create-if-not-exist) and "
                        "restart pnfs-mds to restore the fast path\n",
                        RONDB_IX_LS_STATEID, err.code);
                }
                continue;
            }
            return rondb_report_error(err, "layout_get_sid exec");
        }

        int scan_rc;
        while ((scan_rc = scan->nextResult(true)) == 0) {
            /* Defensive stateid equality recheck. */
            const char *ref = a_sid->aRef();
            if (ref == nullptr) { continue; }
            uint32_t row_len = (uint32_t)(uint8_t)ref[0];
            if (row_len != 12 ||
                std::memcmp(ref + 1, stateid_other, 12) != 0) {
                continue;
            }
            if (clientid != nullptr) { *clientid = a_cid->u_64_value(); }
            if (fileid != nullptr)   { *fileid   = a_fid->u_64_value(); }
            if (iomode != nullptr)   { *iomode   = a_io->u_32_value(); }
            if (offset != nullptr)   { *offset   = a_off->u_64_value(); }
            if (length != nullptr)   { *length   = a_len->u_64_value(); }
            if (seqid != nullptr)    { *seqid    = a_seq->u_32_value(); }
            rc = 0;
            break;
        }
        if (scan_rc != 0 && scan_rc != 1) {
            err = scan->getNdbError();
            scan->close();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "layout_get_sid nextResult");
        }
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rc;
    }

    /* Unreachable in practice: the table-scan attempt always returns
     * or reports an error above.  Kept so the function has a defined
     * result if that ever changes. */
    return rc;
}

int rondb_shim_layout_scan_for_file(void *handle, uint64_t fileid,
                                    int *has_layout)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *lbf_tbl;
    const NdbDictionary::Index *ix;
    NdbTransaction *tx;
    NdbIndexScanOperation *scan;
    NdbError err;
    int next_rc;

    if (state == nullptr || has_layout == nullptr) { return -1; }
    *has_layout = 0;

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    lbf_tbl = dict->getTable(RONDB_TBL_LAYOUT_BY_FILE);
    if (lbf_tbl == nullptr) { return -1; }

    /*
     * Partition-pruned index probe on ix_layout_by_file_fileid -- same
     * BoundEQ(fileid) path as rondb_shim_layout_iter_file Step 1, but
     * stop after the first tuple.  Replaces the prior NdbScanOperation
     * + NdbScanFilter pushdown, which visited every fragment and cost
     * ~230 ms p50 on the lab cluster when used as the unlink empty-
     * layout fast path.
     */
    ix = rondb_resolve_index(dict, RONDB_IX_LBF_FILEID,
                             RONDB_TBL_LAYOUT_BY_FILE);
    if (ix == nullptr) {
        return rondb_report_error(dict->getNdbError(),
                                 "layout_scan_file getIndex");
    }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "layout_scan_file startTx");
    }

    scan = tx->getNdbIndexScanOperation(ix);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "layout_scan_file getIndexScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "layout_scan_file readTuples");
    }

    if (scan->setBound(RONDB_LBF_COL_FILEID,
                       NdbIndexScanOperation::BoundEQ,
                       &fileid) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "layout_scan_file setBound");
    }

    (void)scan->getValue(RONDB_LBF_COL_FILEID, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "layout_scan_file exec");
    }

    next_rc = scan->nextResult(true);
    if (next_rc == 0) {
        *has_layout = 1;
    } else if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "layout_scan_file nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/*
 * Schema v6: collect every (fileid, stateid_other) pair held by
 * clientid then delete each row.  Uses a bounded index scan on
 * ix_layout_state_clientid when the index is available, falling back
 * to a table scan + NdbScanFilter equality otherwise.
 */
int rondb_shim_layout_del_all_for_client(void *handle, uint64_t clientid)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *ls_tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan = nullptr;
    NdbIndexScanOperation *iscan;
    NdbRecAttr *a_cid, *a_fid, *a_sid;
    NdbError err;
    int next_rc;
    Uint64 bound_cid = (Uint64)clientid;
    struct hit {
        uint64_t fid;
        std::string sid;
    };
    std::vector<hit> hits;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    ls_tbl = dict->getTable(RONDB_TBL_LAYOUT_STATE);
    if (ls_tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "layout_del_client startTx");
    }

    /* Fast path: bounded index scan on ix_layout_state_clientid. */
    iscan = tx->getNdbIndexScanOperation(
        RONDB_IX_LS_CLIENTID, RONDB_TBL_LAYOUT_STATE);
    if (iscan != nullptr) {
        if (iscan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
            err = iscan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "layout_del_client idx readTuples");
        }
        if (iscan->setBound(RONDB_LS_COL_CLIENTID,
                            NdbIndexScanOperation::BoundEQ,
                            &bound_cid) != 0) {
            err = iscan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "layout_del_client setBound");
        }
        scan = iscan;
    } else {
        /* Fallback: full table scan + filter. */
        scan = tx->getNdbScanOperation(ls_tbl);
        if (scan == nullptr) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "layout_del_client getScanOp");
        }
        if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
            err = scan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "layout_del_client readTuples");
        }
        {
            NdbScanFilter filter(scan);
            filter.begin(NdbScanFilter::AND);
            filter.eq(ls_tbl->getColumn(RONDB_LS_COL_CLIENTID)->getColumnNo(),
                      (Uint64)clientid);
            filter.end();
        }
    }

    a_cid = scan->getValue(RONDB_LS_COL_CLIENTID, nullptr);
    a_fid = scan->getValue(RONDB_LS_COL_FILEID, nullptr);
    a_sid = scan->getValue(RONDB_LS_COL_STATEID, nullptr);
    if (a_cid == nullptr || a_fid == nullptr || a_sid == nullptr) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "layout_del_client exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        /* Defensive equality recheck. */
        if (a_cid->u_64_value() != clientid) {
            continue;
        }
        uint64_t row_fid = a_fid->u_64_value();
        const char *ref = a_sid->aRef();
        if (ref == nullptr) {
            continue;
        }
        uint32_t vb_len = (uint32_t)(uint8_t)ref[0];
        if (vb_len != 12) {
            continue;
        }
        hit h;
        h.fid = row_fid;
        h.sid.assign(ref + 1, 12);
        hits.push_back(std::move(h));
    }
    if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "layout_del_client nextResult");
    }
    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);

    for (const hit &h : hits) {
        (void)rondb_shim_layout_state_del(
            handle, (const uint8_t *)h.sid.data(),
            clientid, h.fid, nullptr, 0);
    }

    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 8A+ -- ds_layout_idx scan by ds_id
 * ----------------------------------------------------------------------- */

int rondb_shim_ds_layout_idx_scan(void *handle, uint32_t ds_id,
                                  rondb_ds_layout_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_cid, *a_fid;
    NdbError err;
    int next_rc;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DS_LAYOUT_IDX);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "dli_scan startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dli_scan getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dli_scan readTuples");
    }

    {
        NdbScanFilter filter(scan);
        filter.begin(NdbScanFilter::AND);
        filter.eq(tbl->getColumn(RONDB_DLI_COL_DS_ID)->getColumnNo(),
                  (Uint32)ds_id);
        filter.end();
    }

    a_cid = scan->getValue(RONDB_DLI_COL_CLIENTID, nullptr);
    a_fid = scan->getValue(RONDB_DLI_COL_FILEID, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dli_scan exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        int cb_rc = cb(a_cid->u_64_value(), a_fid->u_64_value(), ctx);
        if (cb_rc != 0) {
            break;
        }
    }
    if (next_rc != 0 && next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dli_scan nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 8A+ -- layout_by_file iteration with layout_state join
 * ----------------------------------------------------------------------- */

int rondb_shim_layout_iter_file(void *handle, uint64_t fileid,
                                rondb_layout_file_iter_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *lbf_tbl;
    const NdbDictionary::Index *ix;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_sid;
    NdbError err;
    int next_rc;
    std::vector<std::string> stateids;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    lbf_tbl = dict->getTable(RONDB_TBL_LAYOUT_BY_FILE);
    if (lbf_tbl == nullptr) { return -1; }
    ix = rondb_resolve_index(dict, RONDB_IX_LBF_FILEID,
                             RONDB_TBL_LAYOUT_BY_FILE);
    if (ix == nullptr) {
        /* rondb_resolve_index calls dict->invalidateTable() on a 4243 miss,
         * making the earlier lbf_tbl pointer stale.  Re-fetch before using
         * it in startTransaction() to avoid a SIGSEGV inside libndbclient. */
        lbf_tbl = dict->getTable(RONDB_TBL_LAYOUT_BY_FILE);
        if (lbf_tbl == nullptr) { return -1; }
    }

    /* Partition-pruned startTransaction: fileid is the table partition key,
     * so this hint routes the NDB operation to the correct fragment even
     * when we fall back from the index scan to a full table scan. */
    {
        uint8_t pk_buf[8];
        rondb_put_hint_u64(pk_buf, fileid);
        tx = rondb_get_ndb(state)->startTransaction(lbf_tbl,
                                                    (const char *)pk_buf, 8);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "layout_iter_file startTx");
    }

    if (ix != nullptr) {
        /*
         * Fast path: partition-pruned ordered-index scan of mds_layout_by_file
         * for every stateid_other recorded against `fileid`.  fileid is the
         * partition key and the leading PK column, so an NdbIndexScanOperation
         * with BoundEQ(fileid) reads only the matching rows from a single
         * fragment -- one NDB round-trip regardless of global cardinality.
         */
        NdbIndexScanOperation *ixscan = tx->getNdbIndexScanOperation(ix);
        if (ixscan == nullptr) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "layout_iter_file getIndexScanOp");
        }
        if (ixscan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
            err = ixscan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "layout_iter_file readTuples");
        }
        if (ixscan->setBound(RONDB_LBF_COL_FILEID,
                             NdbIndexScanOperation::BoundEQ,
                             &fileid) != 0) {
            err = ixscan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "layout_iter_file setBound");
        }
        scan = ixscan;
    } else {
        /* Fallback: full table scan with pushed-down filter.
         *
         * ix_layout_by_file_fileid returned code=4243 (Index not found) on
         * this pool connection's per-connection NDB dictionary cache.  This
         * happens when the index was created on a different Ndb instance and
         * the cache on this connection has not yet been refreshed.
         *
         * The startTransaction() partition key hint above still prunes the
         * scan to the one NDB fragment that owns this fileid, so the scan
         * visits only rows for this file -- no global cardinality penalty.
         */
        static int _ix_warn = 0;
        if ((_ix_warn++ & 0x3F) == 0) {
            std::fprintf(stderr,
                "WARN: layout_iter_file: index %s unavailable (4243), "
                "falling back to partition-pruned table scan\n",
                RONDB_IX_LBF_FILEID);
        }
        NdbScanOperation *tscan = tx->getNdbScanOperation(lbf_tbl);
        if (tscan == nullptr) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "layout_iter_file getScanOp");
        }
        if (tscan->readTuples(NdbOperation::LM_CommittedRead,
                              NdbScanOperation::SF_TupScan) != 0) {
            err = tscan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "layout_iter_file readTuples");
        }
        {
            NdbScanFilter filter(tscan);
            filter.begin(NdbScanFilter::AND);
            filter.eq(
                lbf_tbl->getColumn(RONDB_LBF_COL_FILEID)->getColumnNo(),
                (Uint64)fileid);
            filter.end();
        }
        scan = tscan;
    }

    a_sid = scan->getValue(RONDB_LBF_COL_STATEID, nullptr);
    if (a_sid == nullptr) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "layout_iter_file exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        const char *ref = a_sid->aRef();
        if (ref != nullptr) {
            uint32_t vb_len = (uint32_t)(uint8_t)ref[0];
            if (vb_len == 12) {
                stateids.emplace_back(ref + 1, 12);
            }
        }
    }
    if (next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "layout_iter_file nextResult");
    }
    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);

    /* Step 2: for each stateid, read layout_state to get details,
     * then invoke the callback. */
    for (const std::string &sid : stateids) {
        uint64_t cid = 0;
        uint32_t iomode = 0, seqid = 0;
        int rc = rondb_shim_layout_get_by_stateid(
            handle, (const uint8_t *)sid.data(),
            &cid, nullptr, &iomode, nullptr, nullptr, &seqid);
        if (rc == 0) {
            int cb_rc = cb(cid, (const uint8_t *)sid.data(),
                          seqid, iomode, ctx);
            if (cb_rc != 0) {
                break;
            }
        }
        /* rc == 1 (NOTFOUND): stale index entry, skip. */
    }

    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 8A -- Client recovery CRUD (mds_client_recovery: PK=clientid)
 *
 * Ownership: every row records (owner_mds_id, owner_boot_epoch) of the
 * MDS that served the client's CREATE_SESSION -- the caller passes its
 * own identity.  rondb_shim_recovery_scan returns that owner's rows
 * (filter 0 = every row), which is how a promoting standby loads its
 * dead partner's clients and how an MDS finds its own clients after a
 * restart.  Rows written by pre-ownership binaries carry owner 0 =
 * unassigned and, like unassigned mds_gc_queue rows, stay visible to
 * every owner filter; rows explicitly owned by another MDS never are.
 * ----------------------------------------------------------------------- */

int rondb_shim_recovery_put(void *handle, uint64_t clientid,
                            const uint8_t *co_ownerid,
                            uint32_t co_ownerid_len,
                            const uint8_t verifier[8],
                            uint32_t owner_mds_id,
                            uint64_t owner_boot_epoch)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t co_enc[1024 + 4];
    uint32_t co_enc_len = 0;

    if (state == nullptr || verifier == nullptr ||
        (co_ownerid_len > 0 && co_ownerid == nullptr) ||
        co_ownerid_len > 1024) {
        return -1;
    }
    if (rondb_encode_varbinary_value(co_ownerid, co_ownerid_len, 2U,
                                     co_enc, sizeof(co_enc),
                                     &co_enc_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_CLIENT_RECOVERY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "recovery_put startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "recovery_put writeOp");
    }
    op->writeTuple();
    (void)rondb_equal_u64(op, RONDB_CR_COL_CLIENTID, clientid);
    op->setValue(RONDB_CR_COL_CO_OWNERID,
                 (const char *)co_enc, co_enc_len);
    op->setValue(RONDB_CR_COL_VERIFIER,
                 (const char *)verifier, 8);
    /* Owner identity of the serving MDS (see the block comment above). */
    op->setValue(RONDB_CR_COL_OWNER_MDS, (Uint32)owner_mds_id);
    (void)rondb_set_value_u64(op, RONDB_CR_COL_OWNER_EPOCH,
                              (Uint64)owner_boot_epoch);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "recovery_put commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_recovery_del(void *handle, uint64_t clientid)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_CLIENT_RECOVERY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "recovery_del startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "recovery_del delOp");
    }
    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_CR_COL_CLIENTID, clientid);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 0; }
        return rondb_report_error(err, "recovery_del commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_recovery_get(void *handle, uint64_t clientid,
                            uint8_t *co_ownerid,
                            uint32_t *co_ownerid_len,
                            uint8_t verifier[8])
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *a_co, *a_ver;
    NdbError err;

    if (state == nullptr || co_ownerid_len == nullptr ||
        verifier == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_CLIENT_RECOVERY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "recovery_get startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "recovery_get readOp");
    }
    op->readTuple(NdbOperation::LM_CommittedRead);
    (void)rondb_equal_u64(op, RONDB_CR_COL_CLIENTID, clientid);
    a_co  = op->getValue(RONDB_CR_COL_CO_OWNERID, nullptr);
    a_ver = op->getValue(RONDB_CR_COL_VERIFIER, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "recovery_get exec");
    }

    {
        NdbError op_err = op->getNdbError();
        if (op_err.code == 626 ||
            op_err.classification == NdbError::NoDataFound) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return 1;
        }
    }

    /* Decode co_ownerid (LONGVARBINARY: 2-byte LE prefix). */
    {
        const char *ref = a_co->aRef();
        uint32_t data_len = 0;

        if (ref != nullptr) {
            data_len = (uint32_t)(uint8_t)ref[0] |
                       ((uint32_t)(uint8_t)ref[1] << 8);
            if (co_ownerid != nullptr && data_len > 0) {
                uint32_t copy = data_len;
                if (copy > 1024) { copy = 1024; }
                std::memcpy(co_ownerid, ref + 2, copy);
            }
        }
        *co_ownerid_len = data_len;
    }

    /* Decode verifier (BINARY(8): no length prefix). */
    {
        const char *vref = a_ver->aRef();
        if (vref != nullptr) {
            std::memcpy(verifier, vref, 8);
        } else {
            std::memset(verifier, 0, 8);
        }
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 8A+ -- Recovery record scan (full table scan with owner filter)
 * ----------------------------------------------------------------------- */

int rondb_shim_recovery_scan(void *handle, uint32_t filter_mds_id,
                             rondb_recovery_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_cid, *a_mds, *a_epoch;
    NdbError err;
    int next_rc;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_CLIENT_RECOVERY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "recovery_scan startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "recovery_scan getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "recovery_scan readTuples");
    }

    /* Owner filter: this owner's rows plus unassigned (owner 0) rows;
     * a zero filter lists everything (see the block comment above). */
    if (filter_mds_id != 0) {
        int col_no = tbl->getColumn(RONDB_CR_COL_OWNER_MDS)->getColumnNo();
        NdbScanFilter filter(scan);
        filter.begin(NdbScanFilter::OR);
        filter.eq(col_no, (Uint32)filter_mds_id);
        filter.eq(col_no, (Uint32)0);
        filter.end();
    }

    a_cid   = scan->getValue(RONDB_CR_COL_CLIENTID, nullptr);
    a_mds   = scan->getValue(RONDB_CR_COL_OWNER_MDS, nullptr);
    a_epoch = scan->getValue(RONDB_CR_COL_OWNER_EPOCH, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "recovery_scan exec");
    }

    while ((next_rc = scan->nextResult(true)) == 0) {
        int cb_rc = cb(a_cid->u_64_value(),
                       a_mds->u_32_value(),
                       a_epoch->u_64_value(), ctx);
        if (cb_rc != 0) {
            break;
        }
    }
    if (next_rc != 0 && next_rc != 1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "recovery_scan nextResult");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 9A -- Node registry DDL + CRUD
 *
 * Registry contract (mds_cluster.h): register is a conditional upsert
 * on boot_epoch, heartbeat and deregister are epoch-guarded, and every
 * timestamp is the writer's CLOCK_REALTIME in nanoseconds (the
 * watchdog compares against its own CLOCK_REALTIME).
 *
 * Epoch guard.  heartbeat and deregister run an NDB interpreted
 * program at the data node:
 *
 *     if (row.boot_epoch == expected) goto ok;
 *     interpret_exit_nok(k_nr_epoch_mismatch);
 *   ok:
 *     interpret_exit_ok();
 *
 * so the compare and the mutation are one primary-key operation in
 * one round trip -- no read-before-write.  register also needs
 * insert-if-absent, which no single interpreted operation expresses,
 * so it takes the row with an exclusive read and inserts or
 * conditionally updates inside the same transaction (two round trips,
 * once per boot).
 * ----------------------------------------------------------------------- */

/* Application-defined interpreted-program exit code for a boot_epoch
 * mismatch.  NdbOperation.hpp reserves 626 and [6000, 6999] for
 * interpret_exit_nok(); 626 already means "row not found" here. */
static constexpr int k_nr_epoch_mismatch = 6001;

/* Non-key node-registry columns, encoded once per register call. */
struct rondb_nr_row {
    uint64_t boot_epoch;
    uint32_t nfs_port;
    uint32_t grpc_port;
    uint64_t now_ns;
    uint8_t  hostname_value[258];   /* Varchar(255): 1-byte length prefix */
    uint32_t hostname_value_len;
    uint8_t  ver_value[66];         /* Varchar(64): 1-byte length prefix */
    uint32_t ver_value_len;
};

/* Set every non-key node-registry column of @row on @op (insert or
 * update; the key is defined by the caller with equal()). */
static void rondb_nr_set_row(NdbOperation *op, const struct rondb_nr_row *row)
{
    (void)rondb_set_value_u64(op, RONDB_NR_COL_BOOT_EPOCH, row->boot_epoch);
    op->setValue(RONDB_NR_COL_HOSTNAME,
                 (const char *)row->hostname_value, row->hostname_value_len);
    op->setValue(RONDB_NR_COL_NFS_PORT, (Uint32)row->nfs_port);
    op->setValue(RONDB_NR_COL_GRPC_PORT, (Uint32)row->grpc_port);
    op->setValue(RONDB_NR_COL_STATE, (Uint32)RONDB_NR_STATE_ACTIVE);
    (void)rondb_set_value_u64(op, RONDB_NR_COL_HEARTBEAT_NS, row->now_ns);
    op->setValue(RONDB_NR_COL_SW_VERSION,
                 (const char *)row->ver_value, row->ver_value_len);
}

/* Emit the epoch guard (see the section comment) on an interpreted
 * update or delete.  Must run after the key is defined with equal()
 * and before any setValue(): the NdbOperation API lays the program
 * down in definition order and a setValue() closes the program
 * section.  Returns 0, or -1 with the error on @op. */
static int rondb_nr_emit_epoch_guard(NdbOperation *op,
                                     const NdbDictionary::Table *tbl,
                                     uint64_t boot_epoch)
{
    const NdbDictionary::Column *col = tbl->getColumn(RONDB_NR_COL_BOOT_EPOCH);
    /* Bigunsigned compares as a native Uint64 -- the column's storage
     * format, the same bytes rondb_set_value_u64 writes. */
    Uint64 expected = static_cast<Uint64>(boot_epoch);

    if (col == nullptr) {
        return -1;
    }
    if (op->branch_col_eq((Uint32)col->getColumnNo(), &expected,
                          (Uint32)sizeof(expected), false, 0U) != 0 ||
        op->interpret_exit_nok((Uint32)k_nr_epoch_mismatch) != 0 ||
        op->def_label(0) < 0 ||
        op->interpret_exit_ok() != 0) {
        return -1;
    }
    return 0;
}

/* One register attempt inside one transaction.  Returns 0 (row
 * written), 1 (a row with an equal or higher boot_epoch exists;
 * nothing written), 2 (the row was absent but a concurrent insert won
 * the race: re-run so the epoch rule is applied to the winner's row),
 * or -1 (error, already reported). */
static int rondb_nr_register_once(rondb_shim_handle *state,
                                  const NdbDictionary::Table *tbl,
                                  uint32_t mds_id,
                                  const struct rondb_nr_row *row)
{
    Ndb *ndb = rondb_get_ndb(state);
    NdbTransaction *tx;
    NdbOperation *read_op;
    NdbOperation *write_op;
    NdbRecAttr *a_epoch;
    NdbError err;
    bool exists;

    if (ndb == nullptr) {
        return -1;
    }
    tx = ndb->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(ndb->getNdbError(), "mds_register startTx");
    }

    /* Exclusive read: a concurrent register of the same mds_id waits
     * on this row lock and then sees this attempt's committed epoch. */
    read_op = tx->getNdbOperation(tbl);
    if (read_op == nullptr) {
        err = tx->getNdbError();
        ndb->closeTransaction(tx);
        return rondb_report_error(err, "mds_register readOp");
    }
    read_op->readTuple(NdbOperation::LM_Exclusive);
    read_op->equal(RONDB_NR_COL_MDS_ID, (Uint32)mds_id);
    a_epoch = read_op->getValue(RONDB_NR_COL_BOOT_EPOCH, nullptr);
    if (a_epoch == nullptr) {
        err = tx->getNdbError();
        ndb->closeTransaction(tx);
        return rondb_report_error(err, "mds_register getValue");
    }

    /* AO_IgnoreError keeps the transaction open when the row is absent
     * (626 stays a per-operation result instead of aborting), the same
     * read phase rondb_shim_lock_acquire uses. */
    if (tx->execute(NdbTransaction::NoCommit,
                    NdbOperation::AO_IgnoreError) == -1) {
        err = tx->getNdbError();
        ndb->closeTransaction(tx);
        return rondb_report_error(err, "mds_register read");
    }
    err = read_op->getNdbError();
    if (err.code != 0 && !rondb_lock_row_not_found(err)) {
        ndb->closeTransaction(tx);
        return rondb_report_error(err, "mds_register readOp result");
    }
    exists = !rondb_lock_row_not_found(err);

    if (exists && a_epoch->u_64_value() >= row->boot_epoch) {
        /* An equal or newer incarnation holds the row: refuse.  Closing
         * the uncommitted transaction rolls it back and drops the lock. */
        ndb->closeTransaction(tx);
        return 1;
    }

    write_op = tx->getNdbOperation(tbl);
    if (write_op == nullptr) {
        err = tx->getNdbError();
        ndb->closeTransaction(tx);
        return rondb_report_error(err, "mds_register writeOp");
    }
    if (exists) {
        write_op->updateTuple();   /* lower epoch: replace under the lock */
    } else {
        write_op->insertTuple();
    }
    write_op->equal(RONDB_NR_COL_MDS_ID, (Uint32)mds_id);
    rondb_nr_set_row(write_op, row);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        ndb->closeTransaction(tx);
        if (!exists && err.classification == NdbError::ConstraintViolation) {
            return 2;   /* insert raced another registrar */
        }
        return rondb_report_error(err, "mds_register commit");
    }

    ndb->closeTransaction(tx);
    return 0;
}

static int rondb_define_node_registry_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_NODE_REGISTRY);
    rondb_add_unsigned(tbl, RONDB_NR_COL_MDS_ID);
    {
        NdbDictionary::Column &pk = *tbl.getColumn(RONDB_NR_COL_MDS_ID);
        pk.setPrimaryKey(true);
        pk.setPartitionKey(true);
        pk.setNullable(false);
    }
    rondb_add_bigunsigned(tbl, RONDB_NR_COL_BOOT_EPOCH, false, false);
    {
        NdbDictionary::Column col;
        col.setName(RONDB_NR_COL_HOSTNAME);
        col.setType(NdbDictionary::Column::Varchar);
        col.setLength(255);
        col.setNullable(false);
        tbl.addColumn(col);
    }
    rondb_add_unsigned(tbl, RONDB_NR_COL_NFS_PORT);
    rondb_add_unsigned(tbl, RONDB_NR_COL_GRPC_PORT);
    rondb_add_unsigned(tbl, RONDB_NR_COL_STATE);
    rondb_add_bigunsigned(tbl, RONDB_NR_COL_HEARTBEAT_NS, false, false);
    {
        NdbDictionary::Column col;
        col.setName(RONDB_NR_COL_SW_VERSION);
        col.setType(NdbDictionary::Column::Varchar);
        col.setLength(64);
        col.setNullable(true);
        tbl.addColumn(col);
    }
    return rondb_create_table_if_not_exists(dict, tbl);
}

int rondb_shim_mds_register(void *handle, uint32_t mds_id,
                            uint64_t boot_epoch,
                            const char *hostname,
                            uint16_t nfs_port, uint16_t grpc_port)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    struct rondb_nr_row row;
    char ver_buf[16];
    int rc;

    if (state == nullptr || hostname == nullptr) { return -1; }

    std::memset(&row, 0, sizeof(row));
    row.boot_epoch = boot_epoch;
    row.nfs_port = nfs_port;
    row.grpc_port = grpc_port;
    if (rondb_now_ns(&row.now_ns) != 0) {
        return -1;
    }
    if (rondb_encode_varbinary_string(hostname, 1U,
                                      row.hostname_value,
                                      sizeof(row.hostname_value),
                                      &row.hostname_value_len) != 0) {
        return -1;
    }
    std::snprintf(ver_buf, sizeof(ver_buf), "%u.%u.%u",
                  (unsigned)PNFS_MDS_VERSION_MAJOR,
                  (unsigned)PNFS_MDS_VERSION_MINOR,
                  (unsigned)PNFS_MDS_VERSION_PATCH);
    if (rondb_encode_varbinary_string(ver_buf, 1U,
                                      row.ver_value, sizeof(row.ver_value),
                                      &row.ver_value_len) != 0) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_NODE_REGISTRY);
    if (tbl == nullptr) { return -1; }

    rc = rondb_nr_register_once(state, tbl, mds_id, &row);
    if (rc == 2) {
        /* NDB holds no lock on an absent key, so two fresh registrations
         * of one mds_id can both see "absent" and both insert.  The
         * loser re-reads exactly once: the winner's row now exists and
         * the epoch rule decides between replace and EXISTS. */
        std::fprintf(stderr,
            "WARN: mds_register mds_id=%u lost an insert race; "
            "re-reading the winner's row\n", (unsigned)mds_id);
        rc = rondb_nr_register_once(state, tbl, mds_id, &row);
        if (rc == 2) {
            std::fprintf(stderr,
                "ERROR: mds_register mds_id=%u raced twice\n",
                (unsigned)mds_id);
            return -1;
        }
    }
    return rc;
}

int rondb_shim_mds_heartbeat(void *handle, uint32_t mds_id,
                             uint64_t boot_epoch)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint64_t now_ns;

    if (state == nullptr) { return -1; }
    if (rondb_now_ns(&now_ns) != 0) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_NODE_REGISTRY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "mds_heartbeat startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "mds_heartbeat getOp");
    }

    /* Epoch-guarded update: the program aborts the operation with
     * k_nr_epoch_mismatch unless row.boot_epoch == boot_epoch.  Only
     * last_heartbeat_ns is written; boot_epoch is never overwritten by
     * a heartbeat, so an old incarnation cannot clobber its
     * replacement's registration. */
    if (op->interpretedUpdateTuple() != 0 ||
        op->equal(RONDB_NR_COL_MDS_ID, (Uint32)mds_id) != 0 ||
        rondb_nr_emit_epoch_guard(op, tbl, boot_epoch) != 0 ||
        rondb_set_value_u64(op, RONDB_NR_COL_HEARTBEAT_NS, now_ns) != 0) {
        err = op->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "mds_heartbeat define");
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; } /* row not found */
        if (err.code == k_nr_epoch_mismatch) { return 2; } /* stale epoch */
        return rondb_report_error(err, "mds_heartbeat commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_mds_deregister(void *handle, uint32_t mds_id,
                              uint64_t boot_epoch)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_NODE_REGISTRY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "mds_deregister startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "mds_deregister getOp");
    }

    /* Epoch-guarded delete: a late shutdown of an old incarnation must
     * not remove its replacement's row. */
    if (op->interpretedDeleteTuple() != 0 ||
        op->equal(RONDB_NR_COL_MDS_ID, (Uint32)mds_id) != 0 ||
        rondb_nr_emit_epoch_guard(op, tbl, boot_epoch) != 0) {
        err = op->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "mds_deregister define");
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 0; } /* already gone: a retried shutdown */
        if (err.code == k_nr_epoch_mismatch) { return 2; } /* not our row */
        return rondb_report_error(err, "mds_deregister commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_mds_scan_stale(void *handle, uint64_t threshold_ns,
                              rondb_stale_node_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_mds, *a_epoch, *a_hb;
    NdbError err;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_NODE_REGISTRY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "scan_stale startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "scan_stale getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "scan_stale readTuples");
    }

    a_mds   = scan->getValue(RONDB_NR_COL_MDS_ID, nullptr);
    a_epoch = scan->getValue(RONDB_NR_COL_BOOT_EPOCH, nullptr);
    a_hb    = scan->getValue(RONDB_NR_COL_HEARTBEAT_NS, nullptr);

    if (a_mds == nullptr || a_epoch == nullptr || a_hb == nullptr) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "scan_stale getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "scan_stale exec");
    }

    for (;;) {
        int rc = scan->nextResult(true);
        if (rc == 1) { break; }   /* no more rows */
        if (rc == -1) {
            err = scan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "scan_stale next");
        }

        uint64_t hb = a_hb->u_64_value();
        if (hb < threshold_ns) {
            int cbrc = cb(a_mds->u_32_value(),
                          a_epoch->u_64_value(),
                          hb, ctx);
            if (cbrc != 0) { break; }
        }
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 9A -- Range-based counter allocation (CAS pattern)
 *
 * Used for fileid_counter and gc_seq_counter to avoid hot-row
 * contention under multi-MDS concurrent writes.
 * ----------------------------------------------------------------------- */

static int rondb_shim_alloc_counter_range(void *handle,
                                          const char *key_name,
                                          uint32_t batch_size,
                                          uint64_t *range_start)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *val_attr;
    NdbError err;
    uint64_t old_val;
    char key_buf[64];

    if (state == nullptr || range_start == nullptr || batch_size == 0 ||
        key_name == nullptr) {
        return -1;
    }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_META);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "alloc_range startTx");
    }

    /* Read with exclusive lock. */
    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "alloc_range readOp");
    }
    op->readTuple(NdbOperation::LM_Exclusive);
    std::memset(key_buf, ' ', sizeof(key_buf));
    std::strncpy(key_buf, key_name, sizeof(key_buf) - 1);
    op->equal(RONDB_META_COL_KEY, key_buf);
    val_attr = op->getValue(RONDB_META_COL_VAL, nullptr);
    /* See fileid_batch_alloc: NULL NdbRecAttr must abort before use. */
    if (val_attr == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "alloc_range getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "alloc_range read exec");
    }

    old_val = val_attr->u_64_value();

    /* Update counter = old + batch_size. */
    {
        NdbOperation *upd = tx->getNdbOperation(tbl);
        if (upd == nullptr) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "alloc_range updOp");
        }
        upd->updateTuple();
        upd->equal(RONDB_META_COL_KEY, key_buf);
        (void)rondb_set_value_u64(upd, RONDB_META_COL_VAL,
                                  old_val + batch_size);
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "alloc_range commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    *range_start = old_val;
    return 0;
}

int rondb_shim_alloc_fileid_range(void *handle, uint32_t batch_size,
                                  uint64_t *range_start)
{
    return rondb_shim_alloc_counter_range(handle, RONDB_META_KEY_FILEID,
                                          batch_size, range_start);
}

int rondb_shim_alloc_gc_seq_range(void *handle, uint32_t batch_size,
                                  uint64_t *range_start)
{
    return rondb_shim_alloc_counter_range(handle, RONDB_META_KEY_GC_SEQ,
                                          batch_size, range_start);
}

/* -----------------------------------------------------------------------
 * Phase 9A -- Lock reaping for dead nodes
 *
 * Scan mds_ns_lock_holders for all rows matching (owner_mds_id,
 * owner_epoch).  For each holder found, delete the holder row and
 * decrement/delete the corresponding resource row.
 *
 * This is called by the stale-node scanner when a dead MDS is detected.
 * The implementation uses takeover scan for atomic scan-delete.
 * ----------------------------------------------------------------------- */

int rondb_shim_lock_reap_by_owner(void *handle,
                                  uint32_t owner_mds_id,
                                  uint64_t owner_boot_epoch,
                                  uint32_t *reaped_count)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *holder_tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_part, *a_class, *a_key, *a_mds, *a_epoch;
    NdbError err;
    uint32_t count = 0;

    if (state == nullptr) { return -1; }
    if (reaped_count != nullptr) { *reaped_count = 0; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    holder_tbl = dict->getTable(RONDB_TBL_NS_LOCK_HOLDERS);
    if (holder_tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "lock_reap startTx");
    }

    scan = tx->getNdbScanOperation(holder_tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_reap getScanOp");
    }

    /* Exclusive lock for takeover delete. */
    if (scan->readTuples(NdbOperation::LM_Exclusive) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_reap readTuples");
    }

    a_part  = scan->getValue(RONDB_LK_COL_PART_HINT, nullptr);
    a_class = scan->getValue(RONDB_LK_COL_RES_CLASS, nullptr);
    a_key   = scan->getValue(RONDB_LK_COL_RES_KEY, nullptr);
    a_mds   = scan->getValue(RONDB_LK_COL_OWNER_MDS, nullptr);
    a_epoch = scan->getValue(RONDB_LK_COL_OWNER_EPOCH, nullptr);

    if (a_part == nullptr || a_class == nullptr || a_key == nullptr ||
        a_mds == nullptr || a_epoch == nullptr) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_reap getValue");
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "lock_reap exec");
    }

    for (;;) {
        int rc = scan->nextResult(true);
        if (rc == 1) { break; }   /* no more rows */
        if (rc == -1) {
            err = scan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "lock_reap next");
        }

        uint32_t row_mds = a_mds->u_32_value();
        uint64_t row_epoch = a_epoch->u_64_value();

        if (row_mds != owner_mds_id || row_epoch != owner_boot_epoch) {
            continue;
        }

        /* Delete this holder via scan takeover. */
        if (scan->deleteCurrentTuple() != 0) {
            err = scan->getNdbError();
            scan->close();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "lock_reap deleteCurrent");
        }
        count++;

        /* Batch-execute the delete.  We'll also need to clean up
         * the resource row, but that requires a separate PK operation
         * which is done via rondb_shim_lock_release after the scan.
         * For now, the holder row delete ensures the lock holder is
         * removed; the resource row will become stale and expire via
         * TTL or be cleaned up by the next acquire attempt. */
    }

    scan->close();

    if (count > 0) {
        if (tx->execute(NdbTransaction::Commit) == -1) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "lock_reap commit");
        }
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    if (reaped_count != nullptr) { *reaped_count = count; }
    return 0;
}

/* -----------------------------------------------------------------------
 * Phase 9C -- Delta broadcast DDL + CRUD
 * ----------------------------------------------------------------------- */

static int rondb_define_delta_broadcast_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_DELTA_BROADCAST);

    /* PK part 1: source_mds_id (UNSIGNED). */
    rondb_add_unsigned(tbl, RONDB_DB_COL_SOURCE_MDS);
    {
        NdbDictionary::Column &pk1 = *tbl.getColumn(RONDB_DB_COL_SOURCE_MDS);
        pk1.setPrimaryKey(true);
        pk1.setPartitionKey(true);
        pk1.setNullable(false);
    }

    /* PK part 2: seqno (BIGUNSIGNED). */
    rondb_add_bigunsigned(tbl, RONDB_DB_COL_SEQNO, true, false);

    /* Non-PK columns. */
    rondb_add_bigunsigned(tbl, RONDB_DB_COL_BOOT_EPOCH, false, false);

    {
        NdbDictionary::Column col;
        col.setName(RONDB_DB_COL_DELTA_TYPE);
        col.setType(NdbDictionary::Column::Tinyunsigned);
        col.setNullable(false);
        tbl.addColumn(col);
    }

    /* payload: VARBINARY (2-byte LE prefix), max 13948.
     * NDB has a ~14000 byte inline row-size limit; 13948 leaves
     * room for PK + other fixed columns.  Delta payloads are
     * typically < 300 bytes (inode serialisation = 137 bytes). */
    {
        NdbDictionary::Column col;
        col.setName(RONDB_DB_COL_PAYLOAD);
        col.setType(NdbDictionary::Column::Longvarbinary);
        col.setLength(13948);
        col.setNullable(true);
        tbl.addColumn(col);
    }

    rondb_add_bigunsigned(tbl, RONDB_DB_COL_TIMESTAMP_NS, false, false);

    return rondb_create_table_if_not_exists(dict, tbl);
}

int rondb_shim_delta_insert(void *handle,
                            uint32_t source_mds_id, uint64_t seqno,
                            uint64_t boot_epoch, uint8_t delta_type,
                            const void *payload, uint32_t payload_len,
                            uint64_t timestamp_ns)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DELTA_BROADCAST);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "delta_insert startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "delta_insert getOp");
    }

    op->insertTuple();
    op->equal(RONDB_DB_COL_SOURCE_MDS, (Uint32)source_mds_id);
    (void)rondb_set_value_u64(op, RONDB_DB_COL_SEQNO, seqno);
    (void)rondb_set_value_u64(op, RONDB_DB_COL_BOOT_EPOCH, boot_epoch);
    op->setValue(RONDB_DB_COL_DELTA_TYPE, (Uint32)delta_type);

    /* Encode payload as LONGVARBINARY (2-byte LE length prefix). */
    if (payload != nullptr && payload_len > 0) {
        uint8_t *pb = (uint8_t *)std::malloc(2 + payload_len);
        if (pb == nullptr) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
        pb[0] = (uint8_t)(payload_len & 0xFF);
        pb[1] = (uint8_t)((payload_len >> 8) & 0xFF);
        std::memcpy(pb + 2, payload, payload_len);
        op->setValue(RONDB_DB_COL_PAYLOAD, (const char *)pb,
                     2 + payload_len);
        std::free(pb);
    } else {
        op->setValue(RONDB_DB_COL_PAYLOAD, (const char *)nullptr);
    }

    (void)rondb_set_value_u64(op, RONDB_DB_COL_TIMESTAMP_NS, timestamp_ns);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        /* Duplicate key (constraint violation): a row with this
         * (source_mds_id, seqno) already exists -- typically a stale
         * post-crash seqno counter colliding with rows from the
         * previous incarnation.  Return the DISTINCT value 1 so the
         * caller can advance its seqno and retry; returning 0 here
         * would acknowledge a delta that was never written, silently
         * dropping it from the changefeed. */
        if (err.classification == NdbError::ConstraintViolation) {
            return 1;
        }
        return rondb_report_error(err, "delta_insert commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_delta_poll(void *handle,
                          uint32_t source_mds_id, uint64_t min_seqno,
                          uint32_t max_rows,
                          rondb_delta_poll_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbRecAttr *a_seqno = nullptr, *a_epoch = nullptr;
    NdbRecAttr *a_type = nullptr, *a_payload = nullptr, *a_ts = nullptr;
    NdbError err;
    uint32_t fetched = 0;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DELTA_BROADCAST);
    if (tbl == nullptr) { return -1; }

    /* PK = (source_mds_id, seqno), partitioned by source_mds_id.
     * Start the transaction with a partition hint so all scan work
     * stays on the single fragment owning this MDS stream. */
    {
        uint8_t pk_buf[4];
        rondb_put_hint_u32(pk_buf, source_mds_id);
        tx = rondb_get_ndb(state)->startTransaction(
            tbl, (const char *)pk_buf, 4);
    }
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "delta_poll startTx");
    }

    /* Fast path: PRIMARY ordered-index scan bounded by
     * source_mds_id == @source_mds_id AND seqno > @min_seqno.
     * Falls back to a full table scan + client-side filter when the
     * PRIMARY ordered index is absent. */
    NdbScanOperation *tscan = nullptr;
    {
        NdbIndexScanOperation *iscan = tx->getNdbIndexScanOperation(
            "PRIMARY", RONDB_TBL_DELTA_BROADCAST);
        if (iscan != nullptr) {
            if (iscan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
                err = iscan->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "delta_poll idx readTuples");
            }
            /* BoundEQ on source_mds_id prunes to the partition;
             * BoundLT on seqno is actually the lower bound for
             * ascending order:  seqno > min_seqno  ==  LO > min. */
            Uint32 bound_src = (Uint32)source_mds_id;
            if (iscan->setBound(RONDB_DB_COL_SOURCE_MDS,
                                NdbIndexScanOperation::BoundEQ,
                                &bound_src) != 0) {
                err = iscan->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "delta_poll setBound src");
            }
            Uint64 bound_seq = (Uint64)min_seqno;
            if (iscan->setBound(RONDB_DB_COL_SEQNO,
                                NdbIndexScanOperation::BoundLT,
                                &bound_seq) != 0) {
                err = iscan->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "delta_poll setBound seq");
            }
            tscan = iscan;
        } else {
            /* Fallback: full table scan. */
            tscan = tx->getNdbScanOperation(tbl);
            if (tscan == nullptr) {
                err = tx->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "delta_poll getScanOp");
            }
            if (tscan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
                err = tscan->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "delta_poll readTuples");
            }
        }
    }

    NdbRecAttr *a_src = tscan->getValue(RONDB_DB_COL_SOURCE_MDS, nullptr);
    a_seqno   = tscan->getValue(RONDB_DB_COL_SEQNO, nullptr);
    a_epoch   = tscan->getValue(RONDB_DB_COL_BOOT_EPOCH, nullptr);
    a_type    = tscan->getValue(RONDB_DB_COL_DELTA_TYPE, nullptr);
    a_payload = tscan->getValue(RONDB_DB_COL_PAYLOAD, nullptr);
    a_ts      = tscan->getValue(RONDB_DB_COL_TIMESTAMP_NS, nullptr);

    if (a_src == nullptr || a_seqno == nullptr || a_epoch == nullptr ||
        a_type == nullptr || a_payload == nullptr || a_ts == nullptr) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "delta_poll exec");
    }

    for (;;) {
        int rc = tscan->nextResult(true);
        if (rc == 1) { break; }   /* no more rows */
        if (rc == -1) {
            err = tscan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "delta_poll next");
        }

        /* Defensive: recheck filters (for the table-scan fallback). */
        uint32_t row_src = a_src->u_32_value();
        if (row_src != source_mds_id) { continue; }

        uint64_t row_seqno = a_seqno->u_64_value();
        if (row_seqno <= min_seqno) { continue; }

        uint64_t row_epoch = a_epoch->u_64_value();
        uint8_t  row_type  = (uint8_t)a_type->u_32_value();
        uint64_t row_ts    = a_ts->u_64_value();

        /* Decode LONGVARBINARY payload (2-byte LE prefix). */
        const char *pref = a_payload->aRef();
        const void *pdata = nullptr;
        uint32_t plen = 0;
        if (pref != nullptr) {
            plen = (uint32_t)(uint8_t)pref[0] |
                   ((uint32_t)(uint8_t)pref[1] << 8);
            if (plen > 0) {
                pdata = pref + 2;
            }
        }

        if (cb(row_seqno, row_epoch, row_type, pdata, plen,
               row_ts, ctx) != 0) {
            break;
        }

        fetched++;
        if (max_rows > 0 && fetched >= max_rows) {
            break;
        }
    }

    tscan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_delta_trim(void *handle,
                          uint32_t source_mds_id, uint64_t max_seqno)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_seqno;
    NdbError err;

    if (state == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DELTA_BROADCAST);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "delta_trim startTx");
    }

    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "delta_trim getScanOp");
    }

    if (scan->readTuples(NdbOperation::LM_Exclusive) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "delta_trim readTuples");
    }

    NdbRecAttr *a_src = scan->getValue(RONDB_DB_COL_SOURCE_MDS, nullptr);
    a_seqno = scan->getValue(RONDB_DB_COL_SEQNO, nullptr);
    if (a_src == nullptr || a_seqno == nullptr) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "delta_trim exec");
    }

    uint32_t deleted = 0;
    bool done = false;
    while (!done) {
        /* Outer loop: fetch a batch of rows from the scan. */
        int rc = scan->nextResult(true); /* wait for batch */
        if (rc == 1) { break; }          /* no more rows */
        if (rc == -1) {
            err = scan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "delta_trim next");
        }

        /* Inner loop: process rows within the current batch. */
        do {
            uint32_t row_src = a_src->u_32_value();
            uint64_t row_seq = a_seqno->u_64_value();
            if (row_src == source_mds_id && row_seq <= max_seqno) {
                if (scan->deleteCurrentTuple() != 0) {
                    err = scan->getNdbError();
                    scan->close();
                    rondb_get_ndb(state)->closeTransaction(tx);
                    return rondb_report_error(err, "delta_trim delete");
                }
                deleted++;
            }
            rc = scan->nextResult(false); /* next row in same batch */
        } while (rc == 0);

        if (rc == -1) {
            err = scan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "delta_trim next2");
        }
        /* rc == 2: batch exhausted, execute deletes + fetch next batch. */
        if (deleted > 0) {
            if (tx->execute(NdbTransaction::NoCommit) == -1) {
                err = tx->getNdbError();
                rondb_get_ndb(state)->closeTransaction(tx);
                return rondb_report_error(err, "delta_trim batch exec");
            }
        }
        if (rc == 1) { done = true; }
    }

    scan->close();
    if (deleted > 0) {
        if (tx->execute(NdbTransaction::Commit) == -1) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "delta_trim commit");
        }
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_delta_seqno_load(void *handle, uint32_t mds_id,
                                uint64_t *seqno)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    char key_buf[64];

    if (state == nullptr || seqno == nullptr) { return -1; }

    /* Per-MDS delta seqno key: "delta_seq_<mds_id>". */
    std::snprintf(key_buf, sizeof(key_buf), "delta_seq_%u",
                  (unsigned)mds_id);

    uint64_t val = 0;
    int rc = rondb_read_meta_u64(state, key_buf, &val);
    if (rc != 0) {
        /* Key not found -- first boot for this MDS, start at 1. */
        *seqno = 1;
        return 0;
    }
    *seqno = val;
    return 0;
}

int rondb_shim_delta_seqno_save(void *handle, uint32_t mds_id,
                                uint64_t seqno)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    char meta_key[64];
    char key_buf[64];

    if (state == nullptr) { return -1; }

    std::snprintf(meta_key, sizeof(meta_key), "delta_seq_%u",
                  (unsigned)mds_id);

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_META);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "delta_seqno_save startTx");
    }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "delta_seqno_save getOp");
    }

    op->writeTuple();
    std::memset(key_buf, ' ', sizeof(key_buf));
    std::memcpy(key_buf, meta_key, std::strlen(meta_key));
    op->equal(RONDB_META_COL_KEY, key_buf);
    (void)rondb_set_value_u64(op, RONDB_META_COL_VAL, seqno);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "delta_seqno_save commit");
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Partition map CRUD (mds_partition_map)
 * ----------------------------------------------------------------------- */

int rondb_shim_partition_map_list(void *handle,
                                 rondb_partition_map_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_pid, *a_owner, *a_state, *a_path;
    NdbError err;

    if (state == nullptr || cb == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_PARTITION_MAP);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "pm_list startTx");
    }
    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "pm_list getScanOp");
    }
    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "pm_list readTuples");
    }
    a_pid   = scan->getValue(RONDB_PM_COL_PART_ID, nullptr);
    a_owner = scan->getValue(RONDB_PM_COL_OWNER_MDS, nullptr);
    a_state = scan->getValue(RONDB_PM_COL_STATE, nullptr);
    a_path  = scan->getValue(RONDB_PM_COL_SUBTREE, nullptr);
    if (a_pid == nullptr || a_owner == nullptr ||
        a_state == nullptr || a_path == nullptr) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }
    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "pm_list exec");
    }

    int rc;
    while ((rc = scan->nextResult(true)) == 0) {
        do {
            uint32_t pid   = a_pid->u_32_value();
            uint32_t owner = a_owner->u_32_value();
            uint8_t  st8   = (uint8_t)a_state->u_32_value();
            char path_buf[4096];
            const char *ref = a_path->aRef();
            uint32_t plen = 0;
            if (ref != nullptr) {
                plen = (uint32_t)(uint8_t)ref[0] |
                       ((uint32_t)(uint8_t)ref[1] << 8);
                if (plen >= sizeof(path_buf)) { plen = sizeof(path_buf) - 1; }
                std::memcpy(path_buf, ref + 2, plen);
            }
            path_buf[plen] = '\0';
            if (cb(pid, owner, st8, path_buf, ctx) != 0) {
                scan->close();
                rondb_get_ndb(state)->closeTransaction(tx);
                return 0;
            }
            rc = scan->nextResult(false);
        } while (rc == 0);
        if (rc == -1) {
            err = scan->getNdbError();
            scan->close();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "pm_list next");
        }
    }
    if (rc == -1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "pm_list next2");
    }
    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_partition_map_get(void *handle, uint32_t partition_id,
                                uint32_t *owner_mds_id, uint8_t *state_out,
                                char *subtree_path, uint32_t path_cap)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbRecAttr *a_owner, *a_state, *a_path;
    NdbError err;

    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_PARTITION_MAP);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "pm_get startTx");
    }
    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "pm_get getOp");
    }
    op->readTuple(NdbOperation::LM_CommittedRead);
    op->equal(RONDB_PM_COL_PART_ID, (Uint32)partition_id);
    a_owner = op->getValue(RONDB_PM_COL_OWNER_MDS, nullptr);
    a_state = op->getValue(RONDB_PM_COL_STATE, nullptr);
    a_path  = op->getValue(RONDB_PM_COL_SUBTREE, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; }
        return rondb_report_error(err, "pm_get exec");
    }
    if (owner_mds_id) { *owner_mds_id = a_owner->u_32_value(); }
    if (state_out)    { *state_out = (uint8_t)a_state->u_32_value(); }
    if (subtree_path && path_cap > 0) {
        const char *ref = a_path->aRef();
        uint32_t plen = 0;
        if (ref != nullptr) {
            plen = (uint32_t)(uint8_t)ref[0] |
                   ((uint32_t)(uint8_t)ref[1] << 8);
            if (plen >= path_cap) { plen = path_cap - 1; }
            std::memcpy(subtree_path, ref + 2, plen);
        }
        subtree_path[plen] = '\0';
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_partition_map_put(void *handle, uint32_t partition_id,
                                uint32_t owner_mds_id, uint8_t pm_state,
                                const char *subtree_path, int insert_only)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    uint8_t path_value[4100];
    uint32_t path_value_len = 0;

    if (state == nullptr || subtree_path == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_PARTITION_MAP);
    if (tbl == nullptr) { return -1; }

    if (rondb_encode_varbinary_string(subtree_path,
                                      2U,
                                      path_value, sizeof(path_value),
                                      &path_value_len) != 0) {
        return -1;
    }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "pm_put startTx");
    }
    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "pm_put getOp");
    }
    /* insert_only: the row must not exist (the root claim at startup,
     * mds_cluster.h); otherwise writeTuple upserts (the never-owned
     * initial shard layout). */
    if (insert_only != 0) {
        op->insertTuple();
    } else {
        op->writeTuple();
    }
    op->equal(RONDB_PM_COL_PART_ID, (Uint32)partition_id);
    op->setValue(RONDB_PM_COL_OWNER_MDS, (Uint32)owner_mds_id);
    op->setValue(RONDB_PM_COL_STATE, (Uint32)pm_state);
    op->setValue(RONDB_PM_COL_SUBTREE,
                 (const char *)path_value, path_value_len);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        /* Duplicate primary key (630, ConstraintViolation) on an
         * insert-only put: the partition already has an owner.  That is
         * the caller's "someone else claimed it" outcome, not an error. */
        if (insert_only != 0 &&
            err.classification == NdbError::ConstraintViolation) {
            return 1;
        }
        return rondb_report_error(err, "pm_put commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_partition_map_cas(void *handle, uint32_t partition_id,
                                uint32_t expected_owner,
                                uint32_t new_owner, uint8_t new_state)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *read_op, *write_op;
    NdbRecAttr *a_owner;
    NdbError err;

    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_PARTITION_MAP);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "pm_cas startTx");
    }
    /* Read with exclusive lock. */
    read_op = tx->getNdbOperation(tbl);
    if (read_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "pm_cas readOp");
    }
    read_op->readTuple(NdbOperation::LM_Exclusive);
    read_op->equal(RONDB_PM_COL_PART_ID, (Uint32)partition_id);
    a_owner = read_op->getValue(RONDB_PM_COL_OWNER_MDS, nullptr);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.code == 626) { return 1; } /* NOTFOUND */
        return rondb_report_error(err, "pm_cas readExec");
    }
    /* Reads default to AO_IgnoreError: a missing row is reported on
     * the operation, not the transaction (the branch above only sees
     * it when the whole execute fails).  Without this check an absent
     * partition read back as owner 0 and was answered as a CAS
     * mismatch instead of NOTFOUND. */
    if (read_op->getNdbError().code == 626) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1; /* NOTFOUND */
    }
    if (a_owner->u_32_value() != expected_owner) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 2; /* CAS mismatch */
    }

    /* Update. */
    write_op = tx->getNdbOperation(tbl);
    if (write_op == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "pm_cas writeOp");
    }
    write_op->updateTuple();
    write_op->equal(RONDB_PM_COL_PART_ID, (Uint32)partition_id);
    write_op->setValue(RONDB_PM_COL_OWNER_MDS, (Uint32)new_owner);
    write_op->setValue(RONDB_PM_COL_STATE, (Uint32)new_state);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "pm_cas commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Node registry scan (mds_node_registry)
 * ----------------------------------------------------------------------- */

int rondb_shim_mds_list(void *handle, rondb_mds_list_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_id, *a_epoch, *a_host, *a_nfs, *a_grpc, *a_hb;
    NdbError err;

    if (state == nullptr || cb == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_NODE_REGISTRY);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "mds_list startTx");
    }
    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "mds_list getScanOp");
    }
    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "mds_list readTuples");
    }
    a_id    = scan->getValue("mds_id", nullptr);
    a_epoch = scan->getValue("boot_epoch", nullptr);
    a_host  = scan->getValue("hostname", nullptr);
    a_nfs   = scan->getValue("nfs_port", nullptr);
    a_grpc  = scan->getValue("grpc_port", nullptr);
    a_hb    = scan->getValue("last_heartbeat_ns", nullptr);
    if (a_id == nullptr || a_epoch == nullptr || a_host == nullptr ||
        a_nfs == nullptr || a_grpc == nullptr || a_hb == nullptr) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }
    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "mds_list exec");
    }

    int rc;
    while ((rc = scan->nextResult(true)) == 0) {
        do {
            uint32_t mid  = a_id->u_32_value();
            uint64_t ep   = a_epoch->u_64_value();
            uint16_t nfsp = (uint16_t)a_nfs->u_32_value();
            uint16_t grpcp = (uint16_t)a_grpc->u_32_value();
            uint64_t hb   = a_hb->u_64_value();
            char host_buf[256];
            /* The hostname column is defined as NdbDictionary::
             * Column::Varchar(length=255) in
             * rondb_define_node_registry_table().  NDB stores
             * Varchar with a 1-byte length prefix when the declared
             * length is <= 255 and a 2-byte prefix otherwise.  The
             * writer (rondb_shim_mds_register()) consistently uses
             * rondb_encode_varbinary_string(..., 1U, ...) to match
             * the 1-byte prefix, but this decoder used to read two
             * prefix bytes: the first content byte was therefore
             * folded into the length computation, and every
             * hostname returned to fs_locations came back with its
             * leading character stripped off ("10.10.10.51" ->
             * "0.10.10.51").  The client tried to mount the
             * malformed address and timed out on the referral,
             * breaking every cross-MDS access. */
            uint32_t hlen = 0;
            const char *ref = a_host->aRef();
            if (ref != nullptr) {
                hlen = (uint32_t)(uint8_t)ref[0];
                if (hlen >= sizeof(host_buf)) { hlen = sizeof(host_buf) - 1; }
                std::memcpy(host_buf, ref + 1, hlen);
            }
            host_buf[hlen] = '\0';
            if (cb(mid, ep, host_buf, nfsp, grpcp, hb, ctx) != 0) {
                scan->close();
                rondb_get_ndb(state)->closeTransaction(tx);
                return 0;
            }
            rc = scan->nextResult(false);
        } while (rc == 0);
        if (rc == -1) {
            err = scan->getNdbError();
            scan->close();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "mds_list next");
        }
    }
    if (rc == -1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "mds_list next2");
    }
    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Stripe map full table scan (mds_stripe_maps + mds_stripe_entries)
 *
 * Two-scan approach for efficiency:
 *   Phase 1: Full table scan on mds_stripe_maps (headers).
 *   Phase 2: Full table scan on mds_stripe_entries (all entries).
 *   Phase 3: Client-side join by fileid, then call cb per file.
 *
 * This is O(H + E) NDB work (2 scans) instead of O(H * E) from
 * per-file child scans.  Memory is O(H + E) which is bounded by
 * the total number of stripe map rows in the database.
 * ----------------------------------------------------------------------- */

int rondb_shim_stripe_map_scan(void *handle,
                               rondb_stripe_map_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *hdr_tbl, *ent_tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbError err;
    int next_rc;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    hdr_tbl = dict->getTable(RONDB_TBL_STRIPE_MAPS);
    ent_tbl = dict->getTable(RONDB_TBL_STRIPE_ENTRIES);
    if (hdr_tbl == nullptr || ent_tbl == nullptr) { return -1; }

    /* ---- Phase 1: scan all stripe map headers ---- */
    struct scan_header {
        uint64_t fileid;
        uint32_t stripe_count;
        uint64_t stripe_unit;
        uint32_t mirror_count;
    };
    std::vector<scan_header> headers;

    {
        NdbRecAttr *a_fid, *a_sc, *a_su, *a_su_hi, *a_mc;

        tx = rondb_get_ndb(state)->startTransaction();
        if (tx == nullptr) {
            return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                     "smscan hdr startTx");
        }
        scan = tx->getNdbScanOperation(hdr_tbl);
        if (scan == nullptr) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "smscan hdr getScanOp");
        }
        if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
            err = scan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "smscan hdr readTuples");
        }
        a_fid = scan->getValue(RONDB_SM_COL_FILEID, nullptr);
        a_sc  = scan->getValue(RONDB_SM_COL_STRIPE_CNT, nullptr);
        a_su  = scan->getValue(RONDB_SM_COL_STRIPE_UNIT, nullptr);
        a_su_hi = rondb_sm_get_unit_hi(scan, hdr_tbl);
        a_mc  = scan->getValue(RONDB_SM_COL_MIRROR_CNT, nullptr);
        if (a_fid == nullptr || a_sc == nullptr ||
            a_su == nullptr || a_mc == nullptr) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
        if (tx->execute(NdbTransaction::NoCommit) == -1) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "smscan hdr exec");
        }
        while ((next_rc = scan->nextResult(true)) == 0) {
            scan_header h;
            h.fileid       = a_fid->u_64_value();
            h.stripe_count = a_sc->u_32_value();
            if (rondb_sm_read_unit(a_su, a_su_hi, &h.stripe_unit) != 0) {
                /* A corrupt header is reported and left out, as a
                 * header without entries is. */
                std::fprintf(stderr,
                    "ERROR: stripe map of fileid %llu carries a zero "
                    "stripe unit; skipped by the scan\n",
                    (unsigned long long)h.fileid);
                continue;
            }
            h.mirror_count = a_mc->u_32_value();
            headers.push_back(h);
        }
        if (next_rc != 0 && next_rc != 1) {
            err = scan->getNdbError();
            scan->close();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "smscan hdr next");
        }
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
    }

    /* ---- Phase 2: scan all stripe entries ---- */
    struct flat_entry {
        uint64_t fileid;
        uint32_t ordinal;
        uint32_t ds_id;
        uint32_t nfs_fh_len;
        uint8_t  nfs_fh[MDS_NFS_FH_MAX];
    };
    std::vector<flat_entry> all_entries;

    {
        NdbRecAttr *e_fid, *e_ord, *e_dsid, *e_fhlen, *e_fh;

        tx = rondb_get_ndb(state)->startTransaction();
        if (tx == nullptr) {
            return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                     "smscan ent startTx");
        }
        scan = tx->getNdbScanOperation(ent_tbl);
        if (scan == nullptr) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "smscan ent getScanOp");
        }
        if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
            err = scan->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "smscan ent readTuples");
        }
        e_fid   = scan->getValue(RONDB_SE_COL_FILEID, nullptr);
        e_ord   = scan->getValue(RONDB_SE_COL_ORDINAL, nullptr);
        e_dsid  = scan->getValue(RONDB_SE_COL_DS_ID, nullptr);
        e_fhlen = scan->getValue(RONDB_SE_COL_NFS_FH_LEN, nullptr);
        e_fh    = scan->getValue(RONDB_SE_COL_NFS_FH, nullptr);
        if (e_fid == nullptr || e_ord == nullptr || e_dsid == nullptr ||
            e_fhlen == nullptr || e_fh == nullptr) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
        if (tx->execute(NdbTransaction::NoCommit) == -1) {
            err = tx->getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "smscan ent exec");
        }
        while ((next_rc = scan->nextResult(true)) == 0) {
            flat_entry fe;
            fe.fileid      = e_fid->u_64_value();
            fe.ordinal     = e_ord->u_32_value();
            fe.ds_id       = e_dsid->u_32_value();
            fe.nfs_fh_len  = e_fhlen->u_32_value();
            if (fe.nfs_fh_len > MDS_NFS_FH_MAX) {
                fe.nfs_fh_len = MDS_NFS_FH_MAX;
            }
            std::memset(fe.nfs_fh, 0, MDS_NFS_FH_MAX);
            const char *fh_ptr = e_fh->aRef();
            if (fh_ptr != nullptr && fe.nfs_fh_len > 0) {
                uint32_t vb_len = (uint32_t)(uint8_t)fh_ptr[0];
                if (vb_len > MDS_NFS_FH_MAX) {
                    vb_len = MDS_NFS_FH_MAX;
                }
                std::memcpy(fe.nfs_fh, fh_ptr + 1, vb_len);
            }
            all_entries.push_back(fe);
        }
        if (next_rc != 0 && next_rc != 1) {
            err = scan->getNdbError();
            scan->close();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "smscan ent next");
        }
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
    }

    /* ---- Phase 3: client-side join and callback dispatch ---- */

    /* Sort entries by (fileid, ordinal) for grouped lookup. */
    std::sort(all_entries.begin(), all_entries.end(),
              [](const flat_entry &a, const flat_entry &b) {
                  if (a.fileid != b.fileid) return a.fileid < b.fileid;
                  return a.ordinal < b.ordinal;
              });

    /* Build a fileid -> index map for fast entry lookup.
     * Since entries are sorted by fileid, we only need the start
     * offset and count for each fileid. */
    struct entry_span { size_t start; size_t count; };
    std::unordered_map<uint64_t, entry_span> ent_map;
    ent_map.reserve(headers.size());
    {
        size_t i = 0;
        while (i < all_entries.size()) {
            uint64_t fid = all_entries[i].fileid;
            size_t begin = i;
            while (i < all_entries.size() && all_entries[i].fileid == fid) {
                i++;
            }
            ent_map[fid] = {begin, i - begin};
        }
    }

    /* Dispatch callbacks. */
    for (size_t hi = 0; hi < headers.size(); hi++) {
        const scan_header &hdr = headers[hi];
        uint32_t sc = hdr.stripe_count;

        if (sc == 0) {
            if (cb(hdr.fileid, 0, hdr.stripe_unit,
                   hdr.mirror_count, nullptr, ctx) != 0) {
                break;
            }
            continue;
        }

        /* Look up entries for this fileid. */
        auto it = ent_map.find(hdr.fileid);
        if (it == ent_map.end()) {
            /* Header with no entries -- skip. */
            continue;
        }

        const entry_span &span = it->second;
        uint32_t n_ents = (uint32_t)span.count;
        if (n_ents > sc) { n_ents = sc; }

        struct mds_ds_map_entry *entries =
            (struct mds_ds_map_entry *)std::calloc(
                n_ents > 0 ? n_ents : 1, sizeof(*entries));
        if (entries == nullptr) { continue; }

        for (uint32_t e = 0; e < n_ents; e++) {
            const flat_entry &fe = all_entries[span.start + e];
            entries[e].ds_id = fe.ds_id;
            entries[e].nfs_fh_len = fe.nfs_fh_len;
            std::memcpy(entries[e].nfs_fh, fe.nfs_fh, fe.nfs_fh_len);
        }

        int cb_rc = cb(hdr.fileid, sc, hdr.stripe_unit,
                       hdr.mirror_count, entries, ctx);
        std::free(entries);
        if (cb_rc != 0) { break; }
    }

    return 0;
}

/* -----------------------------------------------------------------------
 * Shared protocol state DDL (shared-attr)
 * ----------------------------------------------------------------------- */

/* -----------------------------------------------------------------------
 * Shared protocol state shim CRUD (shared-attr)
 *
 * Open state: fully implemented (put/get/del/scan).
 * Remaining entities: stubs returning -1 (Stage 2 WIP).
 * ----------------------------------------------------------------------- */

int rondb_shim_open_put(void *handle, const struct mds_coord_open_row *row)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl, *idx_f, *idx_c;
    NdbTransaction *tx;
    NdbOperation *op, *op_f, *op_c;
    NdbError err;

    if (state == nullptr || row == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl   = dict->getTable(RONDB_TBL_OPEN_STATE);
    idx_f = dict->getTable(RONDB_TBL_OPEN_BY_FILE);
    idx_c = dict->getTable(RONDB_TBL_OPEN_BY_CLIENT);
    if (tbl == nullptr || idx_f == nullptr || idx_c == nullptr) { return -1; }

    /* Encode stateid_other as 1-byte-prefixed varbinary. */
    uint8_t sid_vb[13];
    sid_vb[0] = 12;
    std::memcpy(sid_vb + 1, row->stateid_other, 12);

    /* Encode open_owner as 1-byte-prefixed varbinary. */
    uint8_t oo_vb[129];
    uint32_t oo_len = row->open_owner_len;
    if (oo_len > 128) { oo_len = 128; }
    oo_vb[0] = (uint8_t)oo_len;
    std::memcpy(oo_vb + 1, row->open_owner, oo_len);

    tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 13);
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "open_put startTx");
    }

    /* Main table: writeTuple (insert or update). */
    op = tx->getNdbOperation(tbl);
    if (op == nullptr) { err = tx->getNdbError(); goto fail; }
    op->writeTuple();
    op->equal(RONDB_OS_COL_STATEID, (const char *)sid_vb, 13);
    op->setValue(RONDB_OS_COL_SEQID, (Uint32)row->seqid);
    (void)rondb_set_value_u64(op, RONDB_OS_COL_CLIENTID, row->clientid);
    (void)rondb_set_value_u64(op, RONDB_OS_COL_FILEID, row->fileid);
    op->setValue(RONDB_OS_COL_SHARE_ACCESS, (Uint32)row->share_access);
    op->setValue(RONDB_OS_COL_SHARE_DENY, (Uint32)row->share_deny);
    op->setValue(RONDB_OS_COL_OPEN_OWNER, (const char *)oo_vb, 1 + oo_len);
    op->setValue(RONDB_OS_COL_OWNER_LEN, (Uint32)oo_len);
    op->setValue(RONDB_OS_COL_OWNER_MDS, (Uint32)row->owner_mds_id);
    (void)rondb_set_value_u64(op, RONDB_OS_COL_OWNER_EPOCH, row->owner_boot_epoch);

    /* Secondary index: open_by_file. */
    op_f = tx->getNdbOperation(idx_f);
    if (op_f == nullptr) { err = tx->getNdbError(); goto fail; }
    op_f->writeTuple();
    (void)rondb_equal_u64(op_f, RONDB_OS_COL_FILEID, row->fileid);
    op_f->equal(RONDB_OS_COL_STATEID, (const char *)sid_vb, 13);

    /* Secondary index: open_by_client. */
    op_c = tx->getNdbOperation(idx_c);
    if (op_c == nullptr) { err = tx->getNdbError(); goto fail; }
    op_c->writeTuple();
    (void)rondb_equal_u64(op_c, RONDB_OS_COL_CLIENTID, row->clientid);
    op_c->equal(RONDB_OS_COL_STATEID, (const char *)sid_vb, 13);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        goto fail;
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;

fail:
    rondb_get_ndb(state)->closeTransaction(tx);
    return rondb_report_error(err, "open_put");
}

int rondb_shim_open_get(void *handle, const uint8_t stateid_other[12],
                        struct mds_coord_open_row *row)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;
    NdbRecAttr *a_seq, *a_cid, *a_fid, *a_sa, *a_sd, *a_oo, *a_ol, *a_mds, *a_ep;

    if (state == nullptr || row == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_OPEN_STATE);
    if (tbl == nullptr) { return -1; }

    uint8_t sid_vb[13];
    sid_vb[0] = 12;
    std::memcpy(sid_vb + 1, stateid_other, 12);

    tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 13);
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "open_get startTx"); }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) { err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "open_get getOp"); }
    op->readTuple(NdbOperation::LM_CommittedRead);
    op->equal(RONDB_OS_COL_STATEID, (const char *)sid_vb, 13);
    a_seq = op->getValue(RONDB_OS_COL_SEQID, nullptr);
    a_cid = op->getValue(RONDB_OS_COL_CLIENTID, nullptr);
    a_fid = op->getValue(RONDB_OS_COL_FILEID, nullptr);
    a_sa  = op->getValue(RONDB_OS_COL_SHARE_ACCESS, nullptr);
    a_sd  = op->getValue(RONDB_OS_COL_SHARE_DENY, nullptr);
    a_oo  = op->getValue(RONDB_OS_COL_OPEN_OWNER, nullptr);
    a_ol  = op->getValue(RONDB_OS_COL_OWNER_LEN, nullptr);
    a_mds = op->getValue(RONDB_OS_COL_OWNER_MDS, nullptr);
    a_ep  = op->getValue(RONDB_OS_COL_OWNER_EPOCH, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::NoDataFound) { return 1; }
        return rondb_report_error(err, "open_get exec");
    }
    if (a_seq->isNULL() > 0) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 1; /* NOTFOUND */
    }

    std::memset(row, 0, sizeof(*row));
    std::memcpy(row->stateid_other, stateid_other, 12);
    row->seqid = a_seq->u_32_value();
    row->clientid = a_cid->u_64_value();
    row->fileid = a_fid->u_64_value();
    row->share_access = a_sa->u_32_value();
    row->share_deny = a_sd->u_32_value();
    row->open_owner_len = a_ol->u_32_value();
    if (row->open_owner_len > 128) { row->open_owner_len = 128; }
    { const char *oo_ptr = a_oo->aRef();
      if (oo_ptr != nullptr && row->open_owner_len > 0) {
          uint32_t vb_len = (uint32_t)(uint8_t)oo_ptr[0];
          if (vb_len > 128) { vb_len = 128; }
          std::memcpy(row->open_owner, oo_ptr + 1, vb_len);
      }
    }
    row->owner_mds_id = a_mds->u_32_value();
    row->owner_boot_epoch = a_ep->u_64_value();

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_open_del(void *handle, const uint8_t stateid_other[12])
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    NdbError err;

    if (state == nullptr) { return -1; }

    /* Read the row first to get fileid+clientid for index cleanup. */
    struct mds_coord_open_row row;
    int rc = rondb_shim_open_get(handle, stateid_other, &row);
    if (rc != 0) { return rc; } /* 1=NOTFOUND, -1=error */

    uint8_t sid_vb[13];
    sid_vb[0] = 12;
    std::memcpy(sid_vb + 1, stateid_other, 12);

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_OPEN_STATE);
    const NdbDictionary::Table *idx_f = dict->getTable(RONDB_TBL_OPEN_BY_FILE);
    const NdbDictionary::Table *idx_c = dict->getTable(RONDB_TBL_OPEN_BY_CLIENT);
    if (tbl == nullptr || idx_f == nullptr || idx_c == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 13);
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "open_del startTx"); }

    /* Delete main row. */
    op = tx->getNdbOperation(tbl);
    if (op == nullptr) { err = tx->getNdbError(); goto fail; }
    op->deleteTuple();
    op->equal(RONDB_OS_COL_STATEID, (const char *)sid_vb, 13);

    /* Delete index rows. */
    { NdbOperation *df = tx->getNdbOperation(idx_f);
      if (df != nullptr) {
          df->deleteTuple();
          (void)rondb_equal_u64(df, RONDB_OS_COL_FILEID, row.fileid);
          df->equal(RONDB_OS_COL_STATEID, (const char *)sid_vb, 13);
      }
    }
    { NdbOperation *dc = tx->getNdbOperation(idx_c);
      if (dc != nullptr) {
          dc->deleteTuple();
          (void)rondb_equal_u64(dc, RONDB_OS_COL_CLIENTID, row.clientid);
          dc->equal(RONDB_OS_COL_STATEID, (const char *)sid_vb, 13);
      }
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError();
        goto fail;
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;

fail:
    rondb_get_ndb(state)->closeTransaction(tx);
    return rondb_report_error(err, "open_del");
}

int rondb_shim_open_scan_file(void *handle, uint64_t fileid,
                              rondb_open_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *idx_tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_sid;
    NdbError err;

    if (state == nullptr || cb == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    idx_tbl = dict->getTable(RONDB_TBL_OPEN_BY_FILE);
    if (idx_tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "open_scan_file startTx"); }

    scan = tx->getNdbScanOperation(idx_tbl);
    if (scan == nullptr) { err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "open_scan_file getScan"); }
    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "open_scan_file readTuples");
    }

    NdbRecAttr *a_fid = scan->getValue(RONDB_OS_COL_FILEID, nullptr);
    a_sid = scan->getValue(RONDB_OS_COL_STATEID, nullptr);
    if (a_fid == nullptr || a_sid == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "open_scan_file exec");
    }

    int next_rc;
    while ((next_rc = scan->nextResult(true)) == 0) {
        if (a_fid->u_64_value() != fileid) { continue; }
        /* Read the full row from the main table. */
        const char *sid_ptr = a_sid->aRef();
        if (sid_ptr == nullptr) { continue; }
        uint8_t sid_raw[12];
        uint32_t vb_len = (uint32_t)(uint8_t)sid_ptr[0];
        if (vb_len != 12) { continue; }
        std::memcpy(sid_raw, sid_ptr + 1, 12);

        struct mds_coord_open_row row;
        if (rondb_shim_open_get(handle, sid_raw, &row) == 0) {
            if (cb(&row, ctx) != 0) { break; }
        }
    }
    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_open_scan_client(void *handle, uint64_t clientid,
                                rondb_open_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *idx_tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbError err;

    if (state == nullptr || cb == nullptr) { return -1; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    idx_tbl = dict->getTable(RONDB_TBL_OPEN_BY_CLIENT);
    if (idx_tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "open_scan_client startTx"); }

    scan = tx->getNdbScanOperation(idx_tbl);
    if (scan == nullptr) { err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "open_scan_client getScan"); }
    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
        err = scan->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "open_scan_client readTuples");
    }

    NdbRecAttr *a_cid = scan->getValue(RONDB_OS_COL_CLIENTID, nullptr);
    NdbRecAttr *a_sid = scan->getValue(RONDB_OS_COL_STATEID, nullptr);
    if (a_cid == nullptr || a_sid == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "open_scan_client exec");
    }

    int next_rc;
    while ((next_rc = scan->nextResult(true)) == 0) {
        if (a_cid->u_64_value() != clientid) { continue; }
        const char *sid_ptr = a_sid->aRef();
        if (sid_ptr == nullptr) { continue; }
        uint8_t sid_raw[12];
        uint32_t vb_len = (uint32_t)(uint8_t)sid_ptr[0];
        if (vb_len != 12) { continue; }
        std::memcpy(sid_raw, sid_ptr + 1, 12);

        struct mds_coord_open_row row;
        if (rondb_shim_open_get(handle, sid_raw, &row) == 0) {
            if (cb(&row, ctx) != 0) { break; }
        }
    }
    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Atomic xattr + inode ctime/change touch (Stage 7)
 *
 * Writes the xattr then updates the inode's ctime and change
 * counter. Both operations use self-contained NDB transactions.
 * A single-transaction implementation is possible but requires
 * cross-table NDB operations within one T2 transaction -- deferred
 * to a future optimization pass.
 * ----------------------------------------------------------------------- */

/*
 * Touch inode ctime + change atomically at the data node.
 *
 * Called by xattr_put_atomic / xattr_del_atomic after the xattr
 * row write succeeds, to bump the owning inode's change counter
 * and ctime so clients see a coherent attribute update.
 *
 * Uses `interpretedUpdateTuple + incValue(change, 1) + setValue
 * (ctime_*)` in a single op, which:
 *   * executes entirely at the NDB data node (zero extra round
 *     trips, same cost as a plain update),
 *   * increments `change` atomically with no read-modify-write
 *     race between concurrent xattr mutators -- the only
 *     interleaving is NDB's own TC-level ordering, which is
 *     strictly serial per row,
 *   * holds the strict-monotonic property we advertise via
 *     FATTR4_CHANGE_ATTR_TYPE = MONOTONIC_INCR.
 *
 * Previous implementation did `readTuple(LM_Exclusive) -> compute
 * new_change = old + 1 -> updateTuple(setValue(CHANGE, new_change))`
 * in a single transaction.  That was serialised by NDB row lock so
 * it WAS monotonic in practice, but cost two round trips per xattr
 * touch.  The interpreted path is one round trip and makes the
 * correctness argument easier (no application-side arithmetic).
 *
 * Best-effort on every failure: xattr write already succeeded; we
 * return 0 so the caller reports success for the visible side
 * effect.  A missed change bump is a cache-coherency degradation,
 * not a data corruption.
 */
static int rondb_inode_touch_atomic(rondb_shim_handle *state,
                                    uint64_t fileid)
{
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbOperation *op;
    struct timespec now;

    if (state == nullptr) { return 0; }
    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return 0; }
    tbl = dict->getTable(RONDB_TBL_INODES);
    if (tbl == nullptr) { return 0; }

    uint8_t pk[8];
    rondb_put_hint_u64(pk, fileid);
    tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk, 8);
    if (tx == nullptr) { return 0; }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return 0;
    }
    op->interpretedUpdateTuple();
    (void)rondb_equal_u64(op, RONDB_INO_COL_FILEID, fileid);
    op->incValue(RONDB_INO_COL_CHANGE, (Uint64)1);
    clock_gettime(CLOCK_REALTIME, &now);
    (void)rondb_set_value_u64(op, RONDB_INO_COL_CTIME_SEC,
                              (uint64_t)now.tv_sec);
    op->setValue(RONDB_INO_COL_CTIME_NSEC, (Uint32)now.tv_nsec);

    (void)tx->execute(NdbTransaction::Commit);
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_xattr_put_atomic(void *handle, uint64_t fileid,
                                const char *name,
                                const void *val, uint32_t vallen)
{
    int rc = rondb_shim_xattr_put(handle, fileid, name,
                                  (const uint8_t *)val, vallen);
    if (rc != 0) { return rc; }
    return rondb_inode_touch_atomic(
        rondb_checked_handle(handle, nullptr), fileid);
}

int rondb_shim_xattr_del_atomic(void *handle, uint64_t fileid,
                                const char *name)
{
    int rc = rondb_shim_xattr_del(handle, fileid, name);
    if (rc != 0) { return rc; }
    return rondb_inode_touch_atomic(
        rondb_checked_handle(handle, nullptr), fileid);
}

/* -----------------------------------------------------------------------
 * Client CRUD (PK = clientid u64)
 * ----------------------------------------------------------------------- */

int rondb_shim_client_put(void *handle, const struct mds_coord_client_row *row)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx; NdbOperation *op; NdbError err;
    if (state == nullptr || row == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_CLIENTS); if (tbl == nullptr) { return -1; }

    uint8_t pk[8]; rondb_put_hint_u64(pk, row->clientid);
    tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk, 8);
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "client_put startTx"); }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) { err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "client_put getOp"); }
    op->writeTuple();
    (void)rondb_equal_u64(op, RONDB_CL_COL_CLIENTID, row->clientid);

    /* co_ownerid as 2-byte-prefixed longvarbinary. */
    uint32_t co_len = row->co_ownerid_len > 1024 ? 1024 : row->co_ownerid_len;
    { uint8_t *vb = (uint8_t *)std::malloc(2 + co_len);
      if (vb == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
      vb[0] = (uint8_t)(co_len & 0xFF); vb[1] = (uint8_t)((co_len >> 8) & 0xFF);
      std::memcpy(vb + 2, row->co_ownerid, co_len);
      op->setValue(RONDB_CL_COL_CO_OWNERID, (const char *)vb, 2 + co_len);
      std::free(vb);
    }
    { uint8_t vb[9]; vb[0] = 8; std::memcpy(vb + 1, row->verifier, 8);
      op->setValue(RONDB_CL_COL_VERIFIER, (const char *)vb, 9); }
    op->setValue(RONDB_CL_COL_CONFIRMED, (Uint32)(row->confirmed ? 1 : 0));
    op->setValue(RONDB_CL_COL_OWNER_MDS, (Uint32)row->owner_mds_id);
    (void)rondb_set_value_u64(op, RONDB_CL_COL_OWNER_EPOCH, row->owner_boot_epoch);
    (void)rondb_set_value_u64(op, RONDB_CL_COL_LEASE_NS, row->lease_renewed_ns);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "client_put commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_client_get(void *handle, uint64_t clientid,
                          struct mds_coord_client_row *row)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx; NdbOperation *op; NdbError err;
    if (state == nullptr || row == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_CLIENTS); if (tbl == nullptr) { return -1; }

    uint8_t pk[8]; rondb_put_hint_u64(pk, clientid);
    tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk, 8);
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "client_get startTx"); }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) { err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "client_get getOp"); }
    op->readTuple(NdbOperation::LM_CommittedRead);
    (void)rondb_equal_u64(op, RONDB_CL_COL_CLIENTID, clientid);
    NdbRecAttr *a_co = op->getValue(RONDB_CL_COL_CO_OWNERID, nullptr);
    NdbRecAttr *a_vr = op->getValue(RONDB_CL_COL_VERIFIER, nullptr);
    NdbRecAttr *a_cf = op->getValue(RONDB_CL_COL_CONFIRMED, nullptr);
    NdbRecAttr *a_mds = op->getValue(RONDB_CL_COL_OWNER_MDS, nullptr);
    NdbRecAttr *a_ep = op->getValue(RONDB_CL_COL_OWNER_EPOCH, nullptr);
    NdbRecAttr *a_ln = op->getValue(RONDB_CL_COL_LEASE_NS, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::NoDataFound) { return 1; }
        return rondb_report_error(err, "client_get exec");
    }
    if (a_cf->isNULL() > 0) { rondb_get_ndb(state)->closeTransaction(tx); return 1; }

    std::memset(row, 0, sizeof(*row));
    row->clientid = clientid;
    { const char *p = a_co->aRef();
      if (p != nullptr) {
          uint32_t vlen = (uint32_t)(uint8_t)p[0] | ((uint32_t)(uint8_t)p[1] << 8);
          if (vlen > 1024) vlen = 1024;
          std::memcpy(row->co_ownerid, p + 2, vlen);
          row->co_ownerid_len = vlen;
      }
    }
    { const char *p = a_vr->aRef();
      if (p != nullptr) { uint32_t vl = (uint32_t)(uint8_t)p[0]; if (vl > 8) vl = 8; std::memcpy(row->verifier, p + 1, vl); }
    }
    row->confirmed = (a_cf->u_32_value() != 0);
    row->owner_mds_id = a_mds->u_32_value();
    row->owner_boot_epoch = a_ep->u_64_value();
    row->lease_renewed_ns = a_ln->u_64_value();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_client_del(void *handle, uint64_t clientid)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx; NdbOperation *op; NdbError err;
    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_CLIENTS); if (tbl == nullptr) { return -1; }

    uint8_t pk[8]; rondb_put_hint_u64(pk, clientid);
    tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk, 8);
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "client_del startTx"); }
    op = tx->getNdbOperation(tbl);
    if (op == nullptr) { err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "client_del getOp"); }
    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_CL_COL_CLIENTID, clientid);
    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::NoDataFound) { return 1; }
        return rondb_report_error(err, "client_del commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Delegation CRUD (PK = stateid_other 12B varbinary)
 * Same pattern as open-state with different table/column names.
 * ----------------------------------------------------------------------- */

int rondb_shim_deleg_put(void *handle, const struct mds_coord_deleg_row *row)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl, *idx_f, *idx_c;
    NdbTransaction *tx; NdbOperation *op; NdbError err;
    if (state == nullptr || row == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    tbl   = dict->getTable(RONDB_TBL_DELEGATIONS);
    idx_f = dict->getTable(RONDB_TBL_DELEG_BY_FILE);
    idx_c = dict->getTable(RONDB_TBL_DELEG_BY_CLIENT);
    if (tbl == nullptr || idx_f == nullptr || idx_c == nullptr) { return -1; }

    uint8_t sid_vb[13]; sid_vb[0] = 12; std::memcpy(sid_vb + 1, row->stateid_other, 12);
    tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 13);
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "deleg_put startTx"); }

    op = tx->getNdbOperation(tbl);
    if (op == nullptr) { err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "deleg_put"); }
    op->writeTuple();
    op->equal(RONDB_DG_COL_STATEID, (const char *)sid_vb, 13);
    op->setValue(RONDB_DG_COL_SEQID, (Uint32)row->seqid);
    (void)rondb_set_value_u64(op, RONDB_DG_COL_CLIENTID, row->clientid);
    (void)rondb_set_value_u64(op, RONDB_DG_COL_FILEID, row->fileid);
    op->setValue(RONDB_DG_COL_DELEG_TYPE, (Uint32)row->deleg_type);
    op->setValue(RONDB_DG_COL_OWNER_MDS, (Uint32)row->owner_mds_id);
    (void)rondb_set_value_u64(op, RONDB_DG_COL_OWNER_EPOCH, row->owner_boot_epoch);
    (void)rondb_set_value_u64(op, RONDB_DG_COL_GRANT_TIME, row->grant_time_ns);
    op->setValue(RONDB_DG_COL_RECALL_PEND, (Uint32)row->recall_pending);

    /* Secondary indexes */
    { NdbOperation *of = tx->getNdbOperation(idx_f);
      if (of) { of->writeTuple(); (void)rondb_equal_u64(of, RONDB_DG_COL_FILEID, row->fileid); of->equal(RONDB_DG_COL_STATEID, (const char *)sid_vb, 13); } }
    { NdbOperation *oc = tx->getNdbOperation(idx_c);
      if (oc) { oc->writeTuple(); (void)rondb_equal_u64(oc, RONDB_DG_COL_CLIENTID, row->clientid); oc->equal(RONDB_DG_COL_STATEID, (const char *)sid_vb, 13); } }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "deleg_put commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_deleg_get(void *handle, const uint8_t stateid_other[12],
                         struct mds_coord_deleg_row *row)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx; NdbOperation *op; NdbError err;
    if (state == nullptr || row == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DELEGATIONS); if (tbl == nullptr) { return -1; }

    uint8_t sid_vb[13]; sid_vb[0] = 12; std::memcpy(sid_vb + 1, stateid_other, 12);
    tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 13);
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "deleg_get startTx"); }
    op = tx->getNdbOperation(tbl);
    if (op == nullptr) { err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "deleg_get"); }
    op->readTuple(NdbOperation::LM_CommittedRead);
    op->equal(RONDB_DG_COL_STATEID, (const char *)sid_vb, 13);
    NdbRecAttr *a_seq = op->getValue(RONDB_DG_COL_SEQID, nullptr);
    NdbRecAttr *a_cid = op->getValue(RONDB_DG_COL_CLIENTID, nullptr);
    NdbRecAttr *a_fid = op->getValue(RONDB_DG_COL_FILEID, nullptr);
    NdbRecAttr *a_dt  = op->getValue(RONDB_DG_COL_DELEG_TYPE, nullptr);
    NdbRecAttr *a_mds = op->getValue(RONDB_DG_COL_OWNER_MDS, nullptr);
    NdbRecAttr *a_ep  = op->getValue(RONDB_DG_COL_OWNER_EPOCH, nullptr);
    NdbRecAttr *a_gt  = op->getValue(RONDB_DG_COL_GRANT_TIME, nullptr);
    NdbRecAttr *a_rp  = op->getValue(RONDB_DG_COL_RECALL_PEND, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::NoDataFound) { return 1; }
        return rondb_report_error(err, "deleg_get exec");
    }
    if (a_seq->isNULL() > 0) { rondb_get_ndb(state)->closeTransaction(tx); return 1; }

    std::memset(row, 0, sizeof(*row));
    std::memcpy(row->stateid_other, stateid_other, 12);
    row->seqid = a_seq->u_32_value();
    row->clientid = a_cid->u_64_value();
    row->fileid = a_fid->u_64_value();
    row->deleg_type = a_dt->u_32_value();
    row->owner_mds_id = a_mds->u_32_value();
    row->owner_boot_epoch = a_ep->u_64_value();
    row->grant_time_ns = a_gt->u_64_value();
    row->recall_pending = (uint8_t)a_rp->u_32_value();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_deleg_del(void *handle, const uint8_t stateid_other[12])
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    if (state == nullptr) { return -1; }
    struct mds_coord_deleg_row row;
    int rc = rondb_shim_deleg_get(handle, stateid_other, &row);
    if (rc != 0) { return rc; }

    NdbDictionary::Dictionary *dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *tbl   = dict->getTable(RONDB_TBL_DELEGATIONS);
    const NdbDictionary::Table *idx_f = dict->getTable(RONDB_TBL_DELEG_BY_FILE);
    const NdbDictionary::Table *idx_c = dict->getTable(RONDB_TBL_DELEG_BY_CLIENT);
    if (tbl == nullptr) { return -1; }

    uint8_t sid_vb[13]; sid_vb[0] = 12; std::memcpy(sid_vb + 1, stateid_other, 12);
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 13);
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "deleg_del startTx"); }
    NdbError err;
    { NdbOperation *op = tx->getNdbOperation(tbl);
      if (op) { op->deleteTuple(); op->equal(RONDB_DG_COL_STATEID, (const char *)sid_vb, 13); } }
    if (idx_f) { NdbOperation *df = tx->getNdbOperation(idx_f);
      if (df) { df->deleteTuple(); (void)rondb_equal_u64(df, RONDB_DG_COL_FILEID, row.fileid); df->equal(RONDB_DG_COL_STATEID, (const char *)sid_vb, 13); } }
    if (idx_c) { NdbOperation *dc = tx->getNdbOperation(idx_c);
      if (dc) { dc->deleteTuple(); (void)rondb_equal_u64(dc, RONDB_DG_COL_CLIENTID, row.clientid); dc->equal(RONDB_DG_COL_STATEID, (const char *)sid_vb, 13); } }
    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); if (err.code == 626) { return 0; } return rondb_report_error(err, "deleg_del commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_deleg_scan_file(void *handle, uint64_t fileid,
                               rondb_deleg_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict; NdbError err;
    if (state == nullptr || cb == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *idx = dict->getTable(RONDB_TBL_DELEG_BY_FILE);
    if (idx == nullptr) { return -1; }
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) { return -1; }
    NdbScanOperation *scan = tx->getNdbScanOperation(idx);
    if (scan == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    scan->readTuples(NdbOperation::LM_CommittedRead);
    NdbRecAttr *a_fid = scan->getValue(RONDB_DG_COL_FILEID, nullptr);
    NdbRecAttr *a_sid = scan->getValue(RONDB_DG_COL_STATEID, nullptr);
    if (!a_fid || !a_sid) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    if (tx->execute(NdbTransaction::NoCommit) == -1) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    int nr;
    while ((nr = scan->nextResult(true)) == 0) {
        if (a_fid->u_64_value() != fileid) continue;
        const char *sp = a_sid->aRef(); if (!sp) continue;
        uint8_t sr[12]; if ((uint8_t)sp[0] != 12) continue;
        std::memcpy(sr, sp + 1, 12);
        struct mds_coord_deleg_row r;
        if (rondb_shim_deleg_get(handle, sr, &r) == 0) { if (cb(&r, ctx) != 0) break; }
    }
    scan->close(); rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_deleg_scan_client(void *handle, uint64_t clientid,
                                 rondb_deleg_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    if (state == nullptr || cb == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *idx = dict->getTable(RONDB_TBL_DELEG_BY_CLIENT);
    if (idx == nullptr) { return -1; }
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) { return -1; }
    NdbScanOperation *scan = tx->getNdbScanOperation(idx);
    if (scan == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    scan->readTuples(NdbOperation::LM_CommittedRead);
    NdbRecAttr *a_cid = scan->getValue(RONDB_DG_COL_CLIENTID, nullptr);
    NdbRecAttr *a_sid = scan->getValue(RONDB_DG_COL_STATEID, nullptr);
    if (!a_cid || !a_sid) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    if (tx->execute(NdbTransaction::NoCommit) == -1) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    int nr;
    while ((nr = scan->nextResult(true)) == 0) {
        if (a_cid->u_64_value() != clientid) continue;
        const char *sp = a_sid->aRef(); if (!sp) continue;
        uint8_t sr[12]; if ((uint8_t)sp[0] != 12) continue;
        std::memcpy(sr, sp + 1, 12);
        struct mds_coord_deleg_row r;
        if (rondb_shim_deleg_get(handle, sr, &r) == 0) { if (cb(&r, ctx) != 0) break; }
    }
    scan->close(); rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Session CRUD (PK = session_id 16B varbinary)
 * ----------------------------------------------------------------------- */

int rondb_shim_session_put(void *handle, const struct mds_coord_session_row *row)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    if (state == nullptr || row == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *tbl = dict->getTable(RONDB_TBL_SESSIONS);
    const NdbDictionary::Table *idx_c = dict->getTable(RONDB_TBL_SESSION_BY_CLIENT);
    if (tbl == nullptr || idx_c == nullptr) { return -1; }

    uint8_t sid_vb[17]; sid_vb[0] = 16; std::memcpy(sid_vb + 1, row->session_id, 16);
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 17);
    if (tx == nullptr) { return rondb_report_error(rondb_get_ndb(state)->getNdbError(), "session_put startTx"); }
    NdbError err;
    NdbOperation *op = tx->getNdbOperation(tbl);
    if (op == nullptr) { err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "session_put"); }
    op->writeTuple();
    op->equal(RONDB_SS_COL_SESSION_ID, (const char *)sid_vb, 17);
    (void)rondb_set_value_u64(op, RONDB_SS_COL_CLIENTID, row->clientid);
    op->setValue(RONDB_SS_COL_NUM_SLOTS, (Uint32)row->num_slots);
    op->setValue(RONDB_SS_COL_CB_PROG, (Uint32)row->cb_prog);
    op->setValue(RONDB_SS_COL_CB_SEC, (Uint32)row->cb_sec_flavor);
    op->setValue(RONDB_SS_COL_OWNER_MDS, (Uint32)row->owner_mds_id);
    (void)rondb_set_value_u64(op, RONDB_SS_COL_OWNER_EPOCH, row->owner_boot_epoch);
    (void)rondb_set_value_u64(op, RONDB_SS_COL_CREATED_NS, row->created_ns);

    { NdbOperation *oc = tx->getNdbOperation(idx_c);
      if (oc) { oc->writeTuple(); (void)rondb_equal_u64(oc, RONDB_SS_COL_CLIENTID, row->clientid); oc->equal(RONDB_SS_COL_SESSION_ID, (const char *)sid_vb, 17); } }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "session_put commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_session_get(void *handle, const uint8_t session_id[16],
                           struct mds_coord_session_row *row)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    if (state == nullptr || row == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *tbl = dict->getTable(RONDB_TBL_SESSIONS);
    if (tbl == nullptr) { return -1; }

    uint8_t sid_vb[17]; sid_vb[0] = 16; std::memcpy(sid_vb + 1, session_id, 16);
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 17);
    if (tx == nullptr) { return -1; }
    NdbError err;
    NdbOperation *op = tx->getNdbOperation(tbl);
    if (op == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    op->readTuple(NdbOperation::LM_CommittedRead);
    op->equal(RONDB_SS_COL_SESSION_ID, (const char *)sid_vb, 17);
    NdbRecAttr *a_cid = op->getValue(RONDB_SS_COL_CLIENTID, nullptr);
    NdbRecAttr *a_ns  = op->getValue(RONDB_SS_COL_NUM_SLOTS, nullptr);
    NdbRecAttr *a_cp  = op->getValue(RONDB_SS_COL_CB_PROG, nullptr);
    NdbRecAttr *a_cs  = op->getValue(RONDB_SS_COL_CB_SEC, nullptr);
    NdbRecAttr *a_mds = op->getValue(RONDB_SS_COL_OWNER_MDS, nullptr);
    NdbRecAttr *a_ep  = op->getValue(RONDB_SS_COL_OWNER_EPOCH, nullptr);
    NdbRecAttr *a_cr  = op->getValue(RONDB_SS_COL_CREATED_NS, nullptr);

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::NoDataFound) { return 1; }
        return -1;
    }
    if (a_ns->isNULL() > 0) { rondb_get_ndb(state)->closeTransaction(tx); return 1; }
    std::memset(row, 0, sizeof(*row));
    std::memcpy(row->session_id, session_id, 16);
    row->clientid = a_cid->u_64_value();
    row->num_slots = a_ns->u_32_value();
    row->cb_prog = a_cp->u_32_value();
    row->cb_sec_flavor = a_cs->u_32_value();
    row->owner_mds_id = a_mds->u_32_value();
    row->owner_boot_epoch = a_ep->u_64_value();
    row->created_ns = a_cr->u_64_value();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_session_del(void *handle, const uint8_t session_id[16])
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    if (state == nullptr) { return -1; }
    struct mds_coord_session_row row;
    int rc = rondb_shim_session_get(handle, session_id, &row);
    if (rc != 0) { return rc; }

    NdbDictionary::Dictionary *dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *tbl = dict->getTable(RONDB_TBL_SESSIONS);
    const NdbDictionary::Table *idx_c = dict->getTable(RONDB_TBL_SESSION_BY_CLIENT);
    if (tbl == nullptr) { return -1; }

    uint8_t sid_vb[17]; sid_vb[0] = 16; std::memcpy(sid_vb + 1, session_id, 16);
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 17);
    if (tx == nullptr) { return -1; }
    NdbError err;
    { NdbOperation *op = tx->getNdbOperation(tbl);
      if (op) { op->deleteTuple(); op->equal(RONDB_SS_COL_SESSION_ID, (const char *)sid_vb, 17); } }
    if (idx_c) { NdbOperation *dc = tx->getNdbOperation(idx_c);
      if (dc) { dc->deleteTuple(); (void)rondb_equal_u64(dc, RONDB_SS_COL_CLIENTID, row.clientid); dc->equal(RONDB_SS_COL_SESSION_ID, (const char *)sid_vb, 17); } }
    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "session_del commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_session_scan_client(void *handle, uint64_t clientid,
                                   rondb_session_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    if (state == nullptr || cb == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *idx = dict->getTable(RONDB_TBL_SESSION_BY_CLIENT);
    if (idx == nullptr) { return -1; }
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) { return -1; }
    NdbScanOperation *scan = tx->getNdbScanOperation(idx);
    if (scan == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    scan->readTuples(NdbOperation::LM_CommittedRead);
    NdbRecAttr *a_cid = scan->getValue(RONDB_SS_COL_CLIENTID, nullptr);
    NdbRecAttr *a_sid = scan->getValue(RONDB_SS_COL_SESSION_ID, nullptr);
    if (!a_cid || !a_sid) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    if (tx->execute(NdbTransaction::NoCommit) == -1) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    int nr;
    while ((nr = scan->nextResult(true)) == 0) {
        if (a_cid->u_64_value() != clientid) continue;
        const char *sp = a_sid->aRef(); if (!sp) continue;
        uint8_t sr[16]; if ((uint8_t)sp[0] != 16) continue;
        std::memcpy(sr, sp + 1, 16);
        struct mds_coord_session_row r;
        if (rondb_shim_session_get(handle, sr, &r) == 0) { if (cb(&r, ctx) != 0) break; }
    }
    scan->close(); rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

/* -----------------------------------------------------------------------
 * Byte-range lock CRUD (PK = fileid + lock_id, both u64)
 * ----------------------------------------------------------------------- */

int rondb_shim_bytelock_put(void *handle, const struct mds_coord_lock_row *row)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    if (state == nullptr || row == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *tbl = dict->getTable(RONDB_TBL_BYTE_LOCKS);
    const NdbDictionary::Table *idx = dict->getTable(RONDB_TBL_LOCK_BY_OWNER);
    if (tbl == nullptr || idx == nullptr) { return -1; }

    uint8_t pk[8]; rondb_put_hint_u64(pk, row->fileid);
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk, 8);
    if (tx == nullptr) { return -1; }
    NdbError err;
    NdbOperation *op = tx->getNdbOperation(tbl);
    if (op == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    op->writeTuple();
    (void)rondb_equal_u64(op, RONDB_BL_COL_FILEID, row->fileid);
    (void)rondb_equal_u64(op, RONDB_BL_COL_LOCK_ID, row->lock_id);
    (void)rondb_set_value_u64(op, RONDB_BL_COL_OFFSET, row->offset);
    (void)rondb_set_value_u64(op, RONDB_BL_COL_LENGTH, row->length);
    op->setValue(RONDB_BL_COL_LOCK_TYPE, (Uint32)row->lock_type);
    (void)rondb_set_value_u64(op, RONDB_BL_COL_CLIENTID, row->clientid);
    { uint8_t ov[129]; uint32_t ol = row->owner_len > 128 ? 128 : row->owner_len;
      ov[0] = (uint8_t)ol; std::memcpy(ov + 1, row->owner, ol);
      op->setValue(RONDB_BL_COL_OWNER, (const char *)ov, 1 + ol); }
    op->setValue(RONDB_BL_COL_OWNER_LEN, (Uint32)row->owner_len);
    { uint8_t sv[13]; sv[0] = 12; std::memcpy(sv + 1, row->stateid_other, 12);
      op->setValue(RONDB_BL_COL_STATEID, (const char *)sv, 13); }
    op->setValue(RONDB_BL_COL_SEQID, (Uint32)row->seqid);
    { uint8_t osv[13]; osv[0] = 12; std::memcpy(osv + 1, row->open_stateid_other, 12);
      op->setValue(RONDB_BL_COL_OPEN_STATEID, (const char *)osv, 13); }
    op->setValue(RONDB_BL_COL_OWNER_MDS, (Uint32)row->owner_mds_id);
    (void)rondb_set_value_u64(op, RONDB_BL_COL_OWNER_EPOCH, row->owner_boot_epoch);

    { NdbOperation *oi = tx->getNdbOperation(idx);
      if (oi) { oi->writeTuple(); (void)rondb_equal_u64(oi, RONDB_BL_COL_CLIENTID, row->clientid);
                (void)rondb_equal_u64(oi, RONDB_BL_COL_FILEID, row->fileid);
                (void)rondb_equal_u64(oi, RONDB_BL_COL_LOCK_ID, row->lock_id); } }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx); return rondb_report_error(err, "bytelock_put");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_bytelock_del(void *handle, uint64_t fileid, uint64_t lock_id)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *tbl = dict->getTable(RONDB_TBL_BYTE_LOCKS);
    if (tbl == nullptr) { return -1; }
    uint8_t pk[8]; rondb_put_hint_u64(pk, fileid);
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)pk, 8);
    if (tx == nullptr) { return -1; }
    NdbOperation *op = tx->getNdbOperation(tbl);
    if (op == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    op->deleteTuple();
    (void)rondb_equal_u64(op, RONDB_BL_COL_FILEID, fileid);
    (void)rondb_equal_u64(op, RONDB_BL_COL_LOCK_ID, lock_id);
    NdbError err;
    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::NoDataFound) { return 1; }
        return rondb_report_error(err, "bytelock_del");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_bytelock_scan_file(void *handle, uint64_t fileid,
                                  rondb_lock_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    if (state == nullptr || cb == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *tbl = dict->getTable(RONDB_TBL_BYTE_LOCKS);
    if (tbl == nullptr) { return -1; }
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) { return -1; }
    NdbScanOperation *scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    scan->readTuples(NdbOperation::LM_CommittedRead);

    NdbRecAttr *a_fid = scan->getValue(RONDB_BL_COL_FILEID, nullptr);
    NdbRecAttr *a_lid = scan->getValue(RONDB_BL_COL_LOCK_ID, nullptr);
    NdbRecAttr *a_off = scan->getValue(RONDB_BL_COL_OFFSET, nullptr);
    NdbRecAttr *a_len = scan->getValue(RONDB_BL_COL_LENGTH, nullptr);
    NdbRecAttr *a_lt  = scan->getValue(RONDB_BL_COL_LOCK_TYPE, nullptr);
    NdbRecAttr *a_cid = scan->getValue(RONDB_BL_COL_CLIENTID, nullptr);
    NdbRecAttr *a_own = scan->getValue(RONDB_BL_COL_OWNER, nullptr);
    NdbRecAttr *a_ol  = scan->getValue(RONDB_BL_COL_OWNER_LEN, nullptr);
    NdbRecAttr *a_sid = scan->getValue(RONDB_BL_COL_STATEID, nullptr);
    NdbRecAttr *a_seq = scan->getValue(RONDB_BL_COL_SEQID, nullptr);
    NdbRecAttr *a_mds = scan->getValue(RONDB_BL_COL_OWNER_MDS, nullptr);
    NdbRecAttr *a_ep  = scan->getValue(RONDB_BL_COL_OWNER_EPOCH, nullptr);
    if (!a_fid || !a_lid || !a_off || !a_len || !a_lt || !a_cid ||
        !a_own || !a_ol || !a_sid || !a_seq || !a_mds || !a_ep) {
        rondb_get_ndb(state)->closeTransaction(tx); return -1;
    }
    if (tx->execute(NdbTransaction::NoCommit) == -1) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    int nr;
    while ((nr = scan->nextResult(true)) == 0) {
        if (a_fid->u_64_value() != fileid) continue;
        struct mds_coord_lock_row r;
        std::memset(&r, 0, sizeof(r));
        r.fileid = a_fid->u_64_value();
        r.lock_id = a_lid->u_64_value();
        r.offset = a_off->u_64_value();
        r.length = a_len->u_64_value();
        r.lock_type = a_lt->u_32_value();
        r.clientid = a_cid->u_64_value();
        r.owner_len = a_ol->u_32_value();
        if (r.owner_len > 128) r.owner_len = 128;
        { const char *p = a_own->aRef();
          if (p) { uint32_t vl = (uint32_t)(uint8_t)p[0]; if (vl > 128) vl = 128; std::memcpy(r.owner, p + 1, vl); } }
        { const char *p = a_sid->aRef();
          if (p && (uint8_t)p[0] == 12) { std::memcpy(r.stateid_other, p + 1, 12); } }
        r.seqid = a_seq->u_32_value();
        r.owner_mds_id = a_mds->u_32_value();
        r.owner_boot_epoch = a_ep->u_64_value();
        if (cb(&r, ctx) != 0) break;
    }
    scan->close(); rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_bytelock_reap_client(void *handle, uint64_t clientid)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *idx = dict->getTable(RONDB_TBL_LOCK_BY_OWNER);
    if (idx == nullptr) { return -1; }

    /* Scan lock_by_owner for this clientid, collect (fileid, lock_id), then delete. */
    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) { return -1; }
    NdbScanOperation *scan = tx->getNdbScanOperation(idx);
    if (scan == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    scan->readTuples(NdbOperation::LM_CommittedRead);
    NdbRecAttr *a_cid = scan->getValue(RONDB_BL_COL_CLIENTID, nullptr);
    NdbRecAttr *a_fid = scan->getValue(RONDB_BL_COL_FILEID, nullptr);
    NdbRecAttr *a_lid = scan->getValue(RONDB_BL_COL_LOCK_ID, nullptr);
    if (!a_cid || !a_fid || !a_lid) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    if (tx->execute(NdbTransaction::NoCommit) == -1) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }

    struct reap_entry { uint64_t fileid; uint64_t lock_id; };
    std::vector<reap_entry> to_del;
    int nr;
    while ((nr = scan->nextResult(true)) == 0) {
        if (a_cid->u_64_value() != clientid) continue;
        to_del.push_back({a_fid->u_64_value(), a_lid->u_64_value()});
    }
    scan->close(); rondb_get_ndb(state)->closeTransaction(tx);

    for (auto &e : to_del) {
        rondb_shim_bytelock_del(handle, e.fileid, e.lock_id);
    }
    return 0;
}

/* -----------------------------------------------------------------------
 * DRC slot CRUD (PK = session_id + slot_id)
 * cached_reply uses NDB Blob API for large payloads.
 * ----------------------------------------------------------------------- */

int rondb_shim_drc_slot_put(void *handle, const uint8_t session_id[16],
                            uint32_t slot_id, uint32_t seq_id,
                            const void *cached_reply, uint32_t reply_len)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    if (state == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *tbl = dict->getTable(RONDB_TBL_DRC_SLOTS);
    if (tbl == nullptr) { return -1; }

    uint8_t sid_vb[17]; sid_vb[0] = 16;
    if (session_id) { std::memcpy(sid_vb + 1, session_id, 16); }
    else { std::memset(sid_vb + 1, 0, 16); }

    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 17);
    if (tx == nullptr) { return -1; }
    NdbError err;
    NdbOperation *op = tx->getNdbOperation(tbl);
    if (op == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    op->writeTuple();
    op->equal(RONDB_DR_COL_SESSION_ID, (const char *)sid_vb, 17);
    op->equal(RONDB_DR_COL_SLOT_ID, (Uint32)slot_id);
    op->setValue(RONDB_DR_COL_SEQ_ID, (Uint32)seq_id);
    op->setValue(RONDB_DR_COL_REPLY_LEN, (Uint32)reply_len);

    struct timespec now; clock_gettime(CLOCK_REALTIME, &now);
    uint64_t now_ns = (uint64_t)now.tv_sec * 1000000000ULL + (uint64_t)now.tv_nsec;
    (void)rondb_set_value_u64(op, RONDB_DR_COL_LAST_USED_NS, now_ns);

    /* Write blob. */
    NdbBlob *blob = op->getBlobHandle(RONDB_DR_COL_REPLY);
    if (blob == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    if (cached_reply && reply_len > 0) {
        if (blob->setValue(cached_reply, reply_len) != 0) {
            rondb_get_ndb(state)->closeTransaction(tx); return -1;
        }
    } else {
        blob->setNull();
    }

    if (tx->execute(NdbTransaction::Commit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "drc_slot_put commit");
    }
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_drc_slot_get(void *handle, const uint8_t session_id[16],
                            uint32_t slot_id,
                            struct mds_coord_drc_slot_row *row)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    if (state == nullptr || row == nullptr) { return -1; }
    dict = rondb_get_dictionary(state); if (dict == nullptr) { return -1; }
    const NdbDictionary::Table *tbl = dict->getTable(RONDB_TBL_DRC_SLOTS);
    if (tbl == nullptr) { return -1; }

    uint8_t sid_vb[17]; sid_vb[0] = 16;
    if (session_id) { std::memcpy(sid_vb + 1, session_id, 16); }
    else { std::memset(sid_vb + 1, 0, 16); }

    NdbTransaction *tx = rondb_get_ndb(state)->startTransaction(tbl, (const char *)sid_vb, 17);
    if (tx == nullptr) { return -1; }
    NdbError err;
    NdbOperation *op = tx->getNdbOperation(tbl);
    if (op == nullptr) { rondb_get_ndb(state)->closeTransaction(tx); return -1; }
    op->readTuple(NdbOperation::LM_CommittedRead);
    op->equal(RONDB_DR_COL_SESSION_ID, (const char *)sid_vb, 17);
    op->equal(RONDB_DR_COL_SLOT_ID, (Uint32)slot_id);
    NdbRecAttr *a_seq = op->getValue(RONDB_DR_COL_SEQ_ID, nullptr);
    NdbRecAttr *a_rl  = op->getValue(RONDB_DR_COL_REPLY_LEN, nullptr);
    NdbRecAttr *a_lu  = op->getValue(RONDB_DR_COL_LAST_USED_NS, nullptr);
    NdbBlob *blob = op->getBlobHandle(RONDB_DR_COL_REPLY);

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError(); rondb_get_ndb(state)->closeTransaction(tx);
        if (err.classification == NdbError::NoDataFound) { return 1; }
        return -1;
    }
    if (a_seq->isNULL() > 0) { rondb_get_ndb(state)->closeTransaction(tx); return 1; }

    std::memset(row, 0, sizeof(*row));
    if (session_id) { std::memcpy(row->session_id, session_id, 16); }
    row->slot_id = slot_id;
    row->seq_id = a_seq->u_32_value();
    row->reply_len = a_rl->u_32_value();
    row->last_used_ns = a_lu->u_64_value();

    /* Read blob data. */
    row->cached_reply = nullptr;
    if (blob != nullptr && row->reply_len > 0) {
        int is_null = 0;
        blob->getNull(is_null);
        if (!is_null) {
            Uint64 blen = 0;
            blob->getLength(blen);
            if (blen > 0 && blen <= 65536) {
                row->cached_reply = (uint8_t *)std::malloc((size_t)blen);
                if (row->cached_reply) {
                    Uint32 readlen = (Uint32)blen;
                    blob->readData(row->cached_reply, readlen);
                    if (tx->execute(NdbTransaction::NoCommit) == -1) {
                        std::free(row->cached_reply);
                        row->cached_reply = nullptr;
                        row->reply_len = 0;
                    }
                }
            }
        }
    }

    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

static int rondb_define_open_state_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_OPEN_STATE);
    { NdbDictionary::Column c; c.setName(RONDB_OS_COL_STATEID);
      c.setType(NdbDictionary::Column::Varbinary); c.setLength(12);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    rondb_add_unsigned(tbl, RONDB_OS_COL_SEQID);
    rondb_add_bigunsigned(tbl, RONDB_OS_COL_CLIENTID, false, false);
    rondb_add_bigunsigned(tbl, RONDB_OS_COL_FILEID, false, false);
    rondb_add_unsigned(tbl, RONDB_OS_COL_SHARE_ACCESS);
    rondb_add_unsigned(tbl, RONDB_OS_COL_SHARE_DENY);
    rondb_add_varbinary(tbl, RONDB_OS_COL_OPEN_OWNER, 128, false, false);
    rondb_add_unsigned(tbl, RONDB_OS_COL_OWNER_LEN);
    rondb_add_unsigned(tbl, RONDB_OS_COL_OWNER_MDS);
    rondb_add_bigunsigned(tbl, RONDB_OS_COL_OWNER_EPOCH, false, false);
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_open_by_file_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_OPEN_BY_FILE);
    { NdbDictionary::Column c; c.setName(RONDB_OS_COL_FILEID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    { NdbDictionary::Column c; c.setName(RONDB_OS_COL_STATEID);
      c.setType(NdbDictionary::Column::Varbinary); c.setLength(12);
      c.setPrimaryKey(true); c.setPartitionKey(false); c.setNullable(false);
      tbl.addColumn(c); }
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_open_by_client_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_OPEN_BY_CLIENT);
    { NdbDictionary::Column c; c.setName(RONDB_OS_COL_CLIENTID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    { NdbDictionary::Column c; c.setName(RONDB_OS_COL_STATEID);
      c.setType(NdbDictionary::Column::Varbinary); c.setLength(12);
      c.setPrimaryKey(true); c.setPartitionKey(false); c.setNullable(false);
      tbl.addColumn(c); }
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_byte_locks_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_BYTE_LOCKS);
    { NdbDictionary::Column c; c.setName(RONDB_BL_COL_FILEID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    { NdbDictionary::Column c; c.setName(RONDB_BL_COL_LOCK_ID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(false); c.setNullable(false);
      tbl.addColumn(c); }
    rondb_add_bigunsigned(tbl, RONDB_BL_COL_OFFSET, false, false);
    rondb_add_bigunsigned(tbl, RONDB_BL_COL_LENGTH, false, false);
    rondb_add_unsigned(tbl, RONDB_BL_COL_LOCK_TYPE);
    rondb_add_bigunsigned(tbl, RONDB_BL_COL_CLIENTID, false, false);
    rondb_add_varbinary(tbl, RONDB_BL_COL_OWNER, 128, false, false);
    rondb_add_unsigned(tbl, RONDB_BL_COL_OWNER_LEN);
    rondb_add_varbinary(tbl, RONDB_BL_COL_STATEID, 12, false, false);
    rondb_add_unsigned(tbl, RONDB_BL_COL_SEQID);
    rondb_add_varbinary(tbl, RONDB_BL_COL_OPEN_STATEID, 12, false, false);
    rondb_add_unsigned(tbl, RONDB_BL_COL_OWNER_MDS);
    rondb_add_bigunsigned(tbl, RONDB_BL_COL_OWNER_EPOCH, false, false);
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_lock_by_owner_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_LOCK_BY_OWNER);
    { NdbDictionary::Column c; c.setName(RONDB_BL_COL_CLIENTID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    { NdbDictionary::Column c; c.setName(RONDB_BL_COL_FILEID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(false); c.setNullable(false);
      tbl.addColumn(c); }
    { NdbDictionary::Column c; c.setName(RONDB_BL_COL_LOCK_ID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(false); c.setNullable(false);
      tbl.addColumn(c); }
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_delegations_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_DELEGATIONS);
    { NdbDictionary::Column c; c.setName(RONDB_DG_COL_STATEID);
      c.setType(NdbDictionary::Column::Varbinary); c.setLength(12);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    rondb_add_unsigned(tbl, RONDB_DG_COL_SEQID);
    rondb_add_bigunsigned(tbl, RONDB_DG_COL_CLIENTID, false, false);
    rondb_add_bigunsigned(tbl, RONDB_DG_COL_FILEID, false, false);
    rondb_add_unsigned(tbl, RONDB_DG_COL_DELEG_TYPE);
    rondb_add_unsigned(tbl, RONDB_DG_COL_OWNER_MDS);
    rondb_add_bigunsigned(tbl, RONDB_DG_COL_OWNER_EPOCH, false, false);
    rondb_add_bigunsigned(tbl, RONDB_DG_COL_GRANT_TIME, false, false);
    rondb_add_tinyunsigned(tbl, RONDB_DG_COL_RECALL_PEND);
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_deleg_by_file_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_DELEG_BY_FILE);
    { NdbDictionary::Column c; c.setName(RONDB_DG_COL_FILEID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    { NdbDictionary::Column c; c.setName(RONDB_DG_COL_STATEID);
      c.setType(NdbDictionary::Column::Varbinary); c.setLength(12);
      c.setPrimaryKey(true); c.setPartitionKey(false); c.setNullable(false);
      tbl.addColumn(c); }
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_deleg_by_client_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_DELEG_BY_CLIENT);
    { NdbDictionary::Column c; c.setName(RONDB_DG_COL_CLIENTID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    { NdbDictionary::Column c; c.setName(RONDB_DG_COL_STATEID);
      c.setType(NdbDictionary::Column::Varbinary); c.setLength(12);
      c.setPrimaryKey(true); c.setPartitionKey(false); c.setNullable(false);
      tbl.addColumn(c); }
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_clients_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_CLIENTS);
    { NdbDictionary::Column c; c.setName(RONDB_CL_COL_CLIENTID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    rondb_add_varbinary(tbl, RONDB_CL_COL_CO_OWNERID, 1024, false, false);
    rondb_add_varbinary(tbl, RONDB_CL_COL_VERIFIER, 8, false, false);
    rondb_add_tinyunsigned(tbl, RONDB_CL_COL_CONFIRMED);
    rondb_add_unsigned(tbl, RONDB_CL_COL_OWNER_MDS);
    rondb_add_bigunsigned(tbl, RONDB_CL_COL_OWNER_EPOCH, false, false);
    rondb_add_bigunsigned(tbl, RONDB_CL_COL_LEASE_NS, false, false);
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_sessions_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_SESSIONS);
    { NdbDictionary::Column c; c.setName(RONDB_SS_COL_SESSION_ID);
      c.setType(NdbDictionary::Column::Varbinary); c.setLength(16);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    rondb_add_bigunsigned(tbl, RONDB_SS_COL_CLIENTID, false, false);
    rondb_add_unsigned(tbl, RONDB_SS_COL_NUM_SLOTS);
    rondb_add_unsigned(tbl, RONDB_SS_COL_CB_PROG);
    rondb_add_unsigned(tbl, RONDB_SS_COL_CB_SEC);
    rondb_add_unsigned(tbl, RONDB_SS_COL_OWNER_MDS);
    rondb_add_bigunsigned(tbl, RONDB_SS_COL_OWNER_EPOCH, false, false);
    rondb_add_bigunsigned(tbl, RONDB_SS_COL_CREATED_NS, false, false);
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_session_by_client_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_SESSION_BY_CLIENT);
    { NdbDictionary::Column c; c.setName(RONDB_SS_COL_CLIENTID);
      c.setType(NdbDictionary::Column::Bigunsigned);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    { NdbDictionary::Column c; c.setName(RONDB_SS_COL_SESSION_ID);
      c.setType(NdbDictionary::Column::Varbinary); c.setLength(16);
      c.setPrimaryKey(true); c.setPartitionKey(false); c.setNullable(false);
      tbl.addColumn(c); }
    return rondb_create_table_if_not_exists(dict, tbl);
}

static int rondb_define_drc_slots_table(NdbDictionary::Dictionary *dict)
{
    NdbDictionary::Table tbl;
    tbl.setName(RONDB_TBL_DRC_SLOTS);
    { NdbDictionary::Column c; c.setName(RONDB_DR_COL_SESSION_ID);
      c.setType(NdbDictionary::Column::Varbinary); c.setLength(16);
      c.setPrimaryKey(true); c.setPartitionKey(true); c.setNullable(false);
      tbl.addColumn(c); }
    { NdbDictionary::Column c; c.setName(RONDB_DR_COL_SLOT_ID);
      c.setType(NdbDictionary::Column::Unsigned);
      c.setPrimaryKey(true); c.setPartitionKey(false); c.setNullable(false);
      tbl.addColumn(c); }
    rondb_add_unsigned(tbl, RONDB_DR_COL_SEQ_ID);
    { NdbDictionary::Column c; c.setName(RONDB_DR_COL_REPLY);
      c.setType(NdbDictionary::Column::Blob);
      c.setInlineSize(256); c.setPartSize(2000); c.setStripeSize(0);
      c.setNullable(true);
      tbl.addColumn(c); }
    rondb_add_unsigned(tbl, RONDB_DR_COL_REPLY_LEN);
    rondb_add_bigunsigned(tbl, RONDB_DR_COL_LAST_USED_NS, false, false);
    return rondb_create_table_if_not_exists(dict, tbl);
}

/* -----------------------------------------------------------------------
 * Metadata search scans (mds-find / mds-apid)
 *
 * Both entry points are strictly read-only: one LM_CommittedRead table
 * scan, no row locks, no mutation, no DDL.  readTuples(..., 0, 0) asks
 * for maximum parallelism so every fragment is scanned concurrently.
 *
 * Rows are drained with the two-level nextResult() idiom used elsewhere
 * in this file: nextResult(true) fetches a batch from the data nodes,
 * then nextResult(false) walks the rows already cached locally.  That
 * costs one round trip per batch instead of one per row.
 * ----------------------------------------------------------------------- */

/** Resolve a column number by name.  Returns -1 when absent. */
static int rondb_scan_col_no(const NdbDictionary::Table *tbl,
                             const char *name, int *out)
{
    const NdbDictionary::Column *col = tbl->getColumn(name);

    if (col == nullptr) { return -1; }
    *out = col->getColumnNo();
    return 0;
}

/**
 * Push the caller's inode predicates into an NdbScanFilter AND-block.
 *
 * Operand width matters.  NdbScanFilter::eq/ge/le are inline wrappers
 * that hardcode a 4- or 8-byte operand, so they are only correct for
 * Unsigned and Bigunsigned columns.  inode_type is Tinyunsigned, so it
 * uses the explicit cmp() form with a genuine 1-byte operand rather than
 * relying on a truncated Uint32 read, which would be endian-dependent.
 *
 * Comparison direction: NdbScanFilter deliberately inverts the operand
 * order of the underlying interpreter instructions (see the table3[]
 * comment in NdbScanFilter.cpp), so ge(col, v) does mean "col >= v".
 *
 * @return 0 on success, -1 if any predicate could not be encoded.
 */
static int rondb_inode_scan_push_filter(
    NdbScanFilter &sf,
    const NdbDictionary::Table *tbl,
    const struct rondb_inode_scan_filter *f)
{
    int colno;

    if (sf.begin(NdbScanFilter::AND) != 0) { return -1; }

    if (f->type != 0) {
        Uint8 tv = (Uint8)f->type;

        if (rondb_scan_col_no(tbl, RONDB_INO_COL_TYPE, &colno) != 0) {
            return -1;
        }
        if (sf.cmp(NdbScanFilter::COND_EQ, colno,
                   &tv, (Uint32)sizeof(tv)) != 0) {
            return -1;
        }
    }
    if (f->has_size_min) {
        if (rondb_scan_col_no(tbl, RONDB_INO_COL_FILE_SIZE, &colno) != 0 ||
            sf.ge(colno, (Uint64)f->size_min) != 0) { return -1; }
    }
    if (f->has_size_max) {
        if (rondb_scan_col_no(tbl, RONDB_INO_COL_FILE_SIZE, &colno) != 0 ||
            sf.le(colno, (Uint64)f->size_max) != 0) { return -1; }
    }
    if (f->has_uid) {
        if (rondb_scan_col_no(tbl, RONDB_INO_COL_UID, &colno) != 0 ||
            sf.eq(colno, (Uint64)f->uid) != 0) { return -1; }
    }
    if (f->has_gid) {
        if (rondb_scan_col_no(tbl, RONDB_INO_COL_GID, &colno) != 0 ||
            sf.eq(colno, (Uint64)f->gid) != 0) { return -1; }
    }
    if (f->has_mtime_min) {
        if (rondb_scan_col_no(tbl, RONDB_INO_COL_MTIME_SEC, &colno) != 0 ||
            sf.ge(colno, (Uint64)f->mtime_min) != 0) { return -1; }
    }
    if (f->has_mtime_max) {
        if (rondb_scan_col_no(tbl, RONDB_INO_COL_MTIME_SEC, &colno) != 0 ||
            sf.le(colno, (Uint64)f->mtime_max) != 0) { return -1; }
    }
    if (f->has_ctime_min) {
        if (rondb_scan_col_no(tbl, RONDB_INO_COL_CTIME_SEC, &colno) != 0 ||
            sf.ge(colno, (Uint64)f->ctime_min) != 0) { return -1; }
    }
    if (f->has_ctime_max) {
        if (rondb_scan_col_no(tbl, RONDB_INO_COL_CTIME_SEC, &colno) != 0 ||
            sf.le(colno, (Uint64)f->ctime_max) != 0) { return -1; }
    }

    return (sf.end() == 0) ? 0 : -1;
}

/** True when at least one predicate in @p f is active. */
static bool rondb_inode_scan_filter_active(
    const struct rondb_inode_scan_filter *f)
{
    return f != nullptr &&
           (f->type != 0 || f->has_size_min || f->has_size_max ||
            f->has_uid || f->has_gid ||
            f->has_mtime_min || f->has_mtime_max ||
            f->has_ctime_min || f->has_ctime_max);
}

int rondb_shim_inode_scan(void *handle,
                          const struct rondb_inode_scan_filter *filter,
                          rondb_inode_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_fid, *a_type, *a_mode, *a_nlink, *a_uid, *a_gid;
    NdbRecAttr *a_size, *a_mtime, *a_ctime, *a_flags, *a_parent;
    NdbError err;
    int rc;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_INODES);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "inode_scan startTx");
    }
    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "inode_scan getScanOp");
    }
    /* parallel = 0 => scan all fragments concurrently. */
    if (scan->readTuples(NdbOperation::LM_CommittedRead, 0, 0) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "inode_scan readTuples");
    }

    /* Only define a filter when at least one predicate is active: an
     * empty AND-group is pointless interpreted code on every row. */
    if (rondb_inode_scan_filter_active(filter)) {
        NdbScanFilter sf(scan);

        if (rondb_inode_scan_push_filter(sf, tbl, filter) != 0) {
            err = sf.getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "inode_scan filter");
        }
    }

    a_fid    = scan->getValue(RONDB_INO_COL_FILEID, nullptr);
    a_type   = scan->getValue(RONDB_INO_COL_TYPE, nullptr);
    a_mode   = scan->getValue(RONDB_INO_COL_MODE, nullptr);
    a_nlink  = scan->getValue(RONDB_INO_COL_NLINK, nullptr);
    a_uid    = scan->getValue(RONDB_INO_COL_UID, nullptr);
    a_gid    = scan->getValue(RONDB_INO_COL_GID, nullptr);
    a_size   = scan->getValue(RONDB_INO_COL_FILE_SIZE, nullptr);
    a_mtime  = scan->getValue(RONDB_INO_COL_MTIME_SEC, nullptr);
    a_ctime  = scan->getValue(RONDB_INO_COL_CTIME_SEC, nullptr);
    a_flags  = scan->getValue(RONDB_INO_COL_FLAGS, nullptr);
    a_parent = scan->getValue(RONDB_INO_COL_PARENT, nullptr);
    if (a_fid == nullptr || a_type == nullptr || a_mode == nullptr ||
        a_nlink == nullptr || a_uid == nullptr || a_gid == nullptr ||
        a_size == nullptr || a_mtime == nullptr || a_ctime == nullptr ||
        a_flags == nullptr || a_parent == nullptr) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "inode_scan exec");
    }

    while ((rc = scan->nextResult(true)) == 0) {
        do {
            struct rondb_inode_scan_row row;

            row.fileid        = a_fid->u_64_value();
            row.uid           = a_uid->u_64_value();
            row.gid           = a_gid->u_64_value();
            row.size          = a_size->u_64_value();
            row.parent_fileid = a_parent->u_64_value();
            row.mtime_sec     = (int64_t)a_mtime->u_64_value();
            row.ctime_sec     = (int64_t)a_ctime->u_64_value();
            row.mode          = a_mode->u_32_value();
            row.nlink         = a_nlink->u_32_value();
            row.flags         = a_flags->u_32_value();
            row.type          = (uint8_t)a_type->u_8_value();

            if (cb(&row, ctx) != 0) {
                scan->close();
                rondb_get_ndb(state)->closeTransaction(tx);
                return 0;   /* caller asked to stop -- not an error */
            }
            rc = scan->nextResult(false);
        } while (rc == 0);

        if (rc == -1) {
            err = scan->getNdbError();
            scan->close();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "inode_scan next");
        }
    }
    if (rc == -1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "inode_scan nextBatch");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

int rondb_shim_dirent_scan_name(void *handle,
                                const char *like_pattern,
                                rondb_dirent_scan_cb cb, void *ctx)
{
    rondb_shim_handle *state = rondb_checked_handle(handle, nullptr);
    NdbDictionary::Dictionary *dict;
    const NdbDictionary::Table *tbl;
    NdbTransaction *tx;
    NdbScanOperation *scan;
    NdbRecAttr *a_parent, *a_name, *a_cfid, *a_ctype;
    NdbError err;
    int rc;

    if (state == nullptr || cb == nullptr) { return -1; }

    dict = rondb_get_dictionary(state);
    if (dict == nullptr) { return -1; }
    tbl = dict->getTable(RONDB_TBL_DIRENTS);
    if (tbl == nullptr) { return -1; }

    tx = rondb_get_ndb(state)->startTransaction();
    if (tx == nullptr) {
        return rondb_report_error(rondb_get_ndb(state)->getNdbError(),
                                 "dirent_scan startTx");
    }
    scan = tx->getNdbScanOperation(tbl);
    if (scan == nullptr) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dirent_scan getScanOp");
    }
    /* parallel = 0 => scan all fragments concurrently. */
    if (scan->readTuples(NdbOperation::LM_CommittedRead, 0, 0) != 0) {
        err = scan->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dirent_scan readTuples");
    }

    /* Optional LIKE pre-filter on entry_name.  This is a wire-traffic
     * optimisation only -- the caller still matches names exactly on
     * whatever it receives -- so the pattern is required to be a
     * superset of the intended match set and a miss here can never
     * produce a wrong answer.
     *
     * Unlike every other comparison, branch_col_like takes the pattern
     * WITHOUT the column's length prefix (see NdbScanFilter.hpp), so the
     * raw bytes are passed straight through. */
    if (like_pattern != nullptr && like_pattern[0] != '\0') {
        const NdbDictionary::Column *col =
            tbl->getColumn(RONDB_DIR_COL_NAME);
        size_t pat_len = std::strlen(like_pattern);
        NdbScanFilter sf(scan);

        if (col == nullptr || pat_len > 255U) {
            rondb_get_ndb(state)->closeTransaction(tx);
            return -1;
        }
        if (sf.begin(NdbScanFilter::AND) != 0 ||
            sf.cmp(NdbScanFilter::COND_LIKE, col->getColumnNo(),
                   like_pattern, (Uint32)pat_len) != 0 ||
            sf.end() != 0) {
            err = sf.getNdbError();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "dirent_scan filter");
        }
    }

    a_parent = scan->getValue(RONDB_DIR_COL_PARENT, nullptr);
    a_name   = scan->getValue(RONDB_DIR_COL_NAME, nullptr);
    a_cfid   = scan->getValue(RONDB_DIR_COL_CHILD_FID, nullptr);
    a_ctype  = scan->getValue(RONDB_DIR_COL_CHILD_TYPE, nullptr);
    if (a_parent == nullptr || a_name == nullptr ||
        a_cfid == nullptr || a_ctype == nullptr) {
        rondb_get_ndb(state)->closeTransaction(tx);
        return -1;
    }

    if (tx->execute(NdbTransaction::NoCommit) == -1) {
        err = tx->getNdbError();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dirent_scan exec");
    }

    while ((rc = scan->nextResult(true)) == 0) {
        do {
            uint64_t parent_fid = a_parent->u_64_value();
            uint64_t child_fid  = a_cfid->u_64_value();
            uint8_t  child_type = (uint8_t)a_ctype->u_8_value();
            const char *name_ptr = a_name->aRef();
            uint32_t name_len;

            /* entry_name is Varbinary(255): one length byte, then the
             * bytes themselves.  The name is not NUL-terminated. */
            if (name_ptr == nullptr) {
                rc = scan->nextResult(false);
                continue;
            }
            name_len = (uint32_t)(uint8_t)name_ptr[0];

            if (cb(parent_fid, child_fid, child_type,
                   name_ptr + 1, name_len, ctx) != 0) {
                scan->close();
                rondb_get_ndb(state)->closeTransaction(tx);
                return 0;   /* caller asked to stop -- not an error */
            }
            rc = scan->nextResult(false);
        } while (rc == 0);

        if (rc == -1) {
            err = scan->getNdbError();
            scan->close();
            rondb_get_ndb(state)->closeTransaction(tx);
            return rondb_report_error(err, "dirent_scan next");
        }
    }
    if (rc == -1) {
        err = scan->getNdbError();
        scan->close();
        rondb_get_ndb(state)->closeTransaction(tx);
        return rondb_report_error(err, "dirent_scan nextBatch");
    }

    scan->close();
    rondb_get_ndb(state)->closeTransaction(tx);
    return 0;
}

}  /* extern "C" */

#endif /* HAVE_RONDB */
