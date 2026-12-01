/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * dyn_scrub.c -- Orphan scrub for dynamic striping objects.  See
 * dyn_scrub.h.
 *
 * Thread safety: one scrub thread; the counters are atomics read by
 * the metrics renderer.  The thread holds no engine lock while it
 * walks a directory, and every decision to reclaim goes through
 * dyn_stripe_object_named() at the moment of the decision.
 */

#include <dirent.h>
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>

#include "dyn_scrub.h"
#include "dyn_stripe.h"
#include "mds_catalogue.h"
#include "proxy_io.h"
#include "mds_log.h"

#define SCRUB_ENTRY_PAUSE_US 2000U   /* pause after every candidate check */
#define SCRUB_BATCH_PAUSE_US 20000U  /* pause every SCRUB_BATCH entries */
#define SCRUB_BATCH          512U

struct dyn_scrub {
    struct dyn_stripe_ctx      *dyn;
    struct mds_catalogue       *cat;
    const struct mds_proxy_ctx *proxy;
    uint32_t                    interval_sec;
    uint32_t                    grace_sec;

    pthread_t                   thread;
    pthread_mutex_t             lock;
    pthread_cond_t              cond;
    bool                        stopping;
    bool                        started;

    _Atomic uint64_t            passes;
    _Atomic uint64_t            entries_seen;
    _Atomic uint64_t            candidates;
    _Atomic uint64_t            kept_named;
    _Atomic uint64_t            kept_young;
    _Atomic uint64_t            reclaimed;
    _Atomic uint64_t            reclaim_failed;
    _Atomic uint64_t            dirs_failed;
};

/* Parse "{fileid}_{coord}_0" with a private coordinate.  False for every
 * other name (region-0 objects, pool objects, foreign files). */
static bool scrub_parse_name(const char *name, uint64_t *fileid,
                             uint32_t *coord)
{
    char *end = NULL;
    unsigned long long fid;
    unsigned long c;

    if (name == NULL || name[0] < '1' || name[0] > '9') {
        return false;
    }
    errno = 0;
    fid = strtoull(name, &end, 10);
    if (errno != 0 || end == name || *end != '_' || fid == 0ULL) {
        return false;
    }
    name = end + 1;
    if (name[0] < '0' || name[0] > '9') {
        return false;
    }
    c = strtoul(name, &end, 10);
    if (end == name || strcmp(end, "_0") != 0) {
        return false;
    }
    if (c < DYN_COORD_PRIVATE_MIN || c > DYN_COORD_PRIVATE_MAX) {
        return false;
    }
    *fileid = (uint64_t)fid;
    *coord = (uint32_t)c;
    return true;
}

/* Sleep @p us unless the scrub is stopping; true when it may go on. */
static bool scrub_pause(struct dyn_scrub *s, uint32_t us)
{
    struct timespec deadline;
    bool go;

    (void)clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += (time_t)(us / 1000000U);
    deadline.tv_nsec += (long)(us % 1000000U) * 1000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec += 1;
        deadline.tv_nsec -= 1000000000L;
    }
    pthread_mutex_lock(&s->lock);
    while (!s->stopping &&
           pthread_cond_timedwait(&s->cond, &s->lock, &deadline) == 0) {
        /* spurious wake-up: keep waiting for the deadline */
    }
    go = !s->stopping;
    pthread_mutex_unlock(&s->lock);
    return go;
}

/* One candidate: reclaim when old enough and unnamed. */
static void scrub_candidate(struct dyn_scrub *s, uint32_t ds_id,
                            const char *dir, const char *name,
                            uint64_t fileid, uint32_t coord, time_t now)
{
    char path[MDS_MAX_PATH];
    struct stat sb;
    enum mds_status st;

    atomic_fetch_add_explicit(&s->candidates, 1, memory_order_relaxed);
    if (snprintf(path, sizeof(path), "%s/%s", dir, name) >= (int)sizeof(path) ||
        stat(path, &sb) != 0) {
        return;
    }
    if (sb.st_mtime > now || (uint64_t)(now - sb.st_mtime) < s->grace_sec ||
        sb.st_ctime > now || (uint64_t)(now - sb.st_ctime) < s->grace_sec) {
        atomic_fetch_add_explicit(&s->kept_young, 1, memory_order_relaxed);
        return;
    }
    if (dyn_stripe_object_named(s->dyn, fileid, ds_id, coord)) {
        atomic_fetch_add_explicit(&s->kept_named, 1, memory_order_relaxed);
        return;
    }
    /* The ordinary DS GC unlinks exactly this slot; no handle needed. */
    st = mds_cat_gc_enqueue_hint(s->cat, NULL, fileid, ds_id, NULL, 0U,
                                 MDS_GC_SWEEP_SLOT(coord, 0U));
    if (st != MDS_OK) {
        atomic_fetch_add_explicit(&s->reclaim_failed, 1, memory_order_relaxed);
        return;
    }
    atomic_fetch_add_explicit(&s->reclaimed, 1, memory_order_relaxed);
    MDS_LOG_INFO(LOG_COMP_MDS,
                 "dyn_scrub: orphan %s on ds %u queued for GC",
                 name, (unsigned)ds_id);
}

/* Walk one DS data directory.  True when the pass may continue. */
static bool scrub_ds(struct dyn_scrub *s, uint32_t ds_id)
{
    char mount[MDS_MAX_PATH];
    char dir[MDS_MAX_PATH];
    DIR *dh;
    const struct dirent *de;
    uint32_t in_batch = 0;
    time_t now = time(NULL);

    if (mds_proxy_mount_path(s->proxy, ds_id, mount, sizeof(mount)) != MDS_OK) {
        return true;
    }
    if (snprintf(dir, sizeof(dir), "%s/data", mount) >= (int)sizeof(dir)) {
        return true;
    }
    dh = opendir(dir);
    if (dh == NULL) {
        atomic_fetch_add_explicit(&s->dirs_failed, 1, memory_order_relaxed);
        return true;
    }
    /* The stream is private to this thread (glibc serialises readdir
     * per stream; the MT-unsafe note concerns a shared stream). */
    /* NOLINTNEXTLINE(concurrency-mt-unsafe) */
    while ((de = readdir(dh)) != NULL) {
        uint64_t fileid = 0;
        uint32_t coord = 0;

        atomic_fetch_add_explicit(&s->entries_seen, 1, memory_order_relaxed);
        if (scrub_parse_name(de->d_name, &fileid, &coord)) {
            scrub_candidate(s, ds_id, dir, de->d_name, fileid, coord, now);
            if (!scrub_pause(s, SCRUB_ENTRY_PAUSE_US)) {
                break;
            }
        }
        if (++in_batch >= SCRUB_BATCH) {
            in_batch = 0;
            if (!scrub_pause(s, SCRUB_BATCH_PAUSE_US)) {
                break;
            }
        }
    }
    closedir(dh);
    pthread_mutex_lock(&s->lock);
    in_batch = s->stopping ? 1U : 0U;
    pthread_mutex_unlock(&s->lock);
    return in_batch == 0U;
}

static void scrub_pass(struct dyn_scrub *s)
{
    struct mds_ds_info *list = NULL;
    uint32_t count = 0;
    uint32_t i;

    if (mds_cat_ds_list(s->cat, &list, &count) != MDS_OK) {
        atomic_fetch_add_explicit(&s->dirs_failed, 1, memory_order_relaxed);
        return;
    }
    for (i = 0; i < count; i++) {
        if (list[i].state != DS_ONLINE ||
            !mds_proxy_is_mounted(s->proxy, list[i].ds_id)) {
            continue;
        }
        if (!scrub_ds(s, list[i].ds_id)) {
            break;
        }
    }
    free(list);
    atomic_fetch_add_explicit(&s->passes, 1, memory_order_relaxed);
}

static void *scrub_main(void *arg)
{
    struct dyn_scrub *s = arg;

    /* First pass one interval after start: the daemon's own start-up
     * traffic (pool recovery, GC drain) should settle first. */
    while (scrub_pause(s, s->interval_sec * 1000000U)) {
        scrub_pass(s);
    }
    return NULL;
}

enum mds_status dyn_scrub_start(struct dyn_stripe_ctx *dyn,
                                struct mds_catalogue *cat,
                                const struct mds_proxy_ctx *proxy,
                                uint32_t interval_sec, uint32_t grace_sec,
                                struct dyn_scrub **out)
{
    struct dyn_scrub *s;

    if (dyn == NULL || cat == NULL || proxy == NULL || out == NULL ||
        interval_sec < 60U) {
        return MDS_ERR_INVAL;
    }
    *out = NULL;
    s = calloc(1, sizeof(*s));
    if (s == NULL) {
        return MDS_ERR_NOMEM;
    }
    s->dyn = dyn;
    s->cat = cat;
    s->proxy = proxy;
    s->interval_sec = interval_sec;
    s->grace_sec = grace_sec;
    pthread_mutex_init(&s->lock, NULL);
    pthread_cond_init(&s->cond, NULL);
    if (pthread_create(&s->thread, NULL, scrub_main, s) != 0) {
        pthread_cond_destroy(&s->cond);
        pthread_mutex_destroy(&s->lock);
        free(s);
        return MDS_ERR_IO;
    }
    s->started = true;
    *out = s;
    return MDS_OK;
}

void dyn_scrub_stop(struct dyn_scrub *s)
{
    if (s == NULL) {
        return;
    }
    pthread_mutex_lock(&s->lock);
    s->stopping = true;
    pthread_cond_broadcast(&s->cond);
    pthread_mutex_unlock(&s->lock);
    if (s->started) {
        (void)pthread_join(s->thread, NULL);
    }
    pthread_cond_destroy(&s->cond);
    pthread_mutex_destroy(&s->lock);
    free(s);
}

int dyn_scrub_metrics_render(const struct dyn_scrub *s, char *buf, size_t cap)
{
    int n;

    if (s == NULL || buf == NULL) {
        return 0;
    }
#define C(name) ((unsigned long)atomic_load_explicit(&s->name, memory_order_relaxed))
    n = snprintf(buf, cap,
        "# HELP pnfs_mds_dyn_scrub_passes_total completed scrub passes\n"
        "# TYPE pnfs_mds_dyn_scrub_passes_total counter\n"
        "pnfs_mds_dyn_scrub_passes_total %lu\n"
        "# HELP pnfs_mds_dyn_scrub_entries_total directory entries examined\n"
        "# TYPE pnfs_mds_dyn_scrub_entries_total counter\n"
        "pnfs_mds_dyn_scrub_entries_total %lu\n"
        "# HELP pnfs_mds_dyn_scrub_objects_total private objects by outcome\n"
        "# TYPE pnfs_mds_dyn_scrub_objects_total counter\n"
        "pnfs_mds_dyn_scrub_objects_total{outcome=\"candidate\"} %lu\n"
        "pnfs_mds_dyn_scrub_objects_total{outcome=\"kept_named\"} %lu\n"
        "pnfs_mds_dyn_scrub_objects_total{outcome=\"kept_young\"} %lu\n"
        "pnfs_mds_dyn_scrub_objects_total{outcome=\"reclaimed\"} %lu\n"
        "pnfs_mds_dyn_scrub_objects_total{outcome=\"reclaim_failed\"} %lu\n"
        "# HELP pnfs_mds_dyn_scrub_dirs_failed_total DS directories that could not be walked\n"
        "# TYPE pnfs_mds_dyn_scrub_dirs_failed_total counter\n"
        "pnfs_mds_dyn_scrub_dirs_failed_total %lu\n",
        C(passes), C(entries_seen), C(candidates), C(kept_named),
        C(kept_young), C(reclaimed), C(reclaim_failed), C(dirs_failed));
#undef C
    if (n < 0 || (size_t)n >= cap) {
        return -1;
    }
    return n;
}
