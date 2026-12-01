/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * dyn_scrub.h -- Orphan scrub for dynamic striping objects.
 *
 * A region claim creates its objects before it publishes the record
 * that names them.  A crash between the two, a publish whose outcome
 * stayed unknown, or a GC row that never landed can therefore leave
 * objects at private coordinates ({fileid}_{64..1023}_0) that no record
 * names.  The scrub walks the data directory of every DS mounted on
 * this head, and queues such an object for the ordinary DS GC once it
 * is older than the grace period and the engine confirms that no
 * published record of its file names it (dyn_stripe_object_named:
 * every doubt keeps the object).  Off by default; one pass per
 * interval, rate limited, one DS at a time.
 */

#ifndef DYN_SCRUB_H
#define DYN_SCRUB_H

#include <stddef.h>
#include <stdint.h>

#include "pnfs_mds.h"

struct dyn_scrub;
struct dyn_stripe_ctx;
struct mds_catalogue;
struct mds_proxy_ctx;

/**
 * Start the scrub thread.  @p interval_sec between passes (>= 60),
 * @p grace_sec minimum object age before it may be reclaimed.
 * @return MDS_OK, MDS_ERR_INVAL, MDS_ERR_NOMEM, MDS_ERR_IO (thread).
 */
enum mds_status dyn_scrub_start(struct dyn_stripe_ctx *dyn,
                                struct mds_catalogue *cat,
                                const struct mds_proxy_ctx *proxy,
                                uint32_t interval_sec, uint32_t grace_sec,
                                struct dyn_scrub **out);

/** Stop the thread and free the context (NULL-safe; joins). */
void dyn_scrub_stop(struct dyn_scrub *scrub);

/** Prometheus text of the scrub counters; bytes written or -1. */
int dyn_scrub_metrics_render(const struct dyn_scrub *scrub, char *buf,
                             size_t cap);

#endif /* DYN_SCRUB_H */
