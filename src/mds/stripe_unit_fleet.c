/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * stripe_unit_fleet.c -- the fleet gate for raising the stripe-unit
 * ceiling.  See stripe_unit_fleet.h.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "stripe_unit_fleet.h"
#include "mds_catalogue.h"
#include "mds_cluster.h"

/* Room for the format's longest expansion (a 10-digit mds_id). */
#define FLEET_XATTR_NAME_MAX 64

static void epoch_encode(uint64_t epoch, uint8_t out[8])
{
    int i;

    for (i = 7; i >= 0; i--) {
        out[i] = (uint8_t)(epoch & 0xFFU);
        epoch >>= 8;
    }
}

static uint64_t epoch_decode(const uint8_t in[8])
{
    uint64_t value = 0;
    int i;

    for (i = 0; i < 8; i++) {
        value = (value << 8) | in[i];
    }
    return value;
}

static bool marker_name(uint32_t mds_id, char *name, size_t cap)
{
    int n = snprintf(name, cap, STRIPE_UNIT_FLEET_XATTR_FMT, (unsigned)mds_id);

    return n > 0 && (size_t)n < cap;
}

enum mds_status stripe_unit_fleet_publish(struct mds_catalogue *cat,
                                          uint32_t mds_id,
                                          uint64_t boot_epoch)
{
    char name[FLEET_XATTR_NAME_MAX];
    uint8_t wire[8];

    if (cat == NULL || mds_id == 0U || !marker_name(mds_id, name, sizeof(name))) {
        return MDS_ERR_INVAL;
    }
    epoch_encode(boot_epoch, wire);
    return mds_cat_xattr_put(cat, NULL, MDS_FILEID_ROOT, name, wire,
                             sizeof(wire));
}

struct fleet_scan {
    struct mds_catalogue           *cat;
    uint32_t                        self_id;
    struct stripe_unit_fleet_result *out;
    enum mds_status                 err;    /* first read failure */
};

/* Is the marker of @p mds_id present and equal to @p boot_epoch?
 * *aware is set; the return value reports a read failure. */
static enum mds_status marker_matches(struct mds_catalogue *cat,
                                      uint32_t mds_id, uint64_t boot_epoch,
                                      bool *aware)
{
    char name[FLEET_XATTR_NAME_MAX];
    void *val = NULL;
    uint32_t len = 0;
    enum mds_status st;

    *aware = false;
    if (!marker_name(mds_id, name, sizeof(name))) {
        return MDS_ERR_INVAL;
    }
    st = mds_cat_xattr_get(cat, MDS_FILEID_ROOT, name, &val, &len);
    if (st == MDS_ERR_NOTFOUND) {
        return MDS_OK;
    }
    if (st != MDS_OK) {
        return st;
    }
    *aware = (len == 8U && val != NULL && epoch_decode(val) == boot_epoch);
    free(val);
    return MDS_OK;
}

static int fleet_node_cb(uint32_t mds_id, uint64_t boot_epoch,
                         const char *hostname, uint16_t nfs_port,
                         uint16_t grpc_port, uint64_t last_heartbeat_ns,
                         void *arg)
{
    struct fleet_scan *scan = arg;
    bool aware = false;
    enum mds_status st;

    (void)nfs_port;
    (void)grpc_port;
    if (mds_id == scan->self_id) {
        return 0;       /* a row of a previous incarnation of this head */
    }
    scan->out->checked++;
    st = marker_matches(scan->cat, mds_id, boot_epoch, &aware);
    if (st != MDS_OK) {
        scan->err = st;
        return 1;       /* fail closed: the caller refuses */
    }
    if (aware || !scan->out->all_aware) {
        return 0;       /* the first blocking head is the one reported */
    }
    scan->out->all_aware = false;
    scan->out->blocking_id = mds_id;
    scan->out->blocking_epoch = boot_epoch;
    scan->out->blocking_heartbeat_ns = last_heartbeat_ns;
    (void)snprintf(scan->out->blocking_host, sizeof(scan->out->blocking_host),
                   "%s", hostname != NULL ? hostname : "");
    return 0;
}

enum mds_status stripe_unit_fleet_check(struct mds_catalogue *cat,
                                        uint32_t self_id,
                                        struct stripe_unit_fleet_result *out)
{
    struct fleet_scan scan;
    enum mds_status st;

    if (cat == NULL || out == NULL) {
        return MDS_ERR_INVAL;
    }
    memset(out, 0, sizeof(*out));
    out->all_aware = true;
    scan.cat = cat;
    scan.self_id = self_id;
    scan.out = out;
    scan.err = MDS_OK;
    st = mds_cluster_node_list(cat, fleet_node_cb, &scan);
    if (st == MDS_ERR_NOSUPPORT) {
        return MDS_OK;      /* no registry: no other head to vouch for */
    }
    if (st != MDS_OK) {
        return st;
    }
    return scan.err;
}
