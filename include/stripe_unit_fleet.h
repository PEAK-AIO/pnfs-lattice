/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * stripe_unit_fleet.h -- the fleet gate for raising the stripe-unit
 * ceiling.
 *
 * A head whose stripe_unit_max_bytes is above 2 GiB raises the RonDB
 * schema version row to RONDB_SCHEMA_VERSION_WIDE_UNIT the first time
 * it starts (catalogue_rondb.c), so that builds without the 64-bit
 * stripe unit refuse to start against the cluster from then on.  Builds
 * released before that guard do not refuse: they log the version
 * refusal from the bootstrap and continue once the legacy probe table
 * answers, and would then serve a wide file with the low word of its
 * unit.  The guard therefore must not be raised while such a build is
 * part of the fleet.
 *
 * Every head of this release publishes, each time it starts and
 * whatever its ceiling, the root xattr
 *     system.lattice.u64.aware.<mds_id> = <boot epoch, 8 bytes, BE>
 * after it registered in the node registry: proof that the head
 * running under that registry row knows the 64-bit stripe unit.  A
 * head started with the ceiling raised checks, before the guard is
 * raised, that every other registry row carries a marker equal to the
 * row's boot epoch, and does not start when one does not; the message
 * names that head.  A head restarted with an older build gets a new
 * boot epoch and no marker, so its old marker does not vouch for it.
 *
 * Reach: the check runs where the guard is raised.  An older build that
 * joins or is restarted AFTER the guard is up is not stopped by it (it
 * logs the refusal and serves); keeping such builds off a cluster whose
 * version row is 11 is an operational rule, documented with the key.
 *
 * Thread safety: plain catalogue calls; no state of its own.
 */

#ifndef STRIPE_UNIT_FLEET_H
#define STRIPE_UNIT_FLEET_H

#include <stdbool.h>
#include <stdint.h>

#include "pnfs_mds.h"

struct mds_catalogue;

/** Root xattr of a head's marker; the argument is its mds_id. */
#define STRIPE_UNIT_FLEET_XATTR_FMT "system.lattice.u64.aware.%u"

/**
 * Publish this head's marker: boot epoch of its current registry row.
 * Called after node registration, every start, at any ceiling.
 * @return MDS_OK, MDS_ERR_INVAL (NULL catalogue, mds_id 0), or the
 *         catalogue's status.
 */
enum mds_status stripe_unit_fleet_publish(struct mds_catalogue *cat,
                                          uint32_t mds_id,
                                          uint64_t boot_epoch);

/** Outcome of stripe_unit_fleet_check(). */
struct stripe_unit_fleet_result {
    bool     all_aware;      /**< Every other registry row has its marker. */
    uint32_t checked;        /**< Registry rows examined (self excluded). */
    uint32_t blocking_id;    /**< First head without a matching marker; 0 if none. */
    uint64_t blocking_epoch; /**< Its registry boot epoch. */
    uint64_t blocking_heartbeat_ns; /**< Its last heartbeat (registry clock). */
    char     blocking_host[MDS_DS_HOST_MAX]; /**< Its registered hostname. */
};

/**
 * Check every node-registry row other than @p self_id for a marker
 * equal to the row's boot epoch.  A backend without a registry has no
 * other heads: all_aware with checked == 0.  Any failure to read the
 * registry or a marker is returned as an error (the caller fails
 * closed); a missing marker is not an error, it is all_aware == false.
 * @return MDS_OK with @p out filled, MDS_ERR_INVAL, or the catalogue's
 *         status.
 */
enum mds_status stripe_unit_fleet_check(struct mds_catalogue *cat,
                                        uint32_t self_id,
                                        struct stripe_unit_fleet_result *out);

#endif /* STRIPE_UNIT_FLEET_H */
