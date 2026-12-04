/*
 * (c) Mark Klarzynski NetApp.com
 * SPDX-License-Identifier: MIT
 *
 * test_stripe_unit_fleet.c -- the fleet gate for raising the stripe-unit
 * ceiling (stripe_unit_fleet.h) over the in-memory catalogue's node
 * registry: markers are published under a head's registry row, and the
 * check names the first head whose row has no matching marker.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "pnfs_mds.h"
#include "mds_catalogue.h"
#include "mds_cluster.h"
#include "stripe_unit_fleet.h"
#include "test_helpers.h"

static int passed;
static int failed;

#define ASSERT_TRUE(cond) do {                                          \
    if (!(cond)) {                                                      \
        fprintf(stderr, "  FAIL %s:%d: %s\n",                           \
                __FILE__, __LINE__, #cond);                             \
        failed++;                                                       \
        return;                                                         \
    }                                                                   \
} while (0)

#define ASSERT_EQ(a, b) ASSERT_TRUE((a) == (b))

static void test_publish(void)
{
    struct mds_catalogue *cat;
    void *val = NULL;
    uint32_t len = 0;
    static const uint8_t want[8] = { 0x01, 0x02, 0x03, 0x04,
                                     0x05, 0x06, 0x07, 0x08 };

    fprintf(stdout, "  publish:                          ");
    cat = open_test_catalogue();
    ASSERT_TRUE(cat != NULL);
    ASSERT_EQ(stripe_unit_fleet_publish(NULL, 1, 1), MDS_ERR_INVAL);
    ASSERT_EQ(stripe_unit_fleet_publish(cat, 0, 1), MDS_ERR_INVAL);
    /* The marker is the boot epoch, 8 bytes big-endian, on the root. */
    ASSERT_EQ(stripe_unit_fleet_publish(cat, 7, 0x0102030405060708ULL), MDS_OK);
    ASSERT_EQ(mds_cat_xattr_get(cat, MDS_FILEID_ROOT,
                                "system.lattice.u64.aware.7", &val, &len),
              MDS_OK);
    ASSERT_EQ(len, 8U);
    ASSERT_EQ(memcmp(val, want, 8), 0);
    free(val);
    /* A new incarnation overwrites it. */
    ASSERT_EQ(stripe_unit_fleet_publish(cat, 7, 9), MDS_OK);
    val = NULL;
    ASSERT_EQ(mds_cat_xattr_get(cat, MDS_FILEID_ROOT,
                                "system.lattice.u64.aware.7", &val, &len),
              MDS_OK);
    ASSERT_EQ(len, 8U);
    ASSERT_EQ(((const uint8_t *)val)[7], 9U);
    free(val);
    mds_catalogue_close(cat);
    fprintf(stdout, "PASS\n");
    passed++;
}

static void test_check(void)
{
    struct mds_catalogue *cat;
    struct stripe_unit_fleet_result res;

    fprintf(stdout, "  check:                            ");
    cat = open_test_catalogue();
    ASSERT_TRUE(cat != NULL);
    ASSERT_EQ(stripe_unit_fleet_check(NULL, 1, &res), MDS_ERR_INVAL);
    ASSERT_EQ(stripe_unit_fleet_check(cat, 1, NULL), MDS_ERR_INVAL);

    /* An empty registry: nobody to vouch for. */
    ASSERT_EQ(stripe_unit_fleet_check(cat, 1, &res), MDS_OK);
    ASSERT_TRUE(res.all_aware);
    ASSERT_EQ(res.checked, 0U);
    ASSERT_EQ(res.blocking_id, 0U);

    /* Three heads registered; self (1) is never examined. */
    ASSERT_EQ(mds_cluster_node_register(cat, 1, 100, "h1", 2049, 9401), MDS_OK);
    ASSERT_EQ(mds_cluster_node_register(cat, 2, 200, "h2", 2049, 9401), MDS_OK);
    ASSERT_EQ(mds_cluster_node_register(cat, 3, 300, "h3", 2049, 9401), MDS_OK);
    ASSERT_EQ(stripe_unit_fleet_check(cat, 1, &res), MDS_OK);
    ASSERT_TRUE(!res.all_aware);
    ASSERT_EQ(res.checked, 2U);
    ASSERT_TRUE(res.blocking_id == 2U || res.blocking_id == 3U);
    ASSERT_EQ(res.blocking_epoch, res.blocking_id == 2U ? 200ULL : 300ULL);
    ASSERT_EQ(strcmp(res.blocking_host, res.blocking_id == 2U ? "h2" : "h3"), 0);

    /* Head 2 publishes for its row; head 3 still blocks. */
    ASSERT_EQ(stripe_unit_fleet_publish(cat, 2, 200), MDS_OK);
    ASSERT_EQ(stripe_unit_fleet_check(cat, 1, &res), MDS_OK);
    ASSERT_TRUE(!res.all_aware);
    ASSERT_EQ(res.blocking_id, 3U);
    ASSERT_EQ(res.blocking_epoch, 300ULL);

    /* A marker from an earlier incarnation of head 3 does not vouch
     * for its current row. */
    ASSERT_EQ(stripe_unit_fleet_publish(cat, 3, 299), MDS_OK);
    ASSERT_EQ(stripe_unit_fleet_check(cat, 1, &res), MDS_OK);
    ASSERT_TRUE(!res.all_aware);
    ASSERT_EQ(res.blocking_id, 3U);

    /* The matching marker: every other head vouched. */
    ASSERT_EQ(stripe_unit_fleet_publish(cat, 3, 300), MDS_OK);
    ASSERT_EQ(stripe_unit_fleet_check(cat, 1, &res), MDS_OK);
    ASSERT_TRUE(res.all_aware);
    ASSERT_EQ(res.checked, 2U);
    ASSERT_EQ(res.blocking_id, 0U);

    /* Seen from head 2, head 1 (unpublished) blocks. */
    ASSERT_EQ(stripe_unit_fleet_check(cat, 2, &res), MDS_OK);
    ASSERT_TRUE(!res.all_aware);
    ASSERT_EQ(res.blocking_id, 1U);
    ASSERT_EQ(res.blocking_epoch, 100ULL);
    ASSERT_EQ(stripe_unit_fleet_publish(cat, 1, 100), MDS_OK);
    ASSERT_EQ(stripe_unit_fleet_check(cat, 2, &res), MDS_OK);
    ASSERT_TRUE(res.all_aware);

    /* Head 3 restarts with a new epoch (an older build would publish
     * nothing): its old marker no longer matches. */
    ASSERT_EQ(mds_cluster_node_deregister(cat, 3, 300), MDS_OK);
    ASSERT_EQ(mds_cluster_node_register(cat, 3, 301, "h3", 2049, 9401), MDS_OK);
    ASSERT_EQ(stripe_unit_fleet_check(cat, 1, &res), MDS_OK);
    ASSERT_TRUE(!res.all_aware);
    ASSERT_EQ(res.blocking_id, 3U);
    ASSERT_EQ(res.blocking_epoch, 301ULL);

    mds_catalogue_close(cat);
    fprintf(stdout, "PASS\n");
    passed++;
}

int main(void)
{
    fprintf(stdout, "test_stripe_unit_fleet:\n");
    test_publish();
    test_check();
    fprintf(stdout, "%d passed, %d failed\n", passed, failed);
    return failed == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}
