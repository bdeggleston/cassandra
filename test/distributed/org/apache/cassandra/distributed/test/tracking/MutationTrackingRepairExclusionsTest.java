/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test.tracking;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;

import static java.lang.String.format;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.clearWholeRing;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.excludeWholeRing;
import static org.assertj.core.api.Assertions.assertThat;

public class MutationTrackingRepairExclusionsTest extends TestBaseImpl
{
    private static final String KEYSPACE = "repair_exclusions_ks";
    private static final String TABLE = "tbl";
    private static final int NODES = 3;
    private static final int RF = 3;
    private static final int ROWS = 100;

    private static final int COORDINATOR = 1;
    private static final int PEER = 2;

    private static Cluster cluster;

    @BeforeClass
    public static void setupCluster() throws Exception
    {
        org.apache.cassandra.config.CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.setInt(org.apache.cassandra.replication.Version.V2.version());

        cluster = Cluster.build().withNodes(NODES)
                         .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(NODES, 1))
                         .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(NODES, "dc0", "rack0"))
                         .withConfig(config -> config.with(NETWORK, GOSSIP).set("num_tokens", 1))
                         .start();

        cluster.schemaChange(format("CREATE KEYSPACE %s WITH replication = " +
                                    "{'class':'SimpleStrategy','replication_factor':%d} AND replication_type='tracked'",
                                    KEYSPACE, RF));
        cluster.schemaChange(format("CREATE TABLE %s.%s (pk int PRIMARY KEY, v int)", KEYSPACE, TABLE));

        for (int n = 1; n <= NODES; n++)
            ClusterUtils.awaitRingHealthy(cluster.get(n));

        for (int i = 0; i < ROWS; i++)
            cluster.coordinator(COORDINATOR).execute(format("INSERT INTO %s.%s (pk, v) VALUES (?, ?)", KEYSPACE, TABLE),
                                                     ConsistencyLevel.QUORUM, i, i);

        cluster.forEach(node -> node.flush(KEYSPACE));
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
    }

    @AfterClass
    public static void tearDownCluster()
    {
        try
        {
            if (cluster != null)
                cluster.close();
        }
        finally
        {
            org.apache.cassandra.config.CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.reset();
        }
    }

    @After
    public void cleanupExclusionsAndFilters()
    {
        cluster.filters().reset();
        clearWholeRing(cluster, KEYSPACE, COORDINATOR, PEER);
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
    }

    @Test
    public void repairIsRefusedWhileAPeerIsExcluded()
    {
        long mark = cluster.get(COORDINATOR).logs().mark();
        cluster.get(COORDINATOR).nodetoolResult("repair", KEYSPACE).asserts().success();

        excludeWholeRing(cluster, KEYSPACE, PEER);

        cluster.get(COORDINATOR).nodetoolResult("repair", KEYSPACE).asserts().failure();
        assertRefused(cluster, mark, "is excluded for range .* of keyspace " + KEYSPACE);
    }

    @Test
    public void fullRepairIsRefusedWhileAPeerIsExcluded()
    {
        long mark = cluster.get(COORDINATOR).logs().mark();
        cluster.get(COORDINATOR).nodetoolResult("repair", "--full", KEYSPACE).asserts().success();

        excludeWholeRing(cluster, KEYSPACE, PEER);

        cluster.get(COORDINATOR).nodetoolResult("repair", "--full", KEYSPACE).asserts().failure();
        assertRefused(cluster, mark, "is excluded for range .* of keyspace " + KEYSPACE);
    }

    @Test
    public void forcedRepairSkipsAnExcludedPeer()
    {
        long mark = cluster.get(COORDINATOR).logs().mark();
        excludeWholeRing(cluster, KEYSPACE, PEER);

        cluster.get(COORDINATOR).nodetoolResult("repair", "--force", KEYSPACE).asserts().success();

        assertThat(cluster.get(COORDINATOR).logs().grep(mark, "Removing excluded node .* due to -force").getResult())
            .describedAs("the excluded peer should have been skipped, not merely tolerated")
            .isNotEmpty();
    }

    @Test
    public void repairCoordinatedByAnExcludedNodeIsRefusedEvenWithForce()
    {
        long mark = cluster.get(COORDINATOR).logs().mark();
        excludeWholeRing(cluster, KEYSPACE, COORDINATOR);

        cluster.get(COORDINATOR).nodetoolResult("repair", KEYSPACE).asserts().failure();
        assertRefused(cluster, mark, "Cannot coordinate a repair");

        cluster.get(COORDINATOR).nodetoolResult("repair", "--force", KEYSPACE).asserts().failure();
    }

    @Test
    public void inFlightRepairIsAbandonedWhenAParticipantBecomesExcluded() throws Throwable
    {
        long mark = cluster.get(COORDINATOR).logs().mark();
        cluster.filters().verbs(Verb.VALIDATION_RSP.id).drop();

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            Future<NodeToolResult> repair = executor.submit(() -> cluster.get(COORDINATOR)
                                                                        .nodetoolResult("repair", "--full", KEYSPACE));

            awaitLog(cluster, mark, "Requesting merkle trees");
            excludeWholeRing(cluster, KEYSPACE, PEER);

            awaitLog(cluster, mark, "session abandoned because a participant is no longer authoritative");
            repair.get(2, TimeUnit.MINUTES).asserts().failure();
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    private static void awaitLog(Cluster cluster, long mark, String message) throws InterruptedException
    {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
        while (System.nanoTime() < deadline)
        {
            if (!cluster.get(COORDINATOR).logs().grep(mark, message).getResult().isEmpty())
                return;
            Thread.sleep(200);
        }
        throw new AssertionError("timed out waiting for the coordinator to log: " + message);
    }

    private static void assertRefused(Cluster cluster, long mark, String message)
    {
        assertThat(cluster.get(COORDINATOR).logs().grep(mark, message).getResult())
            .describedAs("the repair should have been refused with a message naming the exclusion")
            .isNotEmpty();
    }

}
