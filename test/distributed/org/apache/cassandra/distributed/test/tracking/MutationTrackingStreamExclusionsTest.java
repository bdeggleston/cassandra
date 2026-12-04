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
import java.net.InetSocketAddress;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.tcm.ClusterMetadata;

import static java.lang.String.format;
import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.distributed.action.GossipHelper.withProperty;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.awaitLog;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.clearWholeRing;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.excludeWholeRing;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.isExcluded;
import static org.assertj.core.api.Assertions.assertThat;

public class MutationTrackingStreamExclusionsTest extends TestBaseImpl
{
    private static final String KEYSPACE = "stream_exclusions_ks";
    private static final String OTHER_KEYSPACE = "stream_exclusions_other_ks";
    private static final String TABLE = "tbl";
    private static final int NODES = 3;
    private static final int RF = 3;
    private static final int ROWS = 100;

    @org.junit.BeforeClass
    public static void setupClusterSafeVersion()
    {
        org.apache.cassandra.config.CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.setInt(org.apache.cassandra.replication.Version.V2.version());
    }

    @org.junit.AfterClass
    public static void tearDownClusterSafeVersion()
    {
        org.apache.cassandra.config.CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.reset();
    }

    @Test
    public void bootstrapCannotCompleteWhileEveryStreamSourceIsExcluded() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            excludeWholeRing(cluster, KEYSPACE, 1, 2, 3);

            IInvokableInstance joining = startWithoutJoining(cluster);
            joining.nodetoolResult("join").asserts().failure();

            awaitLog(cluster, NODES + 1, "every participant is excluded for that range");
            assertThat(cluster.get(1).callOnInstance(() -> ClusterMetadata.current().directory.peerState(
                ClusterMetadata.current().directory.peerId(
                    org.apache.cassandra.locator.InetAddressAndPort.getByNameUnchecked("127.0.0.4"))).name()))
                .describedAs("joining node must not complete join while every participant is excluded")
                .isNotEqualTo("JOINED");
        }
    }

    @Test
    public void bootstrapSourcesAroundAnExcludedReplica() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            excludeWholeRing(cluster, KEYSPACE, 2);

            IInvokableInstance joining = startWithoutJoining(cluster);
            joining.nodetoolResult("join").asserts().success();
            ClusterUtils.awaitRingJoin(cluster.get(1), joining);

            assertThat(joining.logs().grep("exists on Full\\(" + logAddress(cluster, 2) + ".*for keyspace " + KEYSPACE).getResult())
                .describedAs("the excluded replica must not have been chosen as a source for %s", KEYSPACE)
                .isEmpty();
            assertThat(joining.logs().grep("exists on .*for keyspace " + KEYSPACE).getResult())
                .describedAs("some other replica must have been chosen, or the assertion above is vacuous")
                .isNotEmpty();

            assertThat(joining.coordinator()
                              .execute(format("SELECT pk FROM %s.%s", KEYSPACE, TABLE), ConsistencyLevel.QUORUM).length)
                .describedAs("the joining node should have streamed the whole dataset")
                .isEqualTo(ROWS);
            assertThat(joining.coordinator()
                              .execute(format("SELECT pk FROM %s.%s", OTHER_KEYSPACE, TABLE), ConsistencyLevel.QUORUM).length)
                .describedAs("the unexcluded keyspace should have streamed normally")
                .isEqualTo(ROWS);

            assertThat(isExcluded(cluster, KEYSPACE, 2))
                .describedAs("a completed stream must not have retired the exclusion")
                .isTrue();
        }
    }

    @Test
    public void decommissionIsRefusedWhileTheLeavingNodeIsExcluded() throws Throwable
    {
        try (Cluster cluster = startFullCluster())
        {
            excludeWholeRing(cluster, KEYSPACE, NODES + 1);

            cluster.get(NODES + 1).nodetoolResult("decommission", "--force")
                   .asserts()
                   .failure()
                   .errorContains("excluded for range");

            clearWholeRing(cluster, KEYSPACE, NODES + 1);

            cluster.get(NODES + 1).nodetoolResult("decommission", "--force").asserts().success();
        }
    }

    @Test
    public void removenodeCannotCompleteWhileEverySurvivorIsExcluded() throws Throwable
    {
        try (Cluster cluster = startFullCluster())
        {
            String victim = nodeIdUuid(cluster, NODES + 1);
            cluster.get(NODES + 1).shutdown().get();
            excludeWholeRing(cluster, KEYSPACE, 1, 2, 3);

            cluster.get(1).nodetoolResult("removenode", victim, "--force")
                   .asserts()
                   .failure()
                   .errorContains("every participant is excluded for that range");

            awaitLog(cluster, NODES, "every participant is excluded for that range");
        }
    }

    @Test
    public void moveIsRefusedWhileParticipantsAreExcluded() throws Throwable
    {
        try (Cluster cluster = startFullCluster())
        {
            excludeWholeRing(cluster, KEYSPACE, 1, 2, 3, 4);

            cluster.get(2).nodetoolResult("move", "2305843009213693949")
                   .asserts()
                   .failure();
            awaitLog(cluster, 2, "every participant is excluded for that range");
        }
    }

    private Cluster startCluster() throws IOException
    {
        return startCluster(NODES);
    }

    private Cluster startFullCluster() throws IOException
    {
        return startCluster(NODES + 1);
    }

    private Cluster startCluster(int running) throws IOException
    {
        int slots = NODES + 1;
        Cluster cluster = builder().withNodes(running)
                                   .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(slots, 1))
                                   .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(slots, "dc0", "rack0"))
                                   .withConfig(config -> config.with(NETWORK, GOSSIP).set("num_tokens", 1))
                                   .start();

        for (String keyspace : new String[]{ KEYSPACE, OTHER_KEYSPACE })
        {
            cluster.schemaChange(format("CREATE KEYSPACE %s WITH replication = " +
                                        "{'class':'SimpleStrategy','replication_factor':%d} AND replication_type='tracked'",
                                        keyspace, RF));
            cluster.schemaChange(format("CREATE TABLE %s.%s (pk int PRIMARY KEY, v int)", keyspace, TABLE));
        }

        for (int n = 1; n <= running; n++)
            ClusterUtils.awaitRingHealthy(cluster.get(n));

        for (int i = 0; i < ROWS; i++)
            for (String keyspace : new String[]{ KEYSPACE, OTHER_KEYSPACE })
                cluster.coordinator(1).execute(format("INSERT INTO %s.%s (pk, v) VALUES (?, ?)", keyspace, TABLE),
                                               ConsistencyLevel.QUORUM, i, i);

        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
        return cluster;
    }

    private IInvokableInstance startWithoutJoining(Cluster cluster)
    {
        IInstanceConfig config = cluster.newInstanceConfig().set("auto_bootstrap", true);
        IInvokableInstance joining = cluster.bootstrap(config);
        withProperty(JOIN_RING, false, () -> joining.startup(cluster));
        return joining;
    }

    private static String nodeIdUuid(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(() -> ClusterMetadata.current().myNodeId().toUUID().toString());
    }

    private static String logAddress(Cluster cluster, int node)
    {
        InetSocketAddress address = cluster.get(node).broadcastAddress();
        return '/' + address.getAddress().getHostAddress() + ':' + address.getPort();
    }
}
