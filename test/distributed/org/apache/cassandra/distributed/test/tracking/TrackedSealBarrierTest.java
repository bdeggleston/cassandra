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

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.replication.MutationTrackingService;
import org.apache.cassandra.replication.Shard;
import org.apache.cassandra.replication.Version;

import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.distributed.action.GossipHelper.withProperty;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

public class TrackedSealBarrierTest extends TestBaseImpl
{
    private static final String KEYSPACE = "seal_barrier_ks";
    private static final String TABLE = "tbl";
    private static final int NODES = 3;
    private static final int RF = 3;
    private static final int ROWS = 100;

    private static final int UNREACHED = 2;

    @BeforeClass
    public static void setupClusterSafeVersion()
    {
        CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.setInt(Version.V2.version());
    }

    @AfterClass
    public static void tearDownClusterSafeVersion()
    {
        CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.reset();
    }

    @Test
    public void noParticipantSealsWhileAnotherWasNeverMarkedSealing() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            int[] before = sealedShardCounts(cluster);

            cluster.filters().verbs(Verb.MT_AWAIT_EPOCH_REQ.id).to(UNREACHED).drop();

            IInvokableInstance joining = startWithoutJoining(cluster);
            Thread join = new Thread(() -> joining.nodetool("join"), "join");
            join.setDaemon(true);
            join.start();

            awaitFailedBarrier(cluster);

            assertThat(sealedShardCounts(cluster))
                .describedAs("no participant may seal while another was never marked SEALING")
                .isEqualTo(before);

            join.join(MINUTES.toMillis(1));
        }
    }

    @Test
    public void sealCompletesWhenEveryParticipantIsReached() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            int[] before = sealedShardCounts(cluster);

            IInvokableInstance joining = startWithoutJoining(cluster);
            joining.nodetoolResult("join").asserts().success();
            ClusterUtils.awaitRingJoin(cluster.get(1), joining);

            int[] after = sealedShardCounts(cluster);
            assertThat(totalOf(after))
                .describedAs("a completed join should have sealed shards it obsoleted; before=%s after=%s",
                             totalOf(before), totalOf(after))
                .isGreaterThan(totalOf(before));
        }
    }

    private static int[] sealedShardCounts(Cluster cluster)
    {
        int[] counts = new int[NODES];
        for (int n = 1; n <= NODES; n++)
        {
            counts[n - 1] = cluster.get(n).callOnInstance(() -> {
                int sealed = 0;
                for (Shard shard : MutationTrackingService.instance().getShards())
                    if (shard.keyspace.equals(KEYSPACE) && shard.isSealed())
                        sealed++;
                return sealed;
            });
        }
        return counts;
    }

    private static int totalOf(int[] counts)
    {
        int total = 0;
        for (int count : counts)
            total += count;
        return total;
    }

    private static void awaitFailedBarrier(Cluster cluster) throws InterruptedException
    {
        long deadline = System.nanoTime() + MINUTES.toNanos(2);
        while (System.nanoTime() < deadline)
        {
            if (anyNodeLogged(cluster, "Exceeded maximum retries awaiting epoch"))
                return;
            Thread.sleep(200);
        }
        throw new AssertionError("timed out waiting for the barrier to refuse the seal");
    }

    private static boolean anyNodeLogged(Cluster cluster, String message)
    {
        for (int n = 1; n <= cluster.size(); n++)
        {
            if (!cluster.get(n).logs().grep(message).getResult().isEmpty())
                return true;
        }
        return false;
    }

    private Cluster startCluster() throws IOException
    {
        int slots = NODES + 1;
        Cluster cluster = builder().withNodes(NODES)
                                   .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(slots, 1))
                                   .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(slots, "dc0", "rack0"))
                                   .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                     .set("num_tokens", 1)
                                                                     .set("shard_sealing_timeout", "2000ms"))
                                   .start();

        cluster.schemaChange(format("CREATE KEYSPACE %s WITH replication = " +
                                    "{'class':'SimpleStrategy','replication_factor':%d} AND replication_type='tracked'",
                                    KEYSPACE, RF));
        cluster.schemaChange(format("CREATE TABLE %s.%s (pk int PRIMARY KEY, v int)", KEYSPACE, TABLE));

        for (int n = 1; n <= NODES; n++)
            ClusterUtils.awaitRingHealthy(cluster.get(n));

        for (int i = 0; i < ROWS; i++)
            cluster.coordinator(1).execute(format("INSERT INTO %s.%s (pk, v) VALUES (?, ?)", KEYSPACE, TABLE),
                                           ConsistencyLevel.QUORUM, i, i);

        cluster.forEach(node -> node.flush(KEYSPACE));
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
}
