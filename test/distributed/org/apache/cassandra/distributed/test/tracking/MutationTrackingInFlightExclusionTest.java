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
import java.nio.ByteBuffer;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.distributed.action.GossipHelper.withProperty;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.excludeWholeRing;

public class MutationTrackingInFlightExclusionTest extends TestBaseImpl
{
    private static final String KEYSPACE = "in_flight_exclusions_ks";
    private static final String TABLE = "tbl";
    private static final int NODES = 3;
    private static final int RF = 3;
    private static final int ROWS = 400;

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
    public void inFlightStreamIsAbortedWhenItsSourceBecomesExcluded() throws Throwable
    {
        try (Cluster cluster = startThrottledCluster())
        {
            IInvokableInstance joining = startWithoutJoining(cluster);
            Thread join = new Thread(() -> joining.nodetool("join"), "join");
            join.setDaemon(true);
            join.start();

            awaitLog(joining, "Starting streaming to");
            excludeWholeRing(cluster, KEYSPACE, 1, 2, 3);

            awaitLog(joining, "Aborting session with .*is excluded for ranges .* of " + KEYSPACE);

            join.join(SECONDS.toMillis(90));
        }
    }

    private Cluster startThrottledCluster() throws IOException
    {
        int slots = NODES + 1;
        Cluster cluster = builder().withNodes(NODES)
                                   .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(slots, 1))
                                   .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(slots, "dc0", "rack0"))
                                   .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                               .set("num_tokens", 1)
                                                               .set("stream_throughput_outbound", "32KiB/s")
                                                               .set("entire_sstable_stream_throughput_outbound", "32KiB/s"))
                                   .start();

        cluster.schemaChange(format("CREATE KEYSPACE %s WITH replication = " +
                                    "{'class':'SimpleStrategy','replication_factor':%d} AND replication_type='tracked'",
                                    KEYSPACE, RF));
        cluster.schemaChange(format("CREATE TABLE %s.%s (pk int PRIMARY KEY, payload blob)", KEYSPACE, TABLE));

        for (int n = 1; n <= NODES; n++)
            ClusterUtils.awaitRingHealthy(cluster.get(n));

        Random random = new Random(0);
        for (int i = 0; i < ROWS; i++)
        {
            byte[] payload = new byte[8 * 1024];
            random.nextBytes(payload);
            cluster.coordinator(1).execute(format("INSERT INTO %s.%s (pk, payload) VALUES (?, ?)", KEYSPACE, TABLE),
                                           ConsistencyLevel.QUORUM, i, ByteBuffer.wrap(payload));
        }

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

    private static void awaitLog(IInvokableInstance instance, String message) throws InterruptedException
    {
        long deadline = System.nanoTime() + SECONDS.toNanos(90);
        while (System.nanoTime() < deadline)
        {
            if (!instance.logs().grep(message).getResult().isEmpty())
                return;
            Thread.sleep(200);
        }
        throw new AssertionError("timed out waiting for the joining node to log: " + message);
    }

}
