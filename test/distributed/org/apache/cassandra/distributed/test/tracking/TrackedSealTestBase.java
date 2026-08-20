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

public abstract class TrackedSealTestBase extends TestBaseImpl
{
    protected static final String KEYSPACE = "partial_seal_ks";
    protected static final String TABLE = "tbl";
    protected static final int NODES = 3;
    protected static final int RF = 3;
    protected static final int ROWS = 100;

    protected static final int SILENT = 2;

    protected static final int RECONCILING = 3;

    protected static final int[] SEAL_VERBS = {
        Verb.MT_AWAIT_EPOCH_REQ.id, Verb.MT_DRAIN_REQ.id,
        Verb.MT_RECONCILE_CAPTURE_REQ.id, Verb.MT_RECONCILE_POLL_REQ.id
    };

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

    protected Cluster startCluster() throws IOException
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

    protected IInvokableInstance startWithoutJoining(Cluster cluster)
    {
        IInstanceConfig config = cluster.newInstanceConfig().set("auto_bootstrap", true);
        IInvokableInstance joining = cluster.bootstrap(config);
        withProperty(JOIN_RING, false, () -> joining.startup(cluster));
        return joining;
    }

    protected static void excludeWholeRing(Cluster cluster, int ordinal)
    {
        ExclusionTestHelper.excludeWholeRing(cluster, KEYSPACE, ordinal);
    }

    protected static int nodeIdOf(Cluster cluster, int ordinal)
    {
        return ExclusionTestHelper.nodeIdOf(cluster, ordinal);
    }

    protected static void silenceSealRpcsTo(Cluster cluster, int node)
    {
        for (int verb : SEAL_VERBS)
            cluster.filters().verbs(verb).to(node).drop();
    }

    protected static void setBackgroundReconciliation(Cluster cluster, int node, boolean enabled)
    {
        cluster.get(node).runOnInstance(() ->
            MutationTrackingService.instance().setMutationTrackingBackgroundReconciliationEnabled(enabled));
    }

    protected static int partialSealsExcluding(Cluster cluster, int nodeId)
    {
        int total = 0;
        for (int n = 1; n <= NODES; n++)
        {
            if (n == SILENT)
                continue;
            total += cluster.get(n).callOnInstance(() -> {
                int count = 0;
                for (Shard shard : MutationTrackingService.instance().getShards())
                    if (shard.keyspace.equals(KEYSPACE) && shard.isPartiallySealed()
                        && shard.excludedFromSeal().asSet().contains(nodeId))
                        count++;
                return count;
            });
        }
        return total;
    }

    protected static void awaitNoPartialSeals(Cluster cluster, int nodeId) throws InterruptedException
    {
        long deadline = System.nanoTime() + MINUTES.toNanos(2);
        while (true)
        {
            int outstanding = 0;
            for (int n = 1; n <= NODES; n++)
                outstanding += cluster.get(n).callOnInstance(() -> {
                    int count = 0;
                    for (Shard shard : MutationTrackingService.instance().getShards())
                        if (shard.keyspace.equals(KEYSPACE) && shard.excludedFromSeal().asSet().contains(nodeId))
                            count++;
                    return count;
                });
            if (outstanding == 0)
                return;
            if (System.nanoTime() >= deadline)
                throw new AssertionError(outstanding + " shard(s) still waiting on recovered node" + nodeId);
            Thread.sleep(500);
        }
    }

    protected static void awaitLog(Cluster cluster, String message) throws InterruptedException
    {
        ExclusionTestHelper.awaitLog(cluster, cluster.size(), message);
    }
}
