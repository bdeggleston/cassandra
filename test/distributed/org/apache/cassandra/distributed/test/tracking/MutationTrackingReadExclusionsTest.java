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
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AlterRangeExclusions;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.assertNoExclusions;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.nodeIdOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class MutationTrackingReadExclusionsTest extends TestBaseImpl
{
    private static final int REPLICAS = 3;
    private static final String KEYSPACE = "read_exclusions_ks";
    private static final int KEY = 1;

    private static Cluster cluster;

    @BeforeClass
    public static void setup() throws IOException
    {
        org.apache.cassandra.config.CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.setInt(org.apache.cassandra.replication.Version.V2.version());
        cluster = Cluster.build()
                         .withNodes(REPLICAS)
                         .withConfig(cfg -> cfg.with(NETWORK, GOSSIP).set("hinted_handoff_enabled", false))
                         .start();

        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE +
                             " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}" +
                             " AND replication_type = 'tracked'");
        cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (k int PRIMARY KEY, v int)");

        cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".tbl (k, v) VALUES (" + KEY + ", 1)",
                                       ConsistencyLevel.ALL);

        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
    }

    @AfterClass
    public static void teardown()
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

    @Test
    public void everyReplicaIsContactedWithoutExclusions()
    {
        assertRows(read(1, ConsistencyLevel.ALL), row(KEY, 1));
    }

    @Test
    public void excludedReplicaIsDroppedFromTheReadPlan()
    {
        exclude(2, Scope.COVERING);

        assertThatThrownBy(() -> read(1, ConsistencyLevel.ALL))
            .describedAs("a read at ALL cannot be satisfied once a replica is excluded")
            .hasMessageContaining("Cannot achieve consistency level");

        assertRows(read(1, ConsistencyLevel.QUORUM), row(KEY, 1));
    }

    @Test
    public void exclusionIsScopedToItsRange()
    {
        exclude(2, Scope.NOT_COVERING);

        assertRows(read(1, ConsistencyLevel.ALL), row(KEY, 1));
    }

    @Test
    public void readFailsWhenTooFewNonExcludedReplicasRemain()
    {
        exclude(2, Scope.COVERING);
        exclude(3, Scope.COVERING);

        assertThatThrownBy(() -> read(1, ConsistencyLevel.QUORUM))
            .describedAs("one remaining replica cannot satisfy a quorum")
            .hasMessageContaining("Cannot achieve consistency level");
    }

    @Test
    public void anExcludedNodeStillCoordinatesFromItsPeers()
    {
        exclude(2, Scope.COVERING);

        assertRows(read(2, ConsistencyLevel.ONE), row(KEY, 1));
    }

    @Test
    public void aLaggingReplicaCatchesUpPastItsClearedExclusion()
    {
        exclude(3, Scope.COVERING);

        cluster.filters().inbound()
               .verbs(Verb.TCM_REPLICATION.id, Verb.GOSSIP_DIGEST_SYN.id, Verb.GOSSIP_DIGEST_ACK.id, Verb.GOSSIP_DIGEST_ACK2.id)
               .to(3).drop();
        AtomicInteger fetches = new AtomicInteger();
        cluster.filters().outbound()
               .verbs(Verb.TCM_FETCH_PEER_LOG_REQ.id, Verb.TCM_FETCH_CMS_LOG_REQ.id)
               .from(3)
               .messagesMatching((from, to, message) -> {
                   fetches.incrementAndGet();
                   return false;
               }).drop();
        try
        {
            long cleared = clear(3, Scope.COVERING);

            assertThat(epochOf(3)).describedAs("the replica must not have seen the clear yet").isLessThan(cleared);
            assertThat(isLocallyExcluded(3)).describedAs("so it still holds itself excluded").isTrue();

            assertRows(read(1, ConsistencyLevel.ALL), row(KEY, 1));

            assertThat(fetches.get()).describedAs("the replica must have fetched the log to serve the read").isPositive();
            assertThat(epochOf(3)).isGreaterThanOrEqualTo(cleared);
            assertThat(isLocallyExcluded(3)).isFalse();
        }
        finally
        {
            cluster.filters().reset();
        }
    }

    private static Object[][] read(int coordinator, ConsistencyLevel cl)
    {
        return cluster.coordinator(coordinator).execute("SELECT k, v FROM " + KEYSPACE + ".tbl WHERE k = " + KEY, cl);
    }

    private enum Scope { COVERING, NOT_COVERING }

    private static void exclude(int node, Scope scope)
    {
        int nodeId = nodeIdOf(cluster, node);
        boolean covering = scope == Scope.COVERING;
        cluster.get(1).runOnInstance(() -> {
            ClusterMetadataService.instance()
                                  .commit(AlterRangeExclusions.add(new NodeId(nodeId), KEYSPACE,
                                                                   Collections.singletonList(range(covering))));
        });
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
    }

    private static long clear(int node, Scope scope)
    {
        int nodeId = nodeIdOf(cluster, node);
        boolean covering = scope == Scope.COVERING;
        return cluster.get(1).callOnInstance(() -> {
            return ClusterMetadataService.instance()
                                         .commit(AlterRangeExclusions.clear(new NodeId(nodeId), KEYSPACE,
                                                                            Collections.singletonList(range(covering))))
                                         .epoch.getEpoch();
        });
    }

    private static long epochOf(int node)
    {
        return cluster.get(node).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
    }

    private static boolean isLocallyExcluded(int node)
    {
        return cluster.get(node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            return metadata.rangeExclusions.isExcluded(metadata.myNodeId(), KEYSPACE, range(true));
        });
    }

    @After
    public void clearExclusions()
    {
        for (int node = 2; node <= REPLICAS; node++)
        {
            int nodeId = nodeIdOf(cluster, node);
            cluster.get(1).runOnInstance(() -> {
                NodeId id = new NodeId(nodeId);
                for (boolean covering : new boolean[]{ true, false })
                    ClusterMetadataService.instance()
                                          .commit(AlterRangeExclusions.clear(id, KEYSPACE,
                                                                             Collections.singletonList(range(covering))));
            });
        }
        assertNoExclusions(cluster);
    }

    private static Range<Token> range(boolean covering)
    {
        Token min = Murmur3Partitioner.instance.getMinimumToken();
        Token key = Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes(KEY));
        return covering ? new Range<>(min, key) : new Range<>(key, min);
    }
}
