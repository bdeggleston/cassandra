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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.RuntimeType;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.replication.ForwardedWrite;
import org.apache.cassandra.replication.Version;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AlterRangeExclusions;
import org.apache.cassandra.utils.ByteBufferUtil;

import static net.bytebuddy.matcher.ElementMatchers.named;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.assertNoExclusions;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.nodeIdOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tracked counter writes where the coordinator may not be a replica, and where a replica is excluded for the range.
 * <p>
 * With 6 nodes at RF=3 a coordinator may or may not be a replica, so both leader paths run: leading locally, and
 * forwarding to a replica leader.
 * <p>
 * For a keyspace with witnesses, see {@link TrackedCounterWitnessForwardingTest}.
 */
public class TrackedCounterForwardingTest extends TestBaseImpl
{
    private static final int NODES = 6;
    private static final String KEYSPACE = "k";
    private static final String TABLE = "counters";
    private static final int EXCLUDED_PK = 7;
    private static final int[] PKS = { 100, 200, 300, 400, 500, 600, EXCLUDED_PK };

    private static Cluster cluster;

    @BeforeClass
    public static void setup() throws IOException
    {
        CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.setInt(Version.V2.version());
        cluster = Cluster.build(NODES)
                         .withConfig(c -> c.with(GOSSIP, NATIVE_PROTOCOL))
                         .withInstanceInitializer(ForwardHook::install)
                         .start();

        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = " +
                             "{'class': 'SimpleStrategy', 'replication_factor': 3} AND replication_type='tracked'");
        cluster.schemaChange("CREATE TABLE " + KEYSPACE + '.' + TABLE + " (pk int PRIMARY KEY, count counter)");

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
            CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.reset();
        }
    }

    @After
    public void reset()
    {
        for (int node = 1; node <= NODES; node++)
        {
            int nodeId = nodeIdOf(cluster, node);
            cluster.get(1).runOnInstance(() -> {
                NodeId id = new NodeId(nodeId);
                for (int pk : PKS)
                    for (boolean covering : new boolean[]{ true, false })
                        ClusterMetadataService.instance()
                                              .commit(AlterRangeExclusions.clear(id, KEYSPACE,
                                                                                 Collections.singletonList(range(pk, covering))));
            });
        }
        assertNoExclusions(cluster);

        cluster.coordinator(1).execute("TRUNCATE " + KEYSPACE + '.' + TABLE, ConsistencyLevel.ALL);
    }

    @Test
    public void testForwardedTrackedCounterWrites()
    {
        ConsistencyLevel cl = ConsistencyLevel.QUORUM;

        for (int coordinatorNode = 1; coordinatorNode <= NODES; coordinatorNode++)
        {
            ICoordinator coordinator = cluster.coordinator(coordinatorNode);
            int pk = coordinatorNode * 100;

            coordinator.execute("UPDATE " + KEYSPACE + '.' + TABLE + " SET count = count + 5 WHERE pk = ?", cl, pk);
            assertRows(coordinator.execute("SELECT count FROM " + KEYSPACE + '.' + TABLE + " WHERE pk = ?", cl, pk), row(5L));

            coordinator.execute("UPDATE " + KEYSPACE + '.' + TABLE + " SET count = count + 3 WHERE pk = ?", cl, pk);
            assertRows(coordinator.execute("SELECT count FROM " + KEYSPACE + '.' + TABLE + " WHERE pk = ?", cl, pk), row(8L));
        }

        for (int node = 1; node <= NODES; node++)
        {
            ICoordinator coordinator = cluster.coordinator(node);
            for (int pk = 100; pk <= 600; pk += 100)
            {
                assertRows(coordinator.execute("SELECT count FROM " + KEYSPACE + '.' + TABLE + " WHERE pk = ?", ConsistencyLevel.ONE, pk),
                           row(8L));
            }
        }
    }

    @Test
    public void counterUpdatesSucceedWithoutExclusions()
    {
        for (int node = 1; node <= NODES; node++)
            increment(node, 1);

        assertRows(read(1), row((long) NODES));
    }

    @Test
    public void counterUpdatesSucceedWithSomeReplicasExcluded()
    {
        int[] replicas = replicasOf(EXCLUDED_PK);
        assertThat(replicas.length).describedAs("expected RF=3 replicas for the key").isEqualTo(3);

        for (int i = 1; i < replicas.length; i++)
            exclude(replicas[i], EXCLUDED_PK, Scope.COVERING);

        for (int node = 1; node <= NODES; node++)
            increment(node, 1);

        assertRows(read(replicas[0]), row((long) NODES));
    }

    private static int[] replicasOf(int pk)
    {
        int[] nodeIds = cluster.get(1).callOnInstance(() -> {
            ClusterMetadata cm = ClusterMetadata.current();
            Token token = Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes(pk));
            KeyspaceMetadata ksm = cm.schema.getKeyspaces().getNullable(KEYSPACE);
            EndpointsForToken replicas = cm.placements.get(ksm.params.replication).reads.forToken(token).get();

            int[] ids = new int[replicas.size()];
            int i = 0;
            for (Replica replica : replicas)
                ids[i++] = cm.directory.peerId(replica.endpoint()).id();
            return ids;
        });

        int[] ordinals = new int[nodeIds.length];
        for (int i = 0; i < nodeIds.length; i++)
            ordinals[i] = ordinalOf(nodeIds[i]);
        return ordinals;
    }

    private static int ordinalOf(int nodeId)
    {
        for (int node = 1; node <= NODES; node++)
            if (nodeIdOf(cluster, node) == nodeId)
                return node;
        throw new AssertionError("no node in the cluster has NodeId " + nodeId);
    }

    @Test
    public void counterUpdateFailsWhenEveryReplicaIsExcluded()
    {
        for (int node = 1; node <= NODES; node++)
            exclude(node, EXCLUDED_PK, Scope.COVERING);

        for (int node = 1; node <= NODES; node++)
        {
            int coordinator = node;
            assertThatThrownBy(() -> increment(coordinator, 1))
                .describedAs("no replica may be chosen as counter leader from coordinator %d once all are excluded", coordinator)
                .hasMessageContaining("Cannot achieve consistency level");
        }
    }

    @Test
    public void exclusionIsScopedToItsRange()
    {
        for (int node = 1; node <= NODES; node++)
            exclude(node, EXCLUDED_PK, Scope.NOT_COVERING);

        for (int node = 1; node <= NODES; node++)
            increment(node, 1);

        assertRows(read(1), row((long) NODES));
    }

    @Test
    public void counterForwardingSurvivesConcurrentExclusionClear()
    {
        int[] replicas = replicasOf(EXCLUDED_PK);
        assertThat(replicas.length).describedAs("expected RF=3 replicas for the key").isEqualTo(3);

        int coordinator = replicas[0];
        exclude(replicas[1], EXCLUDED_PK, Scope.COVERING);

        int attempts = 20;
        cluster.get(coordinator).runOnInstance(() -> ForwardHook.firedCount.set(0));
        try
        {
            for (int i = 0; i < attempts; i++)
            {
                exclude(coordinator, EXCLUDED_PK, Scope.COVERING);
                cluster.get(coordinator).runOnInstance(() -> {
                    ForwardHook.clearPk = EXCLUDED_PK;
                    ForwardHook.clearKeyspace = KEYSPACE;
                });
                increment(coordinator, 1);
            }
        }
        finally
        {
            cluster.get(coordinator).runOnInstance(() -> ForwardHook.clearKeyspace = null);
        }

        int fired = cluster.get(coordinator).callOnInstance(() -> ForwardHook.firedCount.get());
        assertThat(fired).describedAs("expected ForwardHook to fire on every attempt").isEqualTo(attempts);
        assertRows(read(replicas[2]), row((long) attempts));
    }

    public static class ForwardHook
    {
        public static volatile String clearKeyspace;
        public static volatile int clearPk;
        public static final AtomicInteger firedCount = new AtomicInteger();

        public static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(ForwardedWrite.class)
                           .method(named("forward"))
                           .intercept(MethodDelegation.to(ForwardHook.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @RuntimeType
        @SuppressWarnings("unused")
        public static Object forward(@SuperCall Callable<Object> zuper) throws Exception
        {
            String ks = clearKeyspace;
            if (ks != null)
            {
                clearKeyspace = null;
                firedCount.incrementAndGet();
                ClusterMetadataService.instance()
                                      .commit(AlterRangeExclusions.clear(ClusterMetadata.current().myNodeId(), ks,
                                                                         Collections.singletonList(range(clearPk, true))));
            }
            return zuper.call();
        }
    }

    private static void increment(int coordinator, long delta)
    {
        cluster.coordinator(coordinator).execute("UPDATE " + KEYSPACE + '.' + TABLE + " SET count = count + ? WHERE pk = ?",
                                                 ConsistencyLevel.ONE, delta, EXCLUDED_PK);
    }

    private static Object[][] read(int coordinator)
    {
        return cluster.coordinator(coordinator).execute("SELECT count FROM " + KEYSPACE + '.' + TABLE + " WHERE pk = ?",
                                                       ConsistencyLevel.ONE, EXCLUDED_PK);
    }

    private enum Scope { COVERING, NOT_COVERING }

    private static void exclude(int node, int pk, Scope scope)
    {
        int nodeId = nodeIdOf(cluster, node);
        boolean covering = scope == Scope.COVERING;
        cluster.get(1).runOnInstance(() -> {
            ClusterMetadataService.instance()
                                  .commit(AlterRangeExclusions.add(new NodeId(nodeId), KEYSPACE,
                                                                   Collections.singletonList(range(pk, covering))));
        });
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
    }

    private static Range<Token> range(int pk, boolean covering)
    {
        Token min = Murmur3Partitioner.instance.getMinimumToken();
        Token key = Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes(pk));
        return covering ? new Range<>(min, key) : new Range<>(key, min);
    }
}
