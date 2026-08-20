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

package org.apache.cassandra.tcm.transformations;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.replication.MutationJournal;
import org.apache.cassandra.replication.MutationTrackingShards.ShardKey;
import org.apache.cassandra.replication.MutationTrackingShards.ShardValue;
import org.apache.cassandra.replication.Participants;
import org.apache.cassandra.replication.ShardState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.MultiStepOperation;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.sequences.BootstrapAndJoin;

import static org.apache.cassandra.cql3.CQLTester.schemaChange;
import static org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper.commit;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class AlterRangeExclusionsTest
{
    private static final AtomicInteger counter = new AtomicInteger();

    private static Location local;
    private static NodeId node1;
    private static NodeId node2;
    private static String ks;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        CassandraRelevantProperties.PARTITIONER.setString(Murmur3Partitioner.class.getName());
        ServerTestUtils.daemonInitialization();
        ServerTestUtils.prepareServer();
        MutationJournal.start();

        ClusterMetadata metadata = ClusterMetadata.current();
        local = metadata.directory.location(metadata.myNodeId());
        node1 = metadata.myNodeId();
        long[] tokens = { -6_000_000_000_000_000_000L, -2_000_000_000_000_000_000L, 2_000_000_000_000_000_000L, 6_000_000_000_000_000_000L };
        for (int i = 0; i < tokens.length; i++)
            ClusterMetadataTestHelper.addEndpoint(InetAddressAndPort.getByName("127.0.0." + (i + 2)), token(tokens[i]), local);
        node2 = ClusterMetadata.current().directory.peerId(InetAddressAndPort.getByName("127.0.0.2"));
    }

    @After
    public void tearDown() throws Exception
    {
        for (MultiStepOperation.SequenceKey key : ClusterMetadata.current().inProgressSequences.keys())
            if (key instanceof NodeId)
                commit(new CancelInProgressSequence((NodeId) key));
        if (ks != null && ClusterMetadata.current().schema.getKeyspaceMetadata(ks) != null)
            schemaChange("DROP KEYSPACE " + ks);
        ks = null;
    }

    private static Token token(long t)
    {
        return new Murmur3Partitioner.LongToken(t);
    }

    private static Range<Token> range(long left, long right)
    {
        return new Range<>(token(left), token(right));
    }

    private static ClusterMetadata startJoin() throws Exception
    {
        ks = "ks_alter_excl_" + counter.incrementAndGet();
        schemaChange("CREATE KEYSPACE " + ks + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '3'} AND replication_type = 'tracked'");

        NodeId joining = ClusterMetadataTestHelper.register(InetAddressAndPort.getByName("127.0.1." + counter.incrementAndGet()), local.datacenter, local.rack);
        commit(new PrepareJoin(joining, ImmutableSet.of(token(counter.incrementAndGet() * 1_000_000_000_000_000L)),
                               ClusterMetadataService.instance().placementProvider(), true, false));
        BootstrapAndJoin plan = (BootstrapAndJoin) ClusterMetadata.current().inProgressSequences.get(joining);
        return commit(plan.startJoin);
    }

    private static Map.Entry<ShardKey, ShardValue> findNonWrappingSealingShard(ClusterMetadata metadata)
    {
        Map<ShardKey, ShardValue> shards = metadata.mutationTrackingShards.keyspaces.get(ks);
        assertNotNull(shards);
        for (Map.Entry<ShardKey, ShardValue> entry : shards.entrySet())
        {
            if (entry.getValue().state == ShardState.SEALING && !entry.getKey().range.isWrapAround())
                return entry;
        }
        throw new AssertionError("No non-wrapping SEALING shard found in " + shards);
    }

    @Test
    public void addRecordsExclusionForRegisteredNode()
    {
        String keyspace = "ks_add_excl";
        Range<Token> r = range(-100, 100);
        ClusterMetadata base = ClusterMetadata.current();

        Transformation.Result result = AlterRangeExclusions.add(node1, keyspace, Collections.singletonList(r)).execute(base);
        assertTrue(result.isSuccess());
        assertTrue(result.success().metadata.rangeExclusions.isExcluded(node1, keyspace, r));
        assertFalse(result.success().metadata.rangeExclusions.isExcluded(node2, keyspace, r));
    }

    @Test
    public void addRejectsUnknownNode()
    {
        Range<Token> r = range(-100, 100);
        ClusterMetadata base = ClusterMetadata.current();
        NodeId unknown = new NodeId(999);

        Transformation.Result result = AlterRangeExclusions.add(unknown, "ks_unknown", Collections.singletonList(r)).execute(base);
        assertFalse(result.isSuccess());
        assertTrue(result.rejected().reason, result.rejected().reason.contains("Unknown node"));
    }

    @Test
    public void addAndClearNoOpLeaveRangeExclusionsUnchanged()
    {
        String keyspace = "ks_noop";
        Range<Token> r = range(-100, 100);
        ClusterMetadata base = ClusterMetadata.current();

        Transformation.Result noopClear = AlterRangeExclusions.clear(node1, keyspace, Collections.singletonList(r)).execute(base);
        assertTrue(noopClear.isSuccess());
        assertSame(base.rangeExclusions, noopClear.success().metadata.rangeExclusions);

        ClusterMetadata withExcl = AlterRangeExclusions.add(node1, keyspace, Collections.singletonList(r)).execute(base).success().metadata;
        Transformation.Result noopAdd = AlterRangeExclusions.add(node1, keyspace, Collections.singletonList(r)).execute(withExcl);
        assertTrue(noopAdd.isSuccess());
        assertSame(withExcl.rangeExclusions, noopAdd.success().metadata.rangeExclusions);
    }

    @Test
    public void clearRejectsWhenIntersectingShardIsSealing() throws Exception
    {
        ClusterMetadata metadata = startJoin();
        Map.Entry<ShardKey, ShardValue> sealing = findNonWrappingSealingShard(metadata);
        ShardKey key = sealing.getKey();
        NodeId participant = new NodeId(sealing.getValue().participants.asSet().iterator().next());

        Map<ShardKey, ShardValue> allShards = metadata.mutationTrackingShards.keyspaces.get(ks);
        Range<Token> disjoint = null;
        for (Map.Entry<ShardKey, ShardValue> entry : allShards.entrySet())
        {
            if (entry.getValue().state == ShardState.ACTIVE)
            {
                boolean intersectsSealing = allShards.entrySet().stream()
                    .filter(e -> e.getValue().state == ShardState.SEALING)
                    .anyMatch(e -> e.getKey().range.intersects(entry.getKey().range));
                if (!intersectsSealing)
                {
                    disjoint = entry.getKey().range;
                    break;
                }
            }
        }
        assertNotNull("Expected an ACTIVE range disjoint from SEALING shards", disjoint);

        ClusterMetadata excluded = AlterRangeExclusions.add(participant, ks, List.of(key.range, disjoint))
                                                       .execute(metadata).success().metadata;

        Transformation.Result rejected = AlterRangeExclusions.clear(participant, ks, Collections.singletonList(key.range)).execute(excluded);
        assertFalse("clear should be rejected when an intersecting shard is SEALING", rejected.isSuccess());
        assertTrue(rejected.rejected().reason, rejected.rejected().reason.contains("SEALING"));

        Transformation.Result allowed = AlterRangeExclusions.clear(participant, ks, Collections.singletonList(disjoint)).execute(excluded);
        assertTrue("clear on a disjoint range should succeed", allowed.isSuccess());
        assertFalse(allowed.success().metadata.rangeExclusions.isExcluded(participant, ks, disjoint));
    }

    @Test
    public void clearRemovesNodeFromSealedShardExcludedWhenRangeCleared() throws Exception
    {
        ClusterMetadata metadata = startJoin();
        Map.Entry<ShardKey, ShardValue> sealing = findNonWrappingSealingShard(metadata);
        ShardKey key = sealing.getKey();
        Iterator<Integer> it = sealing.getValue().participants.asSet().iterator();
        NodeId p1 = new NodeId(it.next());
        NodeId p2 = new NodeId(it.next());

        ClusterMetadata excluded = AlterRangeExclusions.add(p1, ks, Collections.singletonList(key.range)).execute(metadata).success().metadata;
        excluded = AlterRangeExclusions.add(p2, ks, Collections.singletonList(key.range)).execute(excluded).success().metadata;

        Participants both = new Participants(List.of(p1.id(), p2.id()));
        ClusterMetadata sealed = new MarkShardsSealed(ImmutableMap.of(ks, ImmutableSet.of(key)),
                                                      ImmutableMap.of(ks, ImmutableMap.of(key, both)))
                                 .execute(excluded).success().metadata;
        assertEquals(both, sealed.mutationTrackingShards.keyspaces.get(ks).get(key).excluded);

        Transformation.Result result = AlterRangeExclusions.clear(p1, ks, Collections.singletonList(key.range)).execute(sealed);
        assertTrue(result.isSuccess());

        ClusterMetadata after = result.success().metadata;
        assertFalse(after.rangeExclusions.isExcluded(p1, ks, key.range));
        assertEquals(new Participants(List.of(p2.id())), after.mutationTrackingShards.keyspaces.get(ks).get(key).excluded);
    }

    @Test
    public void clearKeepsShardExcludedWhenPartialExclusionRemains() throws Exception
    {
        ClusterMetadata metadata = startJoin();
        Map.Entry<ShardKey, ShardValue> sealing = findNonWrappingSealingShard(metadata);
        ShardKey key = sealing.getKey();
        NodeId p1 = new NodeId(sealing.getValue().participants.asSet().iterator().next());

        long left = ((Murmur3Partitioner.LongToken) key.range.left).getLongValue();
        long right = ((Murmur3Partitioner.LongToken) key.range.right).getLongValue();
        long mid = left + (right - left) / 2;
        Range<Token> leftHalf = range(left, mid);

        ClusterMetadata excluded = AlterRangeExclusions.add(p1, ks, Collections.singletonList(key.range)).execute(metadata).success().metadata;
        Participants p1Only = new Participants(List.of(p1.id()));
        ClusterMetadata sealed = new MarkShardsSealed(ImmutableMap.of(ks, ImmutableSet.of(key)),
                                                      ImmutableMap.of(ks, ImmutableMap.of(key, p1Only)))
                                 .execute(excluded).success().metadata;

        Transformation.Result result = AlterRangeExclusions.clear(p1, ks, Collections.singletonList(leftHalf)).execute(sealed);
        assertTrue(result.isSuccess());

        ClusterMetadata after = result.success().metadata;
        assertTrue(after.rangeExclusions.isExcluded(p1, ks, key.range));
        assertEquals(p1Only, after.mutationTrackingShards.keyspaces.get(ks).get(key).excluded);
    }

    @Test
    public void markShardsSealedRejectsExcludedParticipantNotInRangeExclusions() throws Exception
    {
        ClusterMetadata metadata = startJoin();
        Map.Entry<ShardKey, ShardValue> sealing = findNonWrappingSealingShard(metadata);
        ShardKey key = sealing.getKey();
        NodeId p1 = new NodeId(sealing.getValue().participants.asSet().iterator().next());

        MarkShardsSealed mark = new MarkShardsSealed(ImmutableMap.of(ks, ImmutableSet.of(key)),
                                                     ImmutableMap.of(ks, ImmutableMap.of(key, new Participants(List.of(p1.id())))));
        Transformation.Result result = mark.execute(metadata);
        assertFalse("MarkShardsSealed should be rejected when excluded participant is not in rangeExclusions", result.isSuccess());
    }

    @Test
    public void serializationRoundTrip() throws Exception
    {
        List<Range<Token>> ranges = List.of(range(-100, 0), range(0, 100));
        for (AlterRangeExclusions transformation : List.of(AlterRangeExclusions.add(node1, "ks_ser", ranges),
                                                           AlterRangeExclusions.clear(node2, "ks_ser", ranges)))
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                AlterRangeExclusions.serializer.serialize(transformation, out, NodeVersion.CURRENT_METADATA_VERSION);
                assertEquals(AlterRangeExclusions.serializer.serializedSize(transformation, NodeVersion.CURRENT_METADATA_VERSION), out.getLength());
                try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
                {
                    AlterRangeExclusions deserialized = AlterRangeExclusions.serializer.deserialize(in, NodeVersion.CURRENT_METADATA_VERSION);
                    assertEquals(transformation.operation, deserialized.operation);
                    assertEquals(transformation.node, deserialized.node);
                    assertEquals(transformation.keyspace, deserialized.keyspace);
                    assertEquals(transformation.ranges, deserialized.ranges);
                    assertEquals(0, in.available());
                }
            }
        }
    }
}
