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

package org.apache.cassandra.replication;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.google.common.collect.ImmutableMap;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.NormalizedRanges;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.replication.RangeExclusions.NodeExclusions;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.serialization.Version;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class RangeExclusionsTest
{
    private static final String KS = "ks";
    private static final String OTHER_KS = "other_ks";
    private static final NodeId N1 = new NodeId(1);
    private static final NodeId N2 = new NodeId(2);
    private static final Epoch E1 = Epoch.create(1);
    private static final Epoch E2 = Epoch.create(2);

    @BeforeClass
    public static void setUp() throws Exception
    {
        // Range's metadata serializer resolves tokens via ClusterMetadata.current().partitioner, so the round trip
        // tests need a real server-side metadata instance rather than just client initialization.
        CassandraRelevantProperties.PARTITIONER.setString(Murmur3Partitioner.class.getName());
        ServerTestUtils.prepareServerNoRegister();
    }

    private static Token token(long t)
    {
        return new Murmur3Partitioner.LongToken(t);
    }

    private static Range<Token> range(long left, long right)
    {
        return new Range<>(token(left), token(right));
    }

    private static AbstractBounds<PartitionPosition> subRange(long left, long right)
    {
        return Range.makeRowRange(token(left), token(right));
    }

    private static AbstractBounds<PartitionPosition> singleToken(long t)
    {
        return new Bounds<>(token(t).minKeyBound(), token(t).minKeyBound());
    }

    private static RangeExclusions excluding(NodeId node, String keyspace, Range<Token>... ranges)
    {
        return RangeExclusions.EMPTY.with(E1, node, keyspace, Arrays.asList(ranges));
    }

    @Test
    public void newlyExcludedReportsAdditions()
    {
        List<RangeExclusions.NewlyExcluded> added =
            RangeExclusions.newlyExcluded(RangeExclusions.EMPTY, excluding(N1, KS, range(10, 20)));

        assertEquals(1, added.size());
        assertEquals(N1, added.get(0).node);
        assertEquals(KS, added.get(0).keyspace);
        assertEquals(Arrays.asList(range(10, 20)), new ArrayList<>(added.get(0).ranges));
    }

    @Test
    public void newlyExcludedReportsNothingWhenUnchanged()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));
        assertTrue(RangeExclusions.newlyExcluded(exclusions, exclusions).isEmpty());
    }

    @Test
    public void newlyExcludedReportsOnlyTheAddedPortion()
    {
        RangeExclusions prev = excluding(N1, KS, range(10, 20));
        RangeExclusions next = prev.with(E2, N1, KS, Arrays.asList(range(30, 40)));

        List<RangeExclusions.NewlyExcluded> added = RangeExclusions.newlyExcluded(prev, next);
        assertEquals(1, added.size());
        assertEquals(Arrays.asList(range(30, 40)), new ArrayList<>(added.get(0).ranges));
    }

    @Test
    public void newlyExcludedReportsNothingForClears()
    {
        RangeExclusions prev = excluding(N1, KS, range(10, 20));
        RangeExclusions next = prev.without(E2, N1, KS, Arrays.asList(range(10, 20)));
        assertTrue(RangeExclusions.newlyExcluded(prev, next).isEmpty());
    }

    @Test
    public void newlyExcludedIsScopedPerNodeAndKeyspace()
    {
        RangeExclusions prev = excluding(N1, KS, range(10, 20));
        RangeExclusions next = prev.with(E2, N2, KS, Arrays.asList(range(10, 20)))
                                   .with(E2, N1, OTHER_KS, Arrays.asList(range(50, 60)));

        List<RangeExclusions.NewlyExcluded> added = RangeExclusions.newlyExcluded(prev, next);
        assertEquals(2, added.size());
        for (RangeExclusions.NewlyExcluded entry : added)
            assertFalse(entry.node.equals(N1) && entry.keyspace.equals(KS));
    }

    @Test
    public void emptyReportsNothingExcluded()
    {
        RangeExclusions exclusions = RangeExclusions.EMPTY;
        assertTrue(exclusions.isEmpty());
        assertFalse(exclusions.isExcluded(N1));
        assertFalse(exclusions.isExcluded(N1, KS));
        assertFalse(exclusions.isExcluded(N1, KS, token(15)));
        assertFalse(exclusions.isExcluded(N1, KS, range(10, 20)));
        assertFalse(exclusions.isExcluded(N1, KS, subRange(10, 20)));
        assertTrue(exclusions.excludedRanges(N1, KS).isEmpty());
    }

    @Test
    public void addAndClearRoundTrip()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));
        assertFalse(exclusions.isEmpty());
        assertTrue(exclusions.isExcluded(N1, KS, token(15)));

        RangeExclusions cleared = exclusions.without(E2, N1, KS, Collections.singletonList(range(10, 20)));
        assertTrue("clearing the last range should leave no residue", cleared.isEmpty());
        assertFalse(cleared.isExcluded(N1));
        assertFalse(cleared.isExcluded(N1, KS, token(15)));
    }

    @Test
    public void tokenInsideExcludedRangeIsExcluded()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));
        assertFalse(exclusions.isExcluded(N1, KS, token(10)));
        assertTrue(exclusions.isExcluded(N1, KS, token(11)));
        assertTrue(exclusions.isExcluded(N1, KS, token(15)));
        assertTrue(exclusions.isExcluded(N1, KS, token(20)));
        assertFalse(exclusions.isExcluded(N1, KS, token(21)));
    }

    @Test
    public void excludedRangeSplitByLaterTopologyChangeStaysCovered()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));

        assertTrue("lower half of a split range should still be excluded",
                   exclusions.isExcluded(N1, KS, range(10, 15)));
        assertTrue("upper half of a split range should still be excluded",
                   exclusions.isExcluded(N1, KS, range(15, 20)));
        assertTrue(exclusions.isExcluded(N1, KS, token(12)));
        assertTrue(exclusions.isExcluded(N1, KS, token(18)));
    }

    @Test
    public void partiallyOverlappingRangeIsExcluded()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));
        assertTrue(exclusions.isExcluded(N1, KS, range(15, 25)));
        assertTrue(exclusions.isExcluded(N1, KS, range(5, 15)));
        assertTrue("a range containing the excluded range overlaps it",
                   exclusions.isExcluded(N1, KS, range(0, 30)));
    }

    @Test
    public void nonOverlappingRangeIsNotExcluded()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));
        assertFalse(exclusions.isExcluded(N1, KS, range(20, 30)));
        assertFalse(exclusions.isExcluded(N1, KS, range(0, 10)));
        assertFalse(exclusions.isExcluded(N1, KS, token(30)));
    }

    @Test
    public void subRangeBoundsAgreeWithTheEquivalentTokenRange()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));

        assertTrue(exclusions.isExcluded(N1, KS, subRange(10, 20)));
        assertTrue(exclusions.isExcluded(N1, KS, subRange(15, 25)));
        assertTrue(exclusions.isExcluded(N1, KS, subRange(0, 30)));
        assertFalse(exclusions.isExcluded(N1, KS, subRange(30, 40)));
    }

    @Test
    public void aBoundAbuttingAnExcludedRangeDoesNotOverlapIt()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));

        assertFalse("(20, 30] abuts (10, 20] without overlapping it",
                    exclusions.isExcluded(N1, KS, subRange(20, 30)));
        assertFalse("a CQL token(k) > 20 AND token(k) < 30 does not overlap it either",
                    exclusions.isExcluded(N1, KS, new ExcludingBounds<>(token(20).maxKeyBound(), token(30).minKeyBound())));
        assertFalse("(0, 10] abuts (10, 20] from below",
                    exclusions.isExcluded(N1, KS, subRange(0, 10)));
    }

    @Test
    public void anInclusiveBoundOnAnExcludedRangesEdgeOverReports()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));

        assertTrue(exclusions.isExcluded(N1, KS, new Bounds<>(token(20).maxKeyBound(), token(30).maxKeyBound())));
    }

    @Test
    public void anInclusiveLeftBoundCoversItsOwnToken()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));

        assertTrue("keys of token 20 are inside (10, 20] and inside [20, 30], so this must not under-report",
                   exclusions.isExcluded(N1, KS, new Bounds<>(token(20).minKeyBound(), token(30).maxKeyBound())));
        assertTrue(exclusions.isExcluded(N1, KS, new IncludingExcludingBounds<>(token(20).minKeyBound(), token(30).minKeyBound())));
    }

    @Test
    public void singleTokenBoundsAreTestedAsAToken()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));

        assertTrue(exclusions.isExcluded(N1, KS, singleToken(15)));
        assertFalse("a single token outside the exclusion must not be read as the whole ring",
                    exclusions.isExcluded(N1, KS, singleToken(30)));
    }

    @Test
    public void fullRingBoundsIntersectAnyExclusion()
    {
        Token min = Murmur3Partitioner.instance.getMinimumToken();
        AbstractBounds<PartitionPosition> fullRing = new Bounds<>(min.minKeyBound(), min.maxKeyBound());

        assertTrue(excluding(N1, KS, range(10, 20)).isExcluded(N1, KS, fullRing));
        assertFalse("a full ring read is only excluded if something is",
                    RangeExclusions.EMPTY.isExcluded(N1, KS, fullRing));
    }

    @Test
    public void boundsRunningToTheEndOfTheRingAreCovered()
    {
        long min = Long.MIN_VALUE;
        RangeExclusions exclusions = excluding(N1, KS, range(100, min));

        assertTrue(exclusions.isExcluded(N1, KS, subRange(150, min)));
        assertTrue(exclusions.isExcluded(N1, KS, subRange(100, min)));
        assertFalse(exclusions.isExcluded(N1, KS, subRange(50, 100)));
    }

    @Test
    public void boundsAreScopedPerNodeAndKeyspace()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));

        assertFalse("another node should be unaffected", exclusions.isExcluded(N2, KS, subRange(10, 20)));
        assertFalse("another keyspace should be unaffected", exclusions.isExcluded(N1, OTHER_KS, subRange(10, 20)));
    }

    @Test
    public void exclusionsAreScopedPerNodeAndKeyspace()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));

        assertFalse("another node should be unaffected", exclusions.isExcluded(N2, KS, token(15)));
        assertFalse("another keyspace should be unaffected", exclusions.isExcluded(N1, OTHER_KS, token(15)));

        RangeExclusions both = exclusions.with(E2, N2, OTHER_KS, Collections.singletonList(range(30, 40)));
        assertTrue(both.isExcluded(N1, KS, token(15)));
        assertTrue(both.isExcluded(N2, OTHER_KS, token(35)));
        assertFalse(both.isExcluded(N2, KS, token(15)));
        assertFalse(both.isExcluded(N1, OTHER_KS, token(35)));
    }

    @Test
    public void addingRangesUnionsWithExisting()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20))
                                     .with(E2, N1, KS, Collections.singletonList(range(30, 40)));

        assertTrue(exclusions.isExcluded(N1, KS, token(15)));
        assertTrue(exclusions.isExcluded(N1, KS, token(35)));
        assertFalse(exclusions.isExcluded(N1, KS, token(25)));
        assertEquals(2, exclusions.excludedRanges(N1, KS).size());
    }

    @Test
    public void adjacentAddedRangesAreCoalesced()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20))
                                     .with(E2, N1, KS, Collections.singletonList(range(20, 30)));

        assertEquals("adjacent ranges should normalize into one", 1, exclusions.excludedRanges(N1, KS).size());
        assertTrue(exclusions.isExcluded(N1, KS, token(15)));
        assertTrue(exclusions.isExcluded(N1, KS, token(25)));
    }

    @Test
    public void clearingPartOfARangeLeavesTheRemainder()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 30))
                                     .without(E2, N1, KS, Collections.singletonList(range(10, 20)));

        assertFalse("cleared portion should no longer be excluded", exclusions.isExcluded(N1, KS, token(15)));
        assertTrue("remaining portion should still be excluded", exclusions.isExcluded(N1, KS, token(25)));
        assertFalse(exclusions.isEmpty());
    }

    @Test
    public void clearingOneKeyspaceLeavesOthers()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20))
                                     .with(E1, N1, OTHER_KS, Collections.singletonList(range(10, 20)))
                                     .without(E2, N1, KS);

        assertFalse(exclusions.isExcluded(N1, KS, token(15)));
        assertTrue(exclusions.isExcluded(N1, OTHER_KS, token(15)));
        assertTrue("the node still has exclusions elsewhere", exclusions.isExcluded(N1));
    }

    @Test
    public void clearingEveryExclusionForANodeRemovesIt()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20))
                                     .with(E1, N1, OTHER_KS, Collections.singletonList(range(30, 40)))
                                     .with(E1, N2, KS, Collections.singletonList(range(50, 60)));

        RangeExclusions withoutN1 = exclusions.without(E2, N1);
        assertFalse(withoutN1.isExcluded(N1));
        assertTrue("other nodes should be unaffected", withoutN1.isExcluded(N2, KS, token(55)));
    }

    @Test
    public void noOpMutationsReturnTheSameInstance()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));

        assertSame("re-adding an already excluded range is a no-op",
                   exclusions, exclusions.with(E2, N1, KS, Collections.singletonList(range(10, 20))));
        assertSame("re-adding a subset of an excluded range is a no-op",
                   exclusions, exclusions.with(E2, N1, KS, Collections.singletonList(range(12, 18))));
        assertSame("clearing a range that was never excluded is a no-op",
                   exclusions, exclusions.without(E2, N1, KS, Collections.singletonList(range(50, 60))));
        assertSame("clearing for an unknown node is a no-op",
                   exclusions, exclusions.without(E2, N2, KS, Collections.singletonList(range(10, 20))));
        assertSame("clearing an unexcluded keyspace is a no-op",
                   exclusions, exclusions.without(E2, N1, OTHER_KS));
        assertSame("adding an empty range collection is a no-op",
                   exclusions, exclusions.with(E2, N1, KS, Collections.emptyList()));

        assertNotSame("a real change should produce a new instance",
                      exclusions, exclusions.with(E2, N1, KS, Collections.singletonList(range(50, 60))));
    }

    @Test
    public void lastModifiedIsCarried()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));
        assertEquals(E1, exclusions.lastModified());
        assertEquals(E2, exclusions.withLastModified(E2).lastModified());
        assertEquals("withLastModified should not disturb the exclusions",
                     exclusions.excludedRanges(N1, KS), exclusions.withLastModified(E2).excludedRanges(N1, KS));
    }

    @Test
    public void serializationRoundTrip() throws IOException
    {
        assertRoundTrips(RangeExclusions.EMPTY);
        assertRoundTrips(excluding(N1, KS, range(10, 20)));
        assertRoundTrips(excluding(N1, KS, range(10, 20), range(30, 40))
                         .with(E2, N1, OTHER_KS, Collections.singletonList(range(50, 60)))
                         .with(E2, N2, KS, Collections.singletonList(range(70, 80))));
    }

    @Test
    public void serializationRoundTripsAcrossVersions() throws IOException
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20), range(30, 40));
        for (Version version : Version.values())
        {
            if (version == Version.UNKNOWN || version == Version.OLD || version.isBefore(Version.MIN_MUTATION_TRACKING_VERSION))
                continue;
            assertRoundTrips(exclusions, version);
        }
    }

    private static void assertRoundTrips(RangeExclusions exclusions) throws IOException
    {
        assertRoundTrips(exclusions, Version.MIN_MUTATION_TRACKING_VERSION);
    }

    private static void assertRoundTrips(RangeExclusions exclusions, Version version) throws IOException
    {
        long expectedSize = RangeExclusions.serializer.serializedSize(exclusions, version);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RangeExclusions.serializer.serialize(exclusions, out, version);
            assertEquals("serializedSize should match the bytes written for " + version,
                         expectedSize, out.getLength());
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                RangeExclusions deserialized = RangeExclusions.serializer.deserialize(in, version);
                assertEquals("round trip should preserve equality for " + version, exclusions, deserialized);
            }
        }
    }

    @Test
    public void normalizedRangesAreRebuiltOnDeserialization() throws IOException
    {
        List<Range<Token>> adjacent = Arrays.asList(range(10, 20), range(20, 30));
        RangeExclusions exclusions = RangeExclusions.EMPTY.with(E1, N1, KS, adjacent);
        assertEquals(1, exclusions.excludedRanges(N1, KS).size());

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RangeExclusions.serializer.serialize(exclusions, out, Version.MIN_MUTATION_TRACKING_VERSION);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                RangeExclusions deserialized = RangeExclusions.serializer.deserialize(in, Version.MIN_MUTATION_TRACKING_VERSION);
                assertEquals(exclusions, deserialized);
                assertEquals(1, deserialized.excludedRanges(N1, KS).size());
                assertTrue(deserialized.isExcluded(N1, KS, token(25)));
            }
        }
    }

    @Test
    public void constructedFromExistingMapPreservesLookups()
    {
        NormalizedRanges<Token> ranges = NormalizedRanges.normalizedRanges(Collections.singletonList(range(10, 20)));
        RangeExclusions exclusions = new RangeExclusions(E1, ImmutableMap.of(N1, NodeExclusions.of(KS, Collections.singletonList(range(10, 20)))));

        assertTrue(exclusions.isExcluded(N1, KS, token(15)));
        assertEquals(ranges, exclusions.excludedRanges(N1, KS));
    }

    @Test
    public void nodeExclusionsIsQueryableOnItsOwn()
    {
        NodeExclusions forNode = RangeExclusions.EMPTY
                                 .with(E1, N1, KS, Collections.singletonList(range(10, 20)))
                                 .with(E1, N1, OTHER_KS, Collections.singletonList(range(30, 40)))
                                 .forNode(N1);

        assertFalse(forNode.isEmpty());
        assertEquals(2, forNode.keyspaces().size());
        assertTrue(forNode.isExcluded(KS, token(15)));
        assertTrue(forNode.isExcluded(KS, range(15, 25)));
        assertTrue(forNode.isExcluded(OTHER_KS));
        assertFalse(forNode.isExcluded(KS, token(35)));
        assertEquals(1, forNode.ranges(KS).size());
        assertTrue(forNode.ranges("absent_ks").isEmpty());
    }

    @Test
    public void forNodeIsEmptyForAnUnknownNode()
    {
        NodeExclusions forNode = RangeExclusions.EMPTY.forNode(N1);
        assertTrue(forNode.isEmpty());
        assertTrue(forNode.keyspaces().isEmpty());
        assertFalse(forNode.isExcluded(KS, token(15)));
        assertSame("the empty instance should be shared", NodeExclusions.EMPTY, forNode);
    }

    @Test
    public void excludedNodesListsOnlyNodesWithExclusions()
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));
        assertEquals(Collections.singleton(N1), exclusions.excludedNodes());

        assertTrue(exclusions.without(E2, N1, KS, Collections.singletonList(range(10, 20)))
                             .excludedNodes().isEmpty());
    }

    @Test
    public void serializationRoundTripsAcrossMtVersions() throws IOException
    {
        RangeExclusions exclusions = excluding(N1, KS, range(10, 20));

        org.apache.cassandra.replication.Version original = org.apache.cassandra.replication.Version.getClusterSafeVersion();
        try
        {
            for (org.apache.cassandra.replication.Version mtVersion : org.apache.cassandra.replication.Version.values())
            {
                org.apache.cassandra.replication.Version.setClusterSafeVersion(mtVersion);
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    RangeExclusions.serializer.serialize(exclusions, out, Version.MIN_MUTATION_TRACKING_VERSION);
                    assertEquals(RangeExclusions.serializer.serializedSize(exclusions, Version.MIN_MUTATION_TRACKING_VERSION),
                                 out.getLength());

                    try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
                    {
                        RangeExclusions deserialized = RangeExclusions.serializer.deserialize(in, Version.MIN_MUTATION_TRACKING_VERSION);
                        assertEquals(exclusions, deserialized);
                    }
                }
            }
        }
        finally
        {
            org.apache.cassandra.replication.Version.setClusterSafeVersion(original);
        }
    }
}
