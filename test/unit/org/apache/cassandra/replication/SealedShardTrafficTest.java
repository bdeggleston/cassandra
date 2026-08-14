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
import java.util.Collections;
import java.util.HashSet;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.SimpleBuilders;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.ReplicationType;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AlterRangeExclusions;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class SealedShardTrafficTest
{
    private static final String TEST_KEYSPACE = "sealed_shard_traffic_ks";
    private static final String TEST_TABLE = "test_table";
    private static final String WRITTEN_KEY = "k";
    private static final InetAddressAndPort PEER = InetAddressAndPort.getByNameUnchecked("127.0.0.2");
    private static final InetAddressAndPort REGISTERED = FBUtilities.getBroadcastAddressAndPort();

    @BeforeClass
    public static void setup() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(TEST_KEYSPACE,
                                    KeyspaceParams.simple(1, ReplicationType.tracked),
                                    SchemaLoader.standardCFMD(TEST_KEYSPACE, TEST_TABLE));
    }

    private static Token tk(String key)
    {
        return DatabaseDescriptor.getPartitioner().getToken(ByteBufferUtil.bytes(key));
    }

    private static Range<Token> range(String left, String right)
    {
        return new Range<>(tk(left), tk(right));
    }

    private static MutationTrackingService serviceWithOneShard()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();
        Set<Range<Token>> shardRanges = new HashSet<>();
        shardRanges.add(range("a", "z"));
        MutationTrackingService.KeyspaceShards shards =
            MutationTrackingService.TestAccess.createTestKeyspaceShards(service, TEST_KEYSPACE, shardRanges);
        MutationTrackingService.TestAccess.setKeyspaceShards(service, TEST_KEYSPACE, shards);
        return service;
    }

    private static Shard shardOf(MutationTrackingService service, long sinceEpoch)
    {
        return MutationTrackingService.TestAccess.getKeyspaceShards(service, TEST_KEYSPACE)
                                                 .get(range("a", "z"), sinceEpoch);
    }

    private static Shard onlyShard(MutationTrackingService service)
    {
        return shardOf(service, Epoch.EMPTY.getEpoch());
    }

    private static Mutation mutationWithId(MutationId id)
    {
        TableMetadata table = Schema.instance.getTableMetadata(TEST_KEYSPACE, TEST_TABLE);
        DecoratedKey key = table.partitioner.decorateKey(ByteBufferUtil.bytes(WRITTEN_KEY));
        SimpleBuilders.MutationBuilder builder = new SimpleBuilders.MutationBuilder(id, TEST_KEYSPACE, key);
        builder.update(table).row("c").add("val", "v");
        return builder.build();
    }

    private static void seal(Shard shard)
    {
        shard.markSealing();
        shard.markSealed();
        assertTrue(shard.isSealed());
    }

    @Test
    public void sealedShardGeneratesNoPullList()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);

        seal(shard);

        assertTrue(shard.collectLocallyMissingOffsets().isEmpty());
    }

    @Test
    public void pushedMutationForSealedShardIsRefused()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);

        MutationId id = shard.nextMutationId();
        assertTrue(service.acceptsMutationId(id));

        seal(shard);

        assertFalse("after sealing the same id must be refused", service.acceptsMutationId(id));
    }

    @Test
    public void mutationWithoutAnIdIsUnaffected()
    {
        MutationTrackingService service = serviceWithOneShard();
        seal(onlyShard(service));

        assertTrue(service.acceptsMutationId(MutationId.none()));
    }

    @Test
    public void pullOfSealedShardIsRefusedForANonRecoveringPeer()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        MutationId id = shard.nextMutationId();

        assertTrue("while active the pull should be served",
                   service.servesMutations(id.asLogId(), REGISTERED));

        seal(shard);

        assertFalse("a sealed shard's mutations must not be served to a peer that is not recovering it",
                    service.servesMutations(id.asLogId(), REGISTERED));
    }

    @Test
    public void pullOfUnknownLogIsRefused()
    {
        MutationTrackingService service = serviceWithOneShard();
        assertFalse(service.servesMutations(new CoordinatorLogId(CoordinatorLogId.asLong(99, 99)), REGISTERED));
    }

    @Test
    public void pullFromUnknownPeerIsRefused()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        MutationId id = shard.nextMutationId();

        assertTrue("a known peer is served while the shard is active",
                   service.servesMutations(id.asLogId(), REGISTERED));
        assertFalse("an unknown peer is refused even for an active shard",
                    service.servesMutations(id.asLogId(), PEER));
    }

    @Test
    public void unknownShardIsStillCreatedFromPeerClaim()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);

        long unknownEpoch = shard.sinceEpoch + 1;
        service.updateReplicatedOffsets(TEST_KEYSPACE, unknownEpoch, shard.range, shard.participants,
                                        Collections.emptyList(), false, REGISTERED);

        Shard created = shardOf(service, unknownEpoch);
        assertEquals("an unknown shard should be created from the peer's metadata rather than refused",
                     unknownEpoch, created.sinceEpoch);
        assertFalse(created.isSealed());
    }

    @Test
    public void sealingOneGenerationDoesNotAffectAnother()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard sealed = onlyShard(service);

        long otherEpoch = sealed.sinceEpoch + 1;
        service.updateReplicatedOffsets(TEST_KEYSPACE, otherEpoch, sealed.range, sealed.participants,
                                        Collections.emptyList(), false, REGISTERED);
        Shard other = shardOf(service, otherEpoch);
        MutationId otherId = other.nextMutationId();

        seal(sealed);

        assertTrue("the sealed generation stays silent", sealed.collectLocallyMissingOffsets().isEmpty());
        assertFalse("the other generation is unaffected", other.isSealed());
        assertTrue(service.acceptsMutationId(otherId));
        assertTrue(service.servesMutations(otherId.asLogId(), REGISTERED));
    }

    @Test
    public void sealedShardRefusesToStartWriting()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        MutationId id = shard.nextMutationId();

        Mutation mutation = mutationWithId(id);

        assertTrue("while active the write should be tracked", shard.startWriting(mutation));
        shard.finishWriting(mutation);

        seal(shard);

        assertFalse("after sealing the write must not be tracked", shard.startWriting(mutation));
    }

    @Test
    public void anExcludedNodeServesNothingForThatRange()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        MutationId id = shard.nextMutationId();

        assertFalse(shard.isSealed());
        assertTrue("with no exclusion recorded it serves normally",
                   service.servesMutations(id.asLogId(), REGISTERED));

        withLocalExclusion(shard.range, () ->
            assertFalse("an excluded node must not hand out its own divergent data",
                        service.servesMutations(id.asLogId(), REGISTERED)));

        assertTrue(
                   service.servesMutations(id.asLogId(), REGISTERED));
    }

    @Test
    public void exclusionForOneRangeDoesNotStopServingAnother()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        MutationId id = shard.nextMutationId();

        withLocalExclusion(range("A", "B"), () ->
            assertTrue("an exclusion elsewhere in the ring is irrelevant to this shard",
                       service.servesMutations(id.asLogId(), REGISTERED)));
    }

    @Test
    public void anExcludedNodeContributesNoSummary()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        write(shard);

        Token written = writtenToken();
        assertFalse(
                    summaryForKey(shard, written).isEmpty());

        withLocalExclusion(covering(written), () -> {
            assertTrue("an excluded node must contribute no summary for a token it is excluded for",
                       summaryForKey(shard, written).isEmpty());
            assertTrue(
                       summaryForRange(shard, rowRangeEndingAt(written)).isEmpty());
        });

        assertFalse(summaryForKey(shard, written).isEmpty());
    }

    @Test
    public void exclusionForOneRangeDoesNotStopSummarisingAnother()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        write(shard);

        Token written = writtenToken();
        withLocalExclusion(notCovering(written), () -> {
            assertFalse("an exclusion elsewhere in the ring must not suppress this shard's summary",
                        summaryForKey(shard, written).isEmpty());
            assertFalse(
                        summaryForRange(shard, rowRangeEndingAt(written)).isEmpty());
        });
    }

    private static void write(Shard shard)
    {
        Mutation mutation = mutationWithId(shard.nextMutationId());
        assertTrue(shard.startWriting(mutation));
        shard.finishWriting(mutation);
    }

    private static Token writtenToken()
    {
        return tk(WRITTEN_KEY);
    }

    private static Range<Token> covering(Token token)
    {
        return new Range<>(DatabaseDescriptor.getPartitioner().getMinimumToken(), token);
    }

    private static Range<Token> notCovering(Token token)
    {
        return new Range<>(token, DatabaseDescriptor.getPartitioner().getMinimumToken());
    }

    private static AbstractBounds<PartitionPosition> rowRangeEndingAt(Token token)
    {
        return Range.makeRowRange(DatabaseDescriptor.getPartitioner().getMinimumToken(), token);
    }

    private static MutationSummary summaryForKey(Shard shard, Token token)
    {
        MutationSummary.Builder builder = new MutationSummary.Builder(tableId());
        shard.addSummaryForKey(token, false, builder);
        return builder.build();
    }

    private static MutationSummary summaryForRange(Shard shard, AbstractBounds<PartitionPosition> range)
    {
        MutationSummary.Builder builder = new MutationSummary.Builder(tableId());
        shard.addSummaryForRange(range, false, builder);
        return builder.build();
    }

    private static TableId tableId()
    {
        return Schema.instance.getTableMetadata(TEST_KEYSPACE, TEST_TABLE).id;
    }

    private static void withLocalExclusion(Range<Token> excluded, Runnable body)
    {
        NodeId self = ClusterMetadata.current().myNodeId();
        List<Range<Token>> ranges = Collections.singletonList(excluded);
        ClusterMetadataService.instance().commit(AlterRangeExclusions.add(self, TEST_KEYSPACE, ranges));
        try
        {
            assertTrue(
                       ClusterMetadata.current().rangeExclusions.isExcluded(self, TEST_KEYSPACE, excluded));
            body.run();
        }
        finally
        {
            ClusterMetadataService.instance().commit(AlterRangeExclusions.clear(self, TEST_KEYSPACE, ranges));
        }
    }

    @Test
    public void sealingStillAcceptsInFlightWrites()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        MutationId id = shard.nextMutationId();
        Mutation mutation = mutationWithId(id);

        shard.markSealing();
        assertFalse(shard.isSealed());

        assertTrue("a write allocated before the fence must still apply, so drain can complete",
                   shard.startWriting(mutation));
        shard.finishWriting(mutation);
        assertTrue(service.acceptsMutationId(id));

        shard.markSealed();

        assertFalse("only once sealed is it refused", shard.startWriting(mutation));
    }

    @Test
    public void sealedShardRefusesANewLog()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        seal(shard);

        long unwitnessedLogId = CoordinatorLogId.asLong(7, 7);
        CoordinatorLogId logId = new CoordinatorLogId(unwitnessedLogId);

        assertTrue("the id-based guard cannot see this, since the log resolves to no shard",
                   service.acceptsMutationId(new MutationId(unwitnessedLogId, 1L)));

        try
        {
            shard.registerLog(logId);
            fail("a sealed shard must refuse to create a log it never witnessed");
        }
        catch (IllegalStateException e)
        {
            assertTrue("should say why: " + e.getMessage(), e.getMessage().contains("shard is sealed"));
        }
    }

    @Test
    public void sealedShardStillReadsItsExistingLogs()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        shard.nextMutationId();

        seal(shard);

        AtomicInteger logs = new AtomicInteger();
        shard.forEachLog((s, log) -> logs.incrementAndGet());
        assertTrue("the logs present before sealing should still be enumerable", logs.get() > 0);
        shard.getUnreconciledCount();
    }

    @Test
    public void inboundClaimAboutSealedShardIsDropped()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        seal(shard);

        service.updateReplicatedOffsets(TEST_KEYSPACE, shard.sinceEpoch, shard.range, shard.participants,
                                        Collections.emptyList(), false, REGISTERED);

        assertTrue("the shard should still be sealed", shardOf(service, shard.sinceEpoch).isSealed());
        assertTrue(shard.collectLocallyMissingOffsets().isEmpty());
    }

    @Test
    public void partialSealDropsOutOfSummariesLikeAFullSeal()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        write(shard);
        Token written = writtenToken();

        assertFalse(summaryForKey(shard, written).isEmpty());

        partiallySeal(shard, OTHER_PARTICIPANT);

        assertTrue("a partial seal must drop out of summaries, as a full seal does",
                   summaryForKey(shard, written).isEmpty());
        assertTrue(
                   summaryForRange(shard, rowRangeEndingAt(written)).isEmpty());
    }

    @Test
    public void partialSealIsSealedButStillOutstanding()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);

        assertFalse(shard.isSealed());
        
        partiallySeal(shard, OTHER_PARTICIPANT);

        assertTrue(shard.isSealed());
        assertTrue(shard.isPartiallySealed());

        shard.clearSealExclusion(OTHER_PARTICIPANT);

        assertTrue(shard.isSealed());
        assertFalse("clearing the last one completes the seal", shard.isPartiallySealed());
        assertFalse(shard.isPartiallySealed());
    }

    @Test
    public void completingAPartialSealNeverLeavesSealed()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);

        partiallySeal(shard, OTHER_PARTICIPANT);
        assertEquals(Shard.State.SEALED, shard.state());

        shard.clearSealExclusion(OTHER_PARTICIPANT);
        assertEquals("completing a partial seal must not move the state", Shard.State.SEALED, shard.state());

        shard.clearSealExclusion(OTHER_PARTICIPANT);
        assertFalse(shard.isPartiallySealed());
    }

    @Test
    public void partialSealRoundTripsThroughSystemTables()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        partiallySeal(shard, OTHER_PARTICIPANT);

        Shard reloaded = reloadOnlyShard(shard);

        assertEquals(Shard.State.SEALED, reloaded.state());
        assertEquals(shard.excludedFromSeal().asSet(), reloaded.excludedFromSeal().asSet());
        assertTrue("it is still a partial seal after a restart", reloaded.isPartiallySealed());
    }

    @Test
    public void fullSealRoundTripsThroughSystemTables()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        seal(shard);

        Shard reloaded = reloadOnlyShard(shard);

        assertEquals(Shard.State.SEALED, reloaded.state());
        assertFalse("a full seal must not reload as partial", reloaded.isPartiallySealed());
    }

    private static Shard reloadOnlyShard(Shard shard)
    {
        AtomicInteger hostLogId = new AtomicInteger(1000);
        List<Shard> loaded = Shard.loadFromSystemTables(shard.localNodeId,
                                                        () -> CoordinatorLogId.asLong(shard.localNodeId, hostLogId.getAndIncrement()),
                                                        (s, l) -> {});
        for (Shard candidate : loaded)
        {
            if (candidate.keyspace.equals(TEST_KEYSPACE) && candidate.sinceEpoch == shard.sinceEpoch
                && candidate.range.equals(shard.range))
                return candidate;
        }
        throw new AssertionError("shard was not persisted: " + shard);
    }

    @Test
    public void aPartialSealStillCountsItsExcludedParticipantForRetention()
    {
        Shard shard = twoParticipantShard();
        shard.markSealing();
        shard.markSealed(new Participants(Collections.singletonList(OTHER_PARTICIPANT)));

        assertTrue("precondition: this is a partial seal", shard.isPartiallySealed());
        assertTrue("the excluded participant must stay in the shard's participant set, because the durable-purge "
                   + "intersection spans participants and that is what keeps recovery data alive",
                   shard.participants.asSet().contains(OTHER_PARTICIPANT));
        assertTrue("nothing in a partially sealed shard may be durably reconciled while it is outstanding",
                   durablyReconciledIsEmpty(shard));
    }

    @Test
    public void aRetriedSealDoesNotDieOnAParticipantThatAlreadyCompleted()
    {
        Shard shard = twoParticipantShard();
        shard.markSealing();
        shard.markSealed();
        assertTrue(shard.isSealed());

        shard.markSealing(); // the retry's initiate phase, arriving at a participant that is already done

        assertSame("re-initiating a sealed shard must not transition it backwards", Shard.State.SEALED, shard.state());
    }

    @Test
    public void aRetriedSealDoesNotDowngradeAFullSealToPartial()
    {
        Shard shard = twoParticipantShard();
        shard.markSealing();
        shard.markSealed();
        assertFalse(shard.isPartiallySealed());

        shard.markSealed(new Participants(Collections.singletonList(OTHER_PARTICIPANT)));

        assertFalse("a full seal must not become partial because a later attempt excluded a participant",
                    shard.isPartiallySealed());
        assertTrue(shard.excludedFromSeal().asSet().isEmpty());
    }

    @Test
    public void reconcileClearsASealExclusionTheMapNoLongerRecords()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        partiallySeal(shard, OTHER_PARTICIPANT);

        service.reconcileSealExclusions(null, ClusterMetadata.current());

        assertFalse("nothing records this participant as excluded, so the debt is settled",
                    shard.isPartiallySealed());
        assertTrue("the shard stays sealed - completing a partial seal empties the set rather than transitioning",
                   shard.isSealed());
    }

    @Test
    public void reconcileKeepsAParticipantTheMapStillExcludes()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        int stillExcluded = ClusterMetadata.current().myNodeId().id();

        withLocalExclusion(range("a", "z"), () -> {
            shard.markSealing();
            shard.markSealed(new Participants(Arrays.asList(stillExcluded, OTHER_PARTICIPANT)));
            assertTrue(shard.isPartiallySealed());

            service.reconcileSealExclusions(null, ClusterMetadata.current());

            assertTrue("a participant cluster metadata still excludes must stay outstanding",
                       shard.excludedFromSeal().asSet().contains(stillExcluded));
            assertFalse("while the one it no longer excludes is cleared, which also proves reconcile ran",
                        shard.excludedFromSeal().asSet().contains(OTHER_PARTICIPANT));
            assertTrue(shard.isPartiallySealed());
        });
    }

    private static boolean durablyReconciledIsEmpty(Shard shard)
    {
        Log2OffsetsMap.Mutable into = new Log2OffsetsMap.Mutable();
        shard.collectDurablyReconciledOffsets(into);
        return into.idCount() == 0;
    }

    private static Shard twoParticipantShard()
    {
        int localNodeId = ClusterMetadata.current().myNodeId().id();
        AtomicInteger hostLogId = new AtomicInteger(500);
        return new Shard(localNodeId,
                         TEST_KEYSPACE,
                         Epoch.EMPTY.getEpoch(),
                         range("a", "z"),
                         new Participants(List.of(localNodeId, OTHER_PARTICIPANT)),
                         () -> CoordinatorLogId.asLong(localNodeId, hostLogId.getAndIncrement()),
                         (s, l) -> {});
    }

    private static final int OTHER_PARTICIPANT = 99;

    private static void partiallySeal(Shard shard, int unreconciled)
    {
        shard.markSealing();
        shard.markSealed(new Participants(Collections.singletonList(unreconciled)));
        assertTrue(shard.isSealed());
        assertTrue(shard.isPartiallySealed());
    }
}
