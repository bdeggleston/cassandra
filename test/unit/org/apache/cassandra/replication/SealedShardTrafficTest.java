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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.function.BiPredicate;
import java.util.function.Consumer;

import com.google.common.collect.ImmutableMap;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.SimpleBuilders;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.NormalizedRanges;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.replication.ActiveLogReconciler.Priority;
import org.apache.cassandra.replication.MutationTrackingShards.ShardKey;
import org.apache.cassandra.replication.MutationTrackingShards.ShardValue;
import org.apache.cassandra.replication.recovery.RangeRecovery;
import org.apache.cassandra.replication.recovery.RecoveryInfo;
import org.apache.cassandra.replication.recovery.RecoveryJob;
import org.apache.cassandra.replication.recovery.RecoveryPlan;
import org.apache.cassandra.replication.recovery.RecoveryRequirements;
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
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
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
    private static final AtomicInteger GLOBAL_HOST_LOG_IDS = new AtomicInteger();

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
        MutationTrackingService.TestAccess.setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, shards);
        return service;
    }

    private static Shard shardOf(MutationTrackingService service, long sinceEpoch)
    {
        return MutationTrackingService.TestAccess.getKeyspaceShards(service, TEST_KEYSPACE)
                                                 .get(range("a", "z"), sinceEpoch);
    }

    private static Shard onlyShard(MutationTrackingService service)
    {
        return shardOf(service, Epoch.FIRST.getEpoch());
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
        shard.setState(ShardState.SEALED, Participants.EMPTY);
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
    public void pushVerbHandlerRespondsWithCoordinatorBehindForSealedShard() throws IOException
    {
        withShardInGlobalService(shard -> {
            MutationId id = shard.nextMutationId();
            MutationTrackingService service = MutationTrackingService.instance();
            MutationTrackingService.TestAccess.setKeyspaceShardsUnsafe(service, TEST_KEYSPACE,
                                                                       MutationTrackingService.TestAccess.createTestKeyspaceShards(TEST_KEYSPACE, List.of(shard)));
            seal(shard);

            Mutation mutation = mutationWithId(id);
            Message<PushMutationRequest.Materialized> request =
                Message.builder(Verb.MT_PUSH_MUTATION_REQ, new PushMutationRequest.Materialized(mutation))
                       .from(PEER)
                       .build();

            List<Message<?>> responses = new ArrayList<>();
            BiPredicate<Message<?>, InetAddressAndPort> sink = (msg, to) -> {
                if (to.equals(PEER))
                {
                    responses.add(msg);
                    return false;
                }
                return true;
            };
            MessagingService.instance().outboundSink.add(sink);
            try
            {
                PushMutationRequest.verbHandler.doVerb(request);
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
            finally
            {
                MessagingService.instance().outboundSink.remove(sink);
            }

            assertEquals("sealed-shard push refusal must send one failure response", 1, responses.size());
            Message<?> response = responses.get(0);
            assertEquals(Verb.FAILURE_RSP, response.verb());
            assertTrue("response payload must be RequestFailure", response.payload instanceof RequestFailure);
            assertEquals(RequestFailureReason.COORDINATOR_BEHIND, ((RequestFailure) response.payload).reason);
        });
    }

    @Test
    public void retryFailedWriteDoesNotRescheduleOnCoordinatorBehind() throws InterruptedException
    {
        MutationTrackingService service = serviceWithOneShard();
        service.pauseActiveReconciler();
        try
        {
            MutationId id = onlyShard(service).nextMutationId();

            service.retryFailedWrite(id, PEER, RequestFailure.COORDINATOR_BEHIND, Priority.REGULAR);
            assertEquals("COORDINATOR_BEHIND must not reschedule into REGULAR queue",
                         0, service.activeReconciler().queueSize(Priority.REGULAR));

            service.retryFailedWrite(id, PEER, RequestFailure.TIMEOUT, Priority.REGULAR);
            assertEquals("TIMEOUT must still reschedule into REGULAR queue",
                         1, service.activeReconciler().queueSize(Priority.REGULAR));
        }
        finally
        {
            service.activeReconciler().shutdownBlocking();
        }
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
    public void sealingOneGenerationDoesNotAffectAnother()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();
        int localNodeId = 1;
        AtomicInteger hostLogIds = new AtomicInteger(10);
        Shard sealed = createTestShard(localNodeId, Epoch.FIRST.getEpoch(), hostLogIds, localNodeId);
        Shard other = createTestShard(localNodeId, Epoch.FIRST.getEpoch() + 1, hostLogIds, localNodeId);
        MutationTrackingService.TestAccess.setKeyspaceShardsUnsafe(
            service, TEST_KEYSPACE, MutationTrackingService.TestAccess.createTestKeyspaceShards(TEST_KEYSPACE, List.of(sealed, other)));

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

        shard.setState(ShardState.SEALING);
        assertFalse(shard.isSealed());

        assertTrue("a write allocated before the fence must still apply, so drain can complete",
                   shard.startWriting(mutation));
        shard.finishWriting(mutation);
        assertTrue(service.acceptsMutationId(id));

        shard.setState(ShardState.SEALED);

        assertFalse("only once sealed is it refused", shard.startWriting(mutation));
    }

    @Test
    public void sealedShardRefusesANewLog()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        seal(shard);

        long unwitnessedLogId = CoordinatorLogId.asLong(7, 7);
        MutationId unwitnessedId = new MutationId(unwitnessedLogId, 1L);

        assertTrue("the id-based guard cannot see this, since the log resolves to no shard",
                   service.acceptsMutationId(unwitnessedId));

        assertFalse("a sealed shard must refuse to start writing a log it never witnessed",
                    shard.startWriting(mutationWithId(unwitnessedId)));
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

        service.updateReplicatedOffsets(TEST_KEYSPACE, shard.sinceEpoch, shard.range,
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

        shard.setState(ShardState.SEALED, Participants.EMPTY);

        assertTrue(shard.isSealed());
        assertFalse("clearing the last one completes the seal", shard.isPartiallySealed());
    }

    @Test
    public void completingAPartialSealNeverLeavesSealed()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);

        partiallySeal(shard, OTHER_PARTICIPANT);
        assertEquals(ShardState.SEALED, shard.state());

        shard.setState(ShardState.SEALED, Participants.EMPTY);
        assertEquals("completing a partial seal must not move the state", ShardState.SEALED, shard.state());
        assertFalse(shard.isPartiallySealed());
    }

    @Test
    public void aPartialSealStillCountsItsExcludedParticipantForRetention()
    {
        Shard shard = twoParticipantShard();
        shard.setState(ShardState.SEALED, new Participants(Collections.singletonList(OTHER_PARTICIPANT)));

        assertTrue(shard.isPartiallySealed());
        assertTrue("the excluded participant must stay in the shard's participant set, because the durable-purge "
                   + "intersection spans participants and that is what keeps recovery data alive",
                   shard.participants.asSet().contains(OTHER_PARTICIPANT));
        assertTrue("nothing in a partially sealed shard may be durably reconciled while it is outstanding",
                   durablyReconciledIsEmpty(shard));
    }

    @Test
    public void obligationsComeFromLocalMetadataAlone()
    {
        NodeId self = ClusterMetadata.current().myNodeId();
        Range<Token> excluded = range("a", "z");

        assertTrue("nothing is owed before an exclusion is recorded",
                   RecoveryRequirements.ofSelf(ClusterMetadata.current()).isEmpty());

        withLocalExclusion(excluded, () -> {
            List<RecoveryRequirements.Requirement> owed = RecoveryRequirements.ofSelf(ClusterMetadata.current());

            assertEquals("one entry per keyspace owed", 1, owed.size());
            assertEquals(TEST_KEYSPACE, owed.get(0).keyspace);
            assertTrue("the excluded range is what is owed", owed.get(0).ranges.contains(excluded));
            assertEquals(
                         owed, RecoveryRequirements.of(ClusterMetadata.current(), self));
        });

        assertTrue(
                   RecoveryRequirements.ofSelf(ClusterMetadata.current()).isEmpty());
    }

    private static List<Shard> localShardsOver(MutationTrackingService service, String keyspace, NormalizedRanges<Token> ranges)
    {
        List<Shard> shards = new ArrayList<>();
        service.forEachShardInKeyspace(keyspace, shard -> {
            for (Range<Token> range : ranges)
            {
                if (range.intersects(shard.range))
                {
                    shards.add(shard);
                    return;
                }
            }
        });
        return shards;
    }

    @Test
    public void localShardsAreFilteredToTheOwedRanges()
    {
        MutationTrackingService service = serviceWithOneShard();

        List<Shard> covering = localShardsOver(service, TEST_KEYSPACE, normalized(range("a", "z")));
        assertEquals("the shard covering a-z is owed", 1, covering.size());

        List<Shard> elsewhere = localShardsOver(service, TEST_KEYSPACE, normalized(range("0", "9")));
        assertTrue("a range the shard does not intersect owes nothing locally", elsewhere.isEmpty());
    }

    @Test
    public void collectMissingReportsTheShortfallAgainstTheFrozenSet()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);

        long unknownLog = CoordinatorLogId.asLong(77, 77);
        MutationId absent = new MutationId(unknownLog, 3, 1);
        Log2OffsetsMap.Immutable.Builder sealedSet = new Log2OffsetsMap.Immutable.Builder();
        sealedSet.add(absent);

        Log2OffsetsMap.Immutable.Builder missing = new Log2OffsetsMap.Immutable.Builder();
        assertEquals("the whole of an unseen log is missing", 1, shard.collectMissing(sealedSet.build(), missing::add));
        assertTrue(missing.build().contains(absent));

        Log2OffsetsMap.Immutable.Builder none = new Log2OffsetsMap.Immutable.Builder();
        assertEquals(0, shard.collectMissing(shard.collectLocallyWitnessedOffsets(), none::add));
    }

    @Test
    public void aGenerationWithNoLocalCopyIsNotSilentlyTreatedAsRecovered()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard present = onlyShard(service);

        ShardMetadata neverHeld = new ShardMetadata(TEST_KEYSPACE, present.sinceEpoch + 100, range("a", "z"),
                                                    present.participants, ShardState.SEALED, Participants.EMPTY);

        assertNull("no local copy is null, distinct from a diff reporting nothing missing",
                   service.diffAgainstSealedSet(neverHeld, new Log2OffsetsMap.Immutable.Builder().build()));

        ShardMetadata held = new ShardMetadata(TEST_KEYSPACE, present.sinceEpoch, present.range,
                                               present.participants, ShardState.SEALED, Participants.EMPTY);
        MutationTrackingService.ShardDiff diff = service.diffAgainstSealedSet(held, new Log2OffsetsMap.Immutable.Builder().build());
        assertNotNull("while a generation it does hold reports a diff", diff);
        assertEquals(0, diff.missingCount);
    }

    @Test
    public void collectExtrasReportsIdsOutsideTheFrozenSet()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        write(shard); // a locally applied write, so the id is witnessed rather than merely allocated

        Log2OffsetsMap.Immutable.Builder extras = new Log2OffsetsMap.Immutable.Builder();
        int extra = shard.collectExtras(new Log2OffsetsMap.Immutable.Builder().build(), extras::add);

        assertTrue("an id no participant witnessed is extra, so it would have to be stripped", extra > 0);

        Log2OffsetsMap.Immutable.Builder none = new Log2OffsetsMap.Immutable.Builder();
        assertEquals(0, shard.collectExtras(shard.collectLocallyWitnessedOffsets(), none::add));
    }

    @Test
    public void recoveryRefusesToFinishWhileHoldingIdsOutsideTheFrozenSet()
    {
        MutationTrackingService service = serviceWithOneShard();
        Shard shard = onlyShard(service);
        write(shard);

        ShardMetadata identity = new ShardMetadata(TEST_KEYSPACE, shard.sinceEpoch, shard.range,
                                                  shard.participants, ShardState.SEALED, Participants.EMPTY);

        MutationTrackingService.ShardDiff diff = service.diffAgainstSealedSet(identity, new Log2OffsetsMap.Immutable.Builder().build());
        assertNotNull(diff);
        assertEquals(0, diff.missingCount);
        assertTrue("ids beyond the sealed set are what this case is about", diff.extraCount > 0);

        assertFalse("the shard must not have been sealed while divergent", shard.isSealed());
    }

    @Test
    public void recoveryWithExtrasKeepsTheExclusion()
    {
        withShardInGlobalService(shard -> withLocalExclusion(shard.range, () -> {
            write(shard);

            RecoveryPlan.Result result = recoverAgainstEmptySealedSet(shard);

            assertFalse(result.isComplete());
            assertTrue("re-running cannot get past the strip, so it needs an operator", result.hasFailure());
            assertTrue("the strip must be what stopped recovery, not " + result,
                       hasCause(result.results.get(0).asIncomplete().cause, RangeRecovery.StripNotImplementedException.class));
            assertFalse("the local copy must not be sealed while it holds extras", shard.isSealed());
            assertTrue("the exclusion must not be cleared", isLocallyExcluded(shard.range));
        }));
    }

    @Test
    public void recoveryWithoutExtrasSealsAndClearsTheExclusion()
    {
        withShardInGlobalService(shard -> withLocalExclusion(shard.range, () -> {
            RecoveryPlan.Result result = recoverAgainstEmptySealedSet(shard);

            assertTrue(result.toString(), result.isComplete());
            assertFalse(isLocallyExcluded(shard.range));
        }));
    }

    private static void withShardInGlobalService(Consumer<Shard> body)
    {
        MutationTrackingService service = MutationTrackingService.instance();
        MutationTrackingService.KeyspaceShards previous = MutationTrackingService.TestAccess.getKeyspaceShards(service, TEST_KEYSPACE);
        int localNodeId = 1;
        Shard shard = createTestShard(localNodeId, Epoch.EMPTY.getEpoch(), GLOBAL_HOST_LOG_IDS, localNodeId);
        MutationTrackingService.TestAccess.setKeyspaceShardsUnsafe(service, TEST_KEYSPACE,
                                                                   MutationTrackingService.TestAccess.createTestKeyspaceShards(TEST_KEYSPACE, List.of(shard)));
        try
        {
            body.accept(shard);
        }
        finally
        {
            if (previous != null)
                MutationTrackingService.TestAccess.setKeyspaceShardsUnsafe(service, TEST_KEYSPACE, previous);
        }
    }

    private static RecoveryPlan.Result recoverAgainstEmptySealedSet(Shard shard)
    {
        ShardMetadata identity = new ShardMetadata(TEST_KEYSPACE, shard.sinceEpoch, shard.range,
                                                  shard.participants, ShardState.SEALED, Participants.EMPTY);
        RecoveryInfo sealed = RecoveryInfo.sealed(new Log2OffsetsMap.Immutable.Builder().build(), Participants.EMPTY);
        RecoveryJob job = RecoveryJob.TestAccessor.create(identity, new RecoveryJob.Peers()
        {
            @Override
            public List<InetAddressAndPort> candidates(ShardMetadata generation)
            {
                return List.of(PEER);
            }

            @Override
            public Future<RecoveryInfo> ask(ShardMetadata generation, InetAddressAndPort peer)
            {
                return ImmediateFuture.success(sealed);
            }
        });
        return RecoveryJob.TestAccessor.recoverRange(TEST_KEYSPACE, shard.range, job);
    }

    private static boolean isLocallyExcluded(Range<Token> range)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        return metadata.rangeExclusions.isExcluded(metadata.myNodeId(), TEST_KEYSPACE, range);
    }

    private static boolean hasCause(Throwable failure, Class<? extends Throwable> type)
    {
        for (Throwable t = failure; t != null; t = t.getCause())
            if (type.isInstance(t))
                return true;
        return false;
    }

    @Test
    public void fetchBoundsAreReadPerRequestRatherThanCaptured()
    {
        MutationTrackingService service = MutationTrackingService.instance();

        int chunk = service.getMutationTrackingRecoveryFetchChunkSize();
        int fetches = service.getMutationTrackingRecoveryConcurrentFetches();
        long timeout = service.getMutationTrackingRecoveryFetchTimeoutMilliseconds();
        try
        {
            service.setMutationTrackingRecoveryFetchChunkSize(chunk + 7);
            assertEquals("the chunk size a fetch uses must follow the setting", chunk + 7, RecoveryJob.chunkSize());

            service.setMutationTrackingRecoveryConcurrentFetches(fetches + 3);
            assertEquals("as must the number of fetches in flight",
                         fetches + 3, RecoveryJob.concurrentFetches());

            service.setMutationTrackingRecoveryFetchTimeoutMilliseconds(timeout + 1000);
            assertEquals("as must the fetch deadline", timeout + 1000, RecoveryJob.fetchTimeoutMillis());

            refuses(() -> service.setMutationTrackingRecoveryFetchChunkSize(0));
            refuses(() -> service.setMutationTrackingRecoveryConcurrentFetches(0));
            refuses(() -> service.setMutationTrackingRecoveryFetchTimeoutMilliseconds(0));
        }
        finally
        {
            service.setMutationTrackingRecoveryFetchChunkSize(chunk);
            service.setMutationTrackingRecoveryConcurrentFetches(fetches);
            service.setMutationTrackingRecoveryFetchTimeoutMilliseconds(timeout);
        }
    }

    private static void refuses(Runnable setter)
    {
        try
        {
            setter.run();
            fail("a bound below one should have been refused");
        }
        catch (IllegalArgumentException expected)
        {
        }
    }

    @Test
    public void recoveryIsNotCompleteWhenDiscoveryReachedNobody()
    {
        RecoveryPlan.Result nothingOwed = RecoveryPlan.Result.forTesting(TEST_KEYSPACE, range("a", "z"));
        assertTrue("a range with nothing left to recover is complete, even though no peer was asked",
                   nothingOwed.isComplete());

        ShardMetadata generation = new ShardMetadata(TEST_KEYSPACE, 1L, range("a", "z"),
                                                    new Participants(Arrays.asList(1, 2, 3)),
                                                    ShardState.SEALED, Participants.EMPTY);

        RecoveryPlan.Result oneDown = RecoveryPlan.Result.forTesting(
            TEST_KEYSPACE, range("a", "z"),
            RecoveryJob.Result.forTesting(generation, null, List.of(PEER)));
        assertTrue("one unreachable participant must not block recovery when another answered for every generation",
                   oneDown.isComplete());

        RecoveryPlan.Result generationUncovered = RecoveryPlan.Result.forTesting(
            TEST_KEYSPACE, range("a", "z"),
            RecoveryJob.Result.forTesting(generation, RecoveryJob.FailureReason.INCONCLUSIVE));
        assertFalse("a generation with no participant answering leaves what is owed for it unknown",
                    generationUncovered.isComplete());
    }

    @Test
    public void aFailedGenerationLeavesItsRangeIncomplete()
    {
        assertTrue(
                   RecoveryPlan.Result.forTesting(TEST_KEYSPACE, range("a", "z")).isComplete());

        ShardMetadata shard = new ShardMetadata(TEST_KEYSPACE, 1L, range("a", "z"), new Participants(Arrays.asList(1, 2, 3)),
                                               ShardState.SEALED, Participants.EMPTY);

        RecoveryPlan.Result failed = RecoveryPlan.Result.forTesting(
            TEST_KEYSPACE, range("a", "z"), RecoveryJob.Result.forTesting(shard, RecoveryJob.FailureReason.ERROR));
        assertFalse("a recorded failure must stop the exclusion being cleared", failed.isComplete());
        assertTrue(failed.hasFailure());

        RecoveryPlan.Result timedOut = RecoveryPlan.Result.forTesting(
            TEST_KEYSPACE, range("a", "z"), RecoveryJob.Result.forTesting(shard, RecoveryJob.FailureReason.FETCH_TIMEOUT));
        assertFalse("ids still missing must stop the exclusion being cleared", timedOut.isComplete());
        assertFalse("but a retry may get past it, so it is not a failure to act on", timedOut.hasFailure());
    }

    @Test
    public void theFailureReportTakesTheErrorsOutOfAMixedPass()
    {
        Range<Token> range = range("a", "z");
        ShardMetadata recovered = new ShardMetadata(TEST_KEYSPACE, 1L, range, new Participants(Arrays.asList(1, 2, 3)),
                                                   ShardState.SEALED, Participants.EMPTY);
        ShardMetadata failed = new ShardMetadata(TEST_KEYSPACE, 2L, range, new Participants(Arrays.asList(1, 2, 3)),
                                                 ShardState.SEALED, Participants.EMPTY);

        RecoveryPlan.Result mixed = RecoveryPlan.Result.forTesting(
            TEST_KEYSPACE, range,
            RecoveryJob.Result.forTesting(recovered, null),
            RecoveryJob.Result.forTesting(failed, RecoveryJob.FailureReason.ERROR));

        RuntimeException report = RangeRecovery.recoveryFailed(List.of(mixed));
        assertTrue("the failing generation must be named: " + report.getMessage(),
                   report.getMessage().contains(failed.toString()));
        assertFalse("the one that recovered must not: " + report.getMessage(),
                    report.getMessage().contains(recovered.toString()));
        assertEquals(1, report.getSuppressed().length);

        RecoveryPlan.Result clearFailed = RecoveryPlan.Result.forTestingWithClearFailure(
            TEST_KEYSPACE, range, new RuntimeException("commit rejected"),
            RecoveryJob.Result.forTesting(recovered, null));

        RuntimeException clearReport = RangeRecovery.recoveryFailed(List.of(clearFailed));
        assertTrue("the failed clear must be reported: " + clearReport.getMessage(),
                   clearReport.getMessage().contains("the clear failed"));
        assertEquals("with its cause suppressed onto the report", 1, clearReport.getSuppressed().length);
    }

    @Test
    public void twoRangesWaitingOnOneGenerationShareItsJob()
    {
        ShardMetadata superseded = new ShardMetadata(TEST_KEYSPACE, 1L, range("a", "z"),
                                                     new Participants(List.of(1)), ShardState.SEALED, new Participants(List.of(1)));
        List<Range<Token>> owed = List.of(range("a", "m"), range("m", "z"));
        List<ShardMetadata> needed = List.of(superseded);

        List<RecoveryPlan> planned = new ArrayList<>();
        RangeRecovery.planFor(TEST_KEYSPACE, owed, needed, new HashMap<>(), planned, new ArrayList<>());

        assertEquals("one plan per excluded range", 2, planned.size());
        assertEquals(1, planned.get(0).dependencies().size());
        assertEquals(1, planned.get(1).dependencies().size());
        assertSame("both ranges must wait on the same job, not one each",
                   planned.get(0).dependencies().get(0), planned.get(1).dependencies().get(0));
    }

    @Test
    public void eachPassDerivesItsOwnJobs()
    {
        ShardMetadata superseded = new ShardMetadata(TEST_KEYSPACE, 1L, range("a", "z"),
                                                     new Participants(List.of(1)), ShardState.SEALED, new Participants(List.of(1)));
        List<Range<Token>> owed = List.of(range("a", "z"));
        List<ShardMetadata> needed = List.of(superseded);

        List<RecoveryPlan> first = new ArrayList<>();
        List<RecoveryJob> firstStarting = new ArrayList<>();
        RangeRecovery.planFor(TEST_KEYSPACE, owed, needed, new HashMap<>(), first, firstStarting);

        List<RecoveryPlan> second = new ArrayList<>();
        List<RecoveryJob> secondStarting = new ArrayList<>();
        RangeRecovery.planFor(TEST_KEYSPACE, owed, needed, new HashMap<>(), second, secondStarting);

        assertEquals("each pass plans the range", 1, first.size());
        assertEquals(1, second.size());
        assertNotSame("a second pass must not hand back the first pass's plan", first.get(0), second.get(0));
        assertNotSame("nor its job, or the retry would re-wait rather than re-ask",
                      first.get(0).dependencies().get(0), second.get(0).dependencies().get(0));
        assertEquals(1, secondStarting.size());
    }

    @Test
    public void aRecoveredIdLandsInItsOwnGenerationNotTheActiveOne()
    {
        MutationTrackingService service = MutationTrackingService.TestAccess.create();
        int localNodeId = 1;
        AtomicInteger hostLogIds = new AtomicInteger(30);
        Shard superseded = createTestShard(localNodeId, Epoch.FIRST.getEpoch(), hostLogIds, localNodeId);
        Shard active = createTestShard(localNodeId, Epoch.FIRST.getEpoch() + 4, hostLogIds, localNodeId);
        MutationTrackingService.TestAccess.setKeyspaceShardsUnsafe(
            service, TEST_KEYSPACE, MutationTrackingService.TestAccess.createTestKeyspaceShards(TEST_KEYSPACE, List.of(superseded, active)));

        write(superseded);

        CoordinatorLogId log = superseded.collectLocallyWitnessedOffsets().offsets().iterator().next().logId();
        ShardMetadata routed = service.getShardMetadata(log);

        assertNotNull("the log must resolve to a shard", routed);
        assertEquals("a log of the superseded generation must route to it", superseded.sinceEpoch, routed.sinceEpoch);
        assertTrue(active.sinceEpoch != routed.sinceEpoch);
    }

    @Test
    public void needingRecoverySelectsOwedSealedAndInFlightSealingShards()
    {
        ClusterMetadata base = ClusterMetadata.current();
        int selfId = base.myNodeId().id();
        Participants withSelf = new Participants(List.of(selfId, OTHER_PARTICIPANT));
        Participants withoutSelf = new Participants(List.of(OTHER_PARTICIPANT));
        Participants selfExcluded = new Participants(List.of(selfId));
        Participants otherExcluded = new Participants(List.of(OTHER_PARTICIPANT));

        Range<Token> intersecting = range("a", "m");
        Range<Token> disjoint = range("n", "z");

        ShardKey owedSealed = new ShardKey(intersecting, 1);
        ShardKey sealedNotExcluded = new ShardKey(intersecting, 2);
        ShardKey inFlightSealing = new ShardKey(intersecting, 3);
        ShardKey sealingNotParticipant = new ShardKey(intersecting, 4);
        ShardKey active = new ShardKey(intersecting, 5);
        ShardKey disabled = new ShardKey(intersecting, 6);
        ShardKey disjointSealed = new ShardKey(disjoint, 7);
        ShardKey disjointSealing = new ShardKey(disjoint, 8);

        Map<ShardKey, ShardValue> shards = ImmutableMap.<ShardKey, ShardValue>builder()
            .put(owedSealed, new ShardValue(ShardState.SEALED, 10, 11, withSelf, selfExcluded))
            .put(sealedNotExcluded, new ShardValue(ShardState.SEALED, 10, 11, withSelf, otherExcluded))
            .put(inFlightSealing, new ShardValue(ShardState.SEALING, 10, ShardValue.UNSET, withSelf))
            .put(sealingNotParticipant, new ShardValue(ShardState.SEALING, 10, ShardValue.UNSET, withoutSelf))
            .put(active, new ShardValue(withSelf))
            .put(disabled, new ShardValue(ShardState.DISABLED, ShardValue.UNSET, ShardValue.UNSET, withSelf))
            .put(disjointSealed, new ShardValue(ShardState.SEALED, 10, 11, withSelf, selfExcluded))
            .put(disjointSealing, new ShardValue(ShardState.SEALING, 10, ShardValue.UNSET, withSelf))
            .build();

        ClusterMetadata metadata = base.transformer()
                                       .with(new MutationTrackingShards(base.nextEpoch(), ImmutableMap.of(TEST_KEYSPACE, ImmutableMap.copyOf(shards))))
                                       .build().metadata;

        List<ShardMetadata> needed = RangeRecovery.needingRecovery(metadata, TEST_KEYSPACE, List.of(intersecting));
        assertEquals(2, needed.size());

        Set<Long> epochs = new HashSet<>();
        for (ShardMetadata shard : needed)
        {
            epochs.add(shard.sinceEpoch);
            if (shard.sinceEpoch == owedSealed.sinceEpoch)
            {
                assertEquals(ShardState.SEALED, shard.state);
                assertEquals(selfExcluded, shard.excludedFromSeal);
            }
            else if (shard.sinceEpoch == inFlightSealing.sinceEpoch)
            {
                assertEquals(ShardState.SEALING, shard.state);
                assertEquals(Participants.EMPTY, shard.excludedFromSeal);
            }
            else
            {
                fail("Unexpected shard epoch: " + shard.sinceEpoch);
            }
        }
        assertEquals(Set.of(owedSealed.sinceEpoch, inFlightSealing.sinceEpoch), epochs);
    }

    @Test
    public void needingRecoveryReturnsEmptyForUnknownOrEmptyKeyspace()
    {
        ClusterMetadata base = ClusterMetadata.current();
        ClusterMetadata metadata = base.transformer()
                                       .with(new MutationTrackingShards(base.nextEpoch(), ImmutableMap.of(TEST_KEYSPACE, ImmutableMap.of())))
                                       .build().metadata;

        assertTrue(RangeRecovery.needingRecovery(metadata, "unknown_ks", List.of(range("a", "z"))).isEmpty());
        assertTrue(RangeRecovery.needingRecovery(metadata, TEST_KEYSPACE, List.of(range("a", "z"))).isEmpty());
    }

    private static NormalizedRanges<Token> normalized(Range<Token> range)
    {
        return NormalizedRanges.normalizedRanges(Collections.singletonList(range));
    }

    private static boolean durablyReconciledIsEmpty(Shard shard)
    {
        Log2OffsetsMap.Mutable into = new Log2OffsetsMap.Mutable();
        shard.collectDurablyReconciledOffsets(into);
        return into.idCount() == 0;
    }

    private static Shard createTestShard(int localNodeId, long epoch, AtomicInteger hostLogIds, int... participantIds)
    {
        List<Integer> parts = participantIds.length == 0 ? List.of(localNodeId) : Arrays.stream(participantIds).boxed().collect(Collectors.toList());
        return new Shard(localNodeId, TEST_KEYSPACE, epoch, range("a", "z"), new Participants(parts),
                         () -> CoordinatorLogId.asLong(localNodeId, hostLogIds.getAndIncrement()),
                         (s, l) -> {});
    }

    private static Shard twoParticipantShard()
    {
        int localNodeId = ClusterMetadata.current().myNodeId().id();
        return createTestShard(localNodeId, Epoch.EMPTY.getEpoch(), new AtomicInteger(500), localNodeId, OTHER_PARTICIPANT);
    }

    private static final int OTHER_PARTICIPANT = 99;

    private static void partiallySeal(Shard shard, int unreconciled)
    {
        shard.setState(ShardState.SEALED, new Participants(Collections.singletonList(unreconciled)));
        assertTrue(shard.isSealed());
        assertTrue(shard.isPartiallySealed());
    }
}
