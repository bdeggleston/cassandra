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

package org.apache.cassandra.replication.recovery;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.MutationTrackingSpec;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.replication.CoordinatorLogId;
import org.apache.cassandra.replication.Log2OffsetsMap;
import org.apache.cassandra.replication.Offsets;
import org.apache.cassandra.replication.Participants;
import org.apache.cassandra.replication.ShardMetadata;
import org.apache.cassandra.replication.ShardState;
import org.apache.cassandra.replication.ShortMutationId;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class RecoveryFetchCoordinatorTest
{
    private static final String KEYSPACE = "recovery_fetch_ks";

    private static final InetAddressAndPort A = endpoint(1);
    private static final InetAddressAndPort B = endpoint(2);
    private static final InetAddressAndPort C = endpoint(3);

    private static final int BLOCK_SIZE = 4;
    private static final int BLOCKS_PER_PEER = 1;

    private int restoreBlockSize;
    private int restoreBlocksPerPeer;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setUp()
    {
        MutationTrackingSpec config = DatabaseDescriptor.getMutationTrackingConfig();
        restoreBlockSize = config.recovery_fetch_block_size;
        restoreBlocksPerPeer = config.recovery_concurrent_blocks_per_peer;
        config.recovery_fetch_block_size = BLOCK_SIZE;
        config.recovery_concurrent_blocks_per_peer = BLOCKS_PER_PEER;
    }

    @After
    public void tearDown()
    {
        MutationTrackingSpec config = DatabaseDescriptor.getMutationTrackingConfig();
        config.recovery_fetch_block_size = restoreBlockSize;
        config.recovery_concurrent_blocks_per_peer = restoreBlocksPerPeer;
    }

    @Test
    public void aTimedOutBlockMovesToASourceThatHasNotHadIt()
    {
        Fetch fetch = new Fetch(List.of(A, B, C), BLOCK_SIZE);

        fetch.advance();
        assertEquals("precondition: the ids were handed to one source", Set.of(A), fetch.asked());
        assertEquals(BLOCK_SIZE, fetch.idsSentTo(A));

        fetch.expireAndAdvance();
        Set<InetAddressAndPort> second = fetch.askedSince();
        assertEquals("the block moves on as a whole", 1, second.size());
        assertNotEquals("and not back to the source that let its deadline pass", A, second.iterator().next());

        fetch.expireAndAdvance();
        Set<InetAddressAndPort> third = fetch.askedSince();
        assertEquals(1, third.size());
        assertFalse("and not to any source already tried", third.contains(A) || third.containsAll(second));
    }

    @Test
    public void aBlockTriedEverywhereFailsTheFetch()
    {
        Fetch fetch = new Fetch(List.of(A, B), BLOCK_SIZE);

        fetch.advance();
        fetch.expireAndAdvance();
        assertFalse("precondition: both sources have been tried and neither answered", fetch.future().isDone());

        fetch.expireAndAdvance();

        assertTrue("nowhere left to ask, so the fetch must not wait", fetch.future().isDone());
        RecoveryJob.Incomplete incomplete = fetch.incomplete();
        assertSame(RecoveryJob.FailureReason.FETCH_TIMEOUT, incomplete.reason);
        assertTrue("the detail must name what was not fetched: " + incomplete.detail,
                   incomplete.detail.contains(BLOCK_SIZE + " id(s)"));
    }

    @Test
    public void everySourceLeavingTheRunningFailsTheFetch()
    {
        Fetch fetch = new Fetch(List.of(A, B), BLOCK_SIZE * BLOCKS_PER_PEER * 2 * 16);

        for (int i = 0; i < 64 && !fetch.future().isDone(); i++)
            fetch.expireAndAdvance();

        assertTrue("sources that never answer must exhaust their budget", fetch.future().isDone());
        assertSame(RecoveryJob.FailureReason.FETCH_TIMEOUT, fetch.incomplete().reason);
        assertTrue("the report must say no participant remains: " + fetch.incomplete().detail,
                   fetch.incomplete().detail.contains("no participant remains"));
    }

    @Test
    public void sourceMerelyDownDoesNotStrandItsBlock()
    {
        Set<InetAddressAndPort> down = new HashSet<>();
        Fetch fetch = new Fetch(List.of(A, B), BLOCK_SIZE, e -> !down.contains(e));

        fetch.advance();
        assertEquals(Set.of(A), fetch.asked());

        down.add(B);
        fetch.expireAndAdvance();

        for (int i = 0; i < 10; i++)
            fetch.advance();

        assertFalse("a block whose only other source is down must not fail the fetch", fetch.future().isDone());

        down.clear();
        fetch.advance();
        assertEquals("the block must go to it once it is back", Set.of(B), fetch.askedSince());
    }

    @Test
    public void fetchSucceedsOnlyWhenEveryIdArrived()
    {
        Fetch fetch = new Fetch(List.of(A, B), BLOCK_SIZE);
        fetch.advance();

        List<ShortMutationId> sent = fetch.sentTo(A);
        assertEquals(BLOCK_SIZE, sent.size());

        for (int i = 0; i < BLOCK_SIZE - 1; i++)
            fetch.coordinator.onWrite(sent.get(i));
        fetch.advance();
        assertFalse("a partly delivered block is not a delivered one", fetch.future().isDone());

        fetch.coordinator.onWrite(sent.get(BLOCK_SIZE - 1));
        fetch.advance();
        assertTrue("every id arrived, so the fetch is done", fetch.future().isSuccess());
    }

    @Test
    public void blockStillReceivingIsNotTimedOut()
    {
        Fetch fetch = new Fetch(List.of(A, B), BLOCK_SIZE);
        fetch.advance();

        fetch.advance();
        assertEquals("nothing may move while the deadline stands", Set.of(), fetch.askedSince());
        assertFalse(fetch.future().isDone());
    }

    @Test
    public void timedOutBlockCompletedBeforeRetrySucceedsFetch()
    {
        Fetch fetch = new Fetch(List.of(A, B), BLOCK_SIZE, A::equals);
        fetch.advance();
        assertEquals(Set.of(A), fetch.asked());

        fetch.expireAndAdvance();
        assertFalse("block must wait in toRetry for B", fetch.future().isDone());

        for (ShortMutationId id : fetch.sentTo(A))
            fetch.coordinator.onWrite(id);

        fetch.advance();
        assertTrue("fetch must succeed once all mutations arrive", fetch.future().isSuccess());
    }

    @Test
    public void rapidCompletionsDoNotBlacklistFlappingPeer()
    {
        Set<InetAddressAndPort> down = new HashSet<>();
        Fetch fetch = new Fetch(List.of(A, B), BLOCK_SIZE * 8, e -> !down.contains(e));

        down.add(B);
        fetch.advance();
        assertEquals(Set.of(A), fetch.asked());

        for (int b = 0; b < 6; b++)
        {
            List<ShortMutationId> sent = new ArrayList<>(fetch.sentTo(A));
            for (ShortMutationId id : sent)
                fetch.coordinator.onWrite(id);
            fetch.advance();
        }

        assertFalse("B must not be blacklisted by advances during A's completions", fetch.future().isDone());

        down.clear();
        fetch.advance();
        assertTrue("B must be assigned blocks once alive", fetch.asked().contains(B));
    }

    @Test
    public void timedOutPeerReceivesProbationUntilCompletion()
    {
        DatabaseDescriptor.getMutationTrackingConfig().recovery_concurrent_blocks_per_peer = 2;
        Fetch fetch = new Fetch(List.of(A), BLOCK_SIZE * 8);

        fetch.advance();
        assertEquals("A must receive 2 concurrent blocks initially", 2 * BLOCK_SIZE, fetch.idsSentTo(A));

        fetch.expireAndAdvance();

        assertEquals("probation must restrict A to 1 concurrent block", 3 * BLOCK_SIZE, fetch.idsSentTo(A));

        List<ShortMutationId> allSent = fetch.sentTo(A);
        List<ShortMutationId> activeBlock = allSent.subList(2 * BLOCK_SIZE, 3 * BLOCK_SIZE);
        for (ShortMutationId id : activeBlock)
            fetch.coordinator.onWrite(id);
        fetch.advance();

        assertEquals("clearing probation must restore full concurrency of 2 blocks",
                     5 * BLOCK_SIZE, fetch.idsSentTo(A));
    }

    @Test
    public void allSourcesPermanentlyDownTimesOutAtDeadline()
    {
        Fetch fetch = new Fetch(List.of(A, B), BLOCK_SIZE, e -> false);

        fetch.advance();
        assertFalse("fetch must wait for candidates before deadline", fetch.future().isDone());

        fetch.expireProgressAndAdvance();
        assertTrue("fetch must fail once deadline passes without progress", fetch.future().isDone());
        RecoveryJob.Incomplete incomplete = fetch.incomplete();
        assertSame(RecoveryJob.FailureReason.FETCH_TIMEOUT, incomplete.reason);
        assertTrue(incomplete.detail.contains("no participant remains"));
    }

    private static class Fetch
    {
        final RecoveryFetchCoordinator coordinator;
        private final Map<InetAddressAndPort, List<ShortMutationId>> sent = new HashMap<>();
        private Set<InetAddressAndPort> seenBefore = Set.of();

        Fetch(List<InetAddressAndPort> candidates, int ids)
        {
            this(candidates, ids, e -> true);
        }

        Fetch(List<InetAddressAndPort> candidates, int ids, Predicate<InetAddressAndPort> isAlive)
        {
            ShardMetadata shard = new ShardMetadata(KEYSPACE, 1L, range(), new Participants(Arrays.asList(1, 2, 3)),
                                                   ShardState.SEALED, Participants.EMPTY);
            RecoveryInfo info = RecoveryInfo.forTesting(true, missing(ids), Participants.EMPTY);
            coordinator = new RecoveryFetchCoordinator(shard, info, new ArrayList<>(candidates), missing(ids),
                                                      this::record, isAlive);
        }

        private void record(InetAddressAndPort peer, Offsets.Immutable offsets)
        {
            List<ShortMutationId> ids = sent.computeIfAbsent(peer, p -> new ArrayList<>());
            for (ShortMutationId id : offsets)
                ids.add(id);
        }

        void advance()
        {
            seenBefore = Set.copyOf(sent.keySet());
            coordinator.advance();
        }

        void expireAndAdvance()
        {
            seenBefore = Set.copyOf(sent.keySet());
            RecoveryFetchCoordinator.TestAccessor.expireActiveBlocks(coordinator);
            coordinator.advance();
        }

        void expireProgressAndAdvance()
        {
            seenBefore = Set.copyOf(sent.keySet());
            RecoveryFetchCoordinator.TestAccessor.expireLastProgress(coordinator);
            coordinator.advance();
        }

        Set<InetAddressAndPort> asked()
        {
            return Set.copyOf(sent.keySet());
        }

        Set<InetAddressAndPort> askedSince()
        {
            Set<InetAddressAndPort> since = new HashSet<>(sent.keySet());
            since.removeAll(seenBefore);
            return since;
        }

        int idsSentTo(InetAddressAndPort peer)
        {
            return sentTo(peer).size();
        }

        List<ShortMutationId> sentTo(InetAddressAndPort peer)
        {
            return sent.getOrDefault(peer, List.of());
        }

        org.apache.cassandra.utils.concurrent.Future<RecoveryInfo> future()
        {
            return coordinator.future();
        }

        RecoveryJob.Incomplete incomplete()
        {
            Throwable cause = future().cause();
            assertTrue("expected an IncompleteException, got " + cause,
                       cause instanceof RecoveryJob.IncompleteException);
            return ((RecoveryJob.IncompleteException) cause).incomplete;
        }
    }

    private static Log2OffsetsMap.Immutable missing(int ids)
    {
        Log2OffsetsMap.Immutable.Builder builder = new Log2OffsetsMap.Immutable.Builder();
        for (int i = 0; i < ids; i++)
            builder.add(new ShortMutationId(CoordinatorLogId.asLong(1, 1), i + 1));
        return builder.build();
    }

    private static Range<Token> range()
    {
        return new Range<>(new Murmur3Partitioner.LongToken(Long.MIN_VALUE),
                           new Murmur3Partitioner.LongToken(Long.MAX_VALUE));
    }

    private static InetAddressAndPort endpoint(int lastOctet)
    {
        try
        {
            return InetAddressAndPort.getByName("127.0.0." + lastOctet);
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }
}
