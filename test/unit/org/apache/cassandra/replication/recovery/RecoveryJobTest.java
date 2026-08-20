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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.replication.Log2OffsetsMap;
import org.apache.cassandra.replication.Participants;
import org.apache.cassandra.replication.ShardMetadata;
import org.apache.cassandra.replication.ShardState;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class RecoveryJobTest
{
    private static final String KEYSPACE = "recovery_job_ks";
    private static final InetAddressAndPort PEER_1 = InetAddressAndPort.getByNameUnchecked("127.0.0.2");
    private static final InetAddressAndPort PEER_2 = InetAddressAndPort.getByNameUnchecked("127.0.0.3");
    private static final InetAddressAndPort PEER_3 = InetAddressAndPort.getByNameUnchecked("127.0.0.4");

    @Test
    public void aCarriedReasonSurvivesTheChain()
    {
        for (RecoveryJob.FailureReason reason : RecoveryJob.FailureReason.values())
        {
            RecoveryJob job = new RecoveryJob(shard());
            RecoveryJob.Incomplete carried = RecoveryJob.Result.incomplete(job.shard(), reason, "carried",
                                                                          Collections.emptyList());

            job.completeFrom(new RecoveryJob.IncompleteException(carried));

            RecoveryJob.Result result = job.result().syncUninterruptibly().getNow();
            assertTrue("must not be recorded as recovered", result.isIncomplete());
            assertSame("the reason the stage established must be the reason reported", reason,
                       result.asIncomplete().reason);
            assertEquals("carried", result.asIncomplete().detail);
        }
    }

    @Test
    public void aCarriedReasonSurvivesWrapping()
    {
        RecoveryJob job = new RecoveryJob(shard());
        RecoveryJob.Incomplete carried = RecoveryJob.Result.incomplete(job.shard(), RecoveryJob.FailureReason.SEALING,
                                                                      "a participant has not finished sealing it",
                                                                      Collections.emptyList());

        job.completeFrom(new RuntimeException("stage failed", new RecoveryJob.IncompleteException(carried)));

        RecoveryJob.Result result = job.result().syncUninterruptibly().getNow();
        assertSame(RecoveryJob.FailureReason.SEALING, result.asIncomplete().reason);
    }

    @Test
    public void anUncarriedThrowBecomesAnError()
    {
        RecoveryJob job = new RecoveryJob(shard());
        RangeRecovery.StripNotImplementedException strip = stripFailure(job.shard());

        job.completeFrom(strip);

        RecoveryJob.Incomplete result = job.result().syncUninterruptibly().getNow().asIncomplete();
        assertSame(RecoveryJob.FailureReason.ERROR, result.reason);
        assertSame("the cause must be kept, since it is what the operator is shown", strip, result.cause);
    }

    @Test
    public void discoveryPassesOverUnreachableAndDisclaimingParticipants()
    {
        RecoveryInfo sealed = sealedAnswer();
        ScriptedPeers peers = new ScriptedPeers().unreachable(PEER_1)
                                                 .answer(PEER_2, RecoveryInfo.unknownShard())
                                                 .answer(PEER_3, sealed);

        Future<RecoveryInfo> discovered = new RecoveryJob(shard(), peers).discoverSealedOffsets();

        assertSame(sealed, discovered.getNow());
        assertEquals(List.of(PEER_1, PEER_2, PEER_3), peers.asked);
    }

    @Test
    public void aParticipantStillSealingEndsDiscovery()
    {
        ScriptedPeers peers = new ScriptedPeers().unreachable(PEER_1)
                                                 .answer(PEER_2, RecoveryInfo.unsealedShard())
                                                 .answer(PEER_3, sealedAnswer());

        RecoveryJob.Incomplete incomplete = discoveryFailure(new RecoveryJob(shard(), peers));

        assertSame(RecoveryJob.FailureReason.SEALING, incomplete.reason);
        assertEquals("the participant that finished sealing must not be asked", List.of(PEER_1, PEER_2), peers.asked);
        assertEquals(List.of(PEER_1), incomplete.unreachable);
    }

    @Test
    public void inconclusiveDiscoveryReportsWhyEachParticipantFailed()
    {
        ScriptedPeers peers = new ScriptedPeers().unreachable(PEER_1)
                                                 .answer(PEER_2, RecoveryInfo.unknownShard());

        RecoveryJob.Incomplete incomplete = discoveryFailure(new RecoveryJob(shard(), peers));

        assertSame(RecoveryJob.FailureReason.INCONCLUSIVE, incomplete.reason);
        assertEquals("2 participant(s) asked: 1 unreachable, 1 did not hold it", incomplete.detail);
        assertEquals(List.of(PEER_1), incomplete.unreachable);
        assertNull("an inconclusive discovery is not a defect", incomplete.cause);
    }

    @Test
    public void discoveryWithNoCandidateIsInconclusive()
    {
        ScriptedPeers peers = new ScriptedPeers();

        RecoveryJob.Incomplete incomplete = discoveryFailure(new RecoveryJob(shard(), peers));

        assertSame(RecoveryJob.FailureReason.INCONCLUSIVE, incomplete.reason);
        assertEquals("no participant was eligible to ask", incomplete.detail);
        assertTrue(peers.asked.isEmpty());
    }

    private static RecoveryJob.Incomplete discoveryFailure(RecoveryJob job)
    {
        Future<RecoveryInfo> discovered = job.discoverSealedOffsets();
        assertTrue("discovery must have failed, not " + discovered.getNow(),
                   discovered.cause() instanceof RecoveryJob.IncompleteException);
        return ((RecoveryJob.IncompleteException) discovered.cause()).incomplete;
    }

    private static RecoveryInfo sealedAnswer()
    {
        return RecoveryInfo.sealed(new Log2OffsetsMap.Immutable.Builder().build(), Participants.EMPTY);
    }

    private static class ScriptedPeers implements RecoveryJob.Peers
    {
        private final Map<InetAddressAndPort, Future<RecoveryInfo>> answers = new LinkedHashMap<>();
        final List<InetAddressAndPort> asked = new ArrayList<>();

        ScriptedPeers answer(InetAddressAndPort peer, RecoveryInfo info)
        {
            answers.put(peer, ImmediateFuture.success(info));
            return this;
        }

        ScriptedPeers unreachable(InetAddressAndPort peer)
        {
            answers.put(peer, ImmediateFuture.failure(new RuntimeException("no response from " + peer)));
            return this;
        }

        @Override
        public List<InetAddressAndPort> candidates(ShardMetadata shard)
        {
            return new ArrayList<>(answers.keySet());
        }

        @Override
        public Future<RecoveryInfo> ask(ShardMetadata shard, InetAddressAndPort peer)
        {
            asked.add(peer);
            return answers.get(peer);
        }
    }

    private static RangeRecovery.StripNotImplementedException stripFailure(ShardMetadata shard)
    {
        try
        {
            throw new RangeRecovery.StripNotImplementedException(shard, 3);
        }
        catch (RangeRecovery.StripNotImplementedException e)
        {
            return e;
        }
    }

    private static ShardMetadata shard()
    {
        Range<Token> range = new Range<>(new Murmur3Partitioner.LongToken(Long.MIN_VALUE),
                                         new Murmur3Partitioner.LongToken(Long.MAX_VALUE));
        return new ShardMetadata(KEYSPACE, 1L, range, new Participants(Arrays.asList(1, 2, 3)),
                                 ShardState.SEALED, Participants.EMPTY);
    }
}
