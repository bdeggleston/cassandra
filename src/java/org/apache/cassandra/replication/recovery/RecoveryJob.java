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
import java.util.Collections;
import java.util.List;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.replication.MutationTrackingService;
import org.apache.cassandra.replication.MutationTrackingService.ShardDiff;
import org.apache.cassandra.replication.ShardMetadata;
import org.apache.cassandra.replication.recovery.RangeRecovery.StripNotImplementedException;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.FutureCombiner;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static java.lang.String.format;

/**
 * Recovers one shard generation: discovers its sealed ID set, fetches missing IDs, strips extra IDs, and seals locally.
 */
public class RecoveryJob
{
    private static final Logger logger = LoggerFactory.getLogger(RecoveryJob.class);

    public enum FailureReason
    {
        FETCH_TIMEOUT, // required mutations from the sealed set weren't received when the fetch deadline passed.
        SEALING,  // a peer has not finished sealing this shard
        INCONCLUSIVE,  // we couldn't get recovery information from peers
        ERROR  // unexpected exception during recovery
    }

    public abstract static class Result
    {
        public final ShardMetadata generation;
        public final List<InetAddressAndPort> unreachable;

        private Result(ShardMetadata generation, List<InetAddressAndPort> unreachable)
        {
            this.generation = generation;
            this.unreachable = List.copyOf(unreachable);
        }

        public boolean isRecovered()
        {
            return this instanceof Recovered;
        }

        public Recovered asRecovered()
        {
            if (!isRecovered())
                throw new IllegalStateException();
            return (Recovered) this;
        }

        public boolean isIncomplete()
        {
            return this instanceof Incomplete;
        }

        public Incomplete asIncomplete()
        {
            if (!isIncomplete())
                throw new IllegalStateException();
            return (Incomplete) this;
        }

        static Result recovered(ShardMetadata generation, List<InetAddressAndPort> unreachable)
        {
            return new Recovered(generation, unreachable);
        }

        static Incomplete incomplete(ShardMetadata generation, FailureReason reason, String detail,
                                 List<InetAddressAndPort> unreachable)
        {
            return new Incomplete(generation, reason, detail, null, unreachable);
        }

        static Incomplete error(ShardMetadata generation, Throwable cause, List<InetAddressAndPort> unreachable)
        {
            return new Incomplete(generation, FailureReason.ERROR, String.valueOf(cause), cause, unreachable);
        }

        static boolean isRecovered(List<RecoveryJob.Result> results)
        {
            for (RecoveryJob.Result result : results)
                if (!result.isRecovered())
                    return false;
            return true;
        }

        @VisibleForTesting
        public static Result forTesting(ShardMetadata generation, @Nullable FailureReason reason)
        {
            return forTesting(generation, reason, Collections.emptyList());
        }

        @VisibleForTesting
        public static Result forTesting(ShardMetadata generation, @Nullable FailureReason reason,
                                        List<InetAddressAndPort> unreachable)
        {
            return reason == null
                   ? recovered(generation, unreachable)
                   : new Incomplete(generation, reason, "for testing",
                                    reason == FailureReason.ERROR ? new RuntimeException("recovery defect") : null,
                                    unreachable);
        }
    }

    public static final class Recovered extends Result
    {
        private Recovered(ShardMetadata generation, List<InetAddressAndPort> unreachable)
        {
            super(generation, unreachable);
        }

        @Override
        public String toString()
        {
            return "recovered " + generation;
        }
    }

    public static final class Incomplete extends Result
    {
        public final FailureReason reason;

        public final String detail;

        @Nullable
        public final Throwable cause;

        private Incomplete(ShardMetadata generation, FailureReason reason, String detail, @Nullable Throwable cause,
                           List<InetAddressAndPort> unreachable)
        {
            super(generation, unreachable);
            this.reason = reason;
            this.detail = detail;
            this.cause = cause;
        }

        @Override
        public String toString()
        {
            return reason + " " + generation + " (" + detail + ')';
        }

        public boolean isError()
        {
            return reason == FailureReason.ERROR;
        }
    }

    /** Carries an {@link Incomplete} outcome through the promise chain; unwrapped in {@link #completeFrom}. */
    public static class IncompleteException extends RuntimeException
    {
        final Incomplete incomplete;

        public IncompleteException(Incomplete incomplete)
        {
            super(incomplete.toString(), null, false, false);
            this.incomplete = incomplete;
        }
    }

    @VisibleForTesting
    public interface Peers
    {
        List<InetAddressAndPort> candidates(ShardMetadata shard);

        Future<RecoveryInfo> ask(ShardMetadata shard, InetAddressAndPort peer);
    }

    private static final Peers MESSAGING = new Peers()
    {
        @Override
        public List<InetAddressAndPort> candidates(ShardMetadata shard)
        {
            return RecoveryCandidates.forGeneration(ClusterMetadata.current(), shard);
        }

        @Override
        public Future<RecoveryInfo> ask(ShardMetadata shard, InetAddressAndPort peer)
        {
            return RecoveryInfo.requestFrom(shard, peer);
        }
    };

    private final ShardMetadata shard;
    private final Peers peers;

    private final AsyncPromise<Result> result = new AsyncPromise<>();
    private final List<InetAddressAndPort> unreachable = new ArrayList<>();

    RecoveryJob(ShardMetadata shard)
    {
        this(shard, MESSAGING);
    }

    @VisibleForTesting
    RecoveryJob(ShardMetadata shard, Peers peers)
    {
        this.shard = shard;
        this.peers = peers;
    }

    ShardMetadata shard()
    {
        return shard;
    }

    Future<Result> result()
    {
        return result;
    }

    public static long fetchTimeoutMillis()
    {
        return DatabaseDescriptor.getMutationTrackingConfig().recovery_fetch_timeout.toMilliseconds();
    }

    public static int chunkSize()
    {
        return DatabaseDescriptor.getMutationTrackingConfig().recovery_fetch_block_size;
    }

    public static int concurrentFetches()
    {
        return DatabaseDescriptor.getMutationTrackingConfig().recovery_concurrent_blocks_per_peer;
    }

    void start()
    {
        try
        {
            discoverSealedOffsets().flatMap(this::beginReconciliation)
                                   .addCallback((recoveryInfo, failure) -> {
                                       if (failure != null)
                                       {
                                           completeFrom(failure);
                                           return;
                                       }

                                       logger.info("Completed recovery work for {}", shard);
                                       complete(Result.recovered(shard, unreachable));
                                   });
        }
        catch (Throwable t)
        {
            completeFrom(t);
        }
    }

    @VisibleForTesting
    void completeFrom(Throwable failure)
    {
        for (Throwable t = failure; t != null; t = t.getCause())
        {
            if (t instanceof IncompleteException)
            {
                complete(((IncompleteException) t).incomplete);
                return;
            }
        }

        logger.error("Failed to recover {}", shard, failure);
        complete(Result.error(shard, failure, unreachable));
    }

    /**
     * Fetch sealed offsets from other nodes on shard. Retries if contacts aren't available
     */
    class Discover extends AsyncPromise<RecoveryInfo>
    {
        private final List<InetAddressAndPort> candidates;
        int disclaimed = 0;
        int contacted = 0;


        public Discover()
        {
            candidates = new ArrayList<>(peers.candidates(shard));
        }

        void start()
        {
            advance();
        }

        synchronized void advance()
        {
            if (candidates.isEmpty())
            {
                String detail = contacted == 0
                                ? "no participant was eligible to ask"
                                : format("%d participant(s) asked: %d unreachable, %d did not hold it",
                                         contacted, unreachable.size(), disclaimed);
                logger.warn("Could not establish what this node owes for {}: {}", shard, detail);
                tryFailure(new IncompleteException(Result.incomplete(shard, FailureReason.INCONCLUSIVE, detail, unreachable)));
                return;
            }

            InetAddressAndPort peer = candidates.remove(0);
            contacted++;
            peers.ask(shard, peer).addCallback((info, throwable) -> callback(peer, info, throwable));
        }

        synchronized void callback(InetAddressAndPort peer, RecoveryInfo info, Throwable throwable)
        {
            if (throwable != null)
            {
                unreachable.add(peer);
                logger.warn("Failed to ask {} about {}", peer, shard, throwable);
                advance();
                return;
            }

            if (!info.known)
            {
                logger.debug("{} does not report {} as owed by this node", peer, shard);
                disclaimed++;
                advance();
                return;
            }

            if (info.isSealing())
            {
                // Shard is not sealed yet, so there is no sealed set to recover against.
                tryFailure(new IncompleteException(Result.incomplete(shard, FailureReason.SEALING, "a participant has not finished sealing it", unreachable)));
                return;
            }

            trySuccess(info);
        }
    }

    static class StripExtraneous extends AsyncPromise<RecoveryInfo>
    {
        private final ShardMetadata shard;
        private final RecoveryInfo recoveryInfo;
        private final ShardDiff diff;

        public StripExtraneous(ShardMetadata shard, RecoveryInfo recoveryInfo, ShardDiff diff)
        {
            this.shard = shard;
            this.recoveryInfo = recoveryInfo;
            this.diff = diff;
        }

        void start()
        {
            tryFailure(new StripNotImplementedException(shard, diff.extraCount));
        }

        static Future<RecoveryInfo> start(ShardMetadata shard, RecoveryInfo recoveryInfo, ShardDiff diff)
        {
            if (diff.extraCount <= 0)
                return ImmediateFuture.success(recoveryInfo);

            StripExtraneous strip = new StripExtraneous(shard, recoveryInfo, diff);
            strip.start();
            return strip;
        }
    }

    Future<RecoveryInfo> discoverSealedOffsets()
    {
        Discover discover = new Discover();
        discover.start();
        return discover;
    }

    private Future<RecoveryInfo> beginReconciliation(RecoveryInfo info)
    {

        MutationTrackingService service = MutationTrackingService.instance();
        ShardDiff diff = service.diffAgainstSealedSet(shard, info.sealedSet);
        if (diff == null)
            throw new IllegalStateException(format("No local copy of %s, which this node identified as needing recovery",
                                                   shard));

        Future<RecoveryInfo> strip = StripExtraneous.start(shard, info, diff);
        Future<RecoveryInfo> fetch = RecoveryFetchCoordinator.start(info, ClusterMetadata.current(), shard, diff);

        return FutureCombiner.allOf(strip, fetch).map(result -> result.get(0));
    }

    private void complete(Result outcome)
    {
        result.trySuccess(outcome);
    }

    @Override
    public String toString()
    {
        return "RecoveryJob{" + shard + '}';
    }

    @VisibleForTesting
    public static class TestAccessor
    {
        public static RecoveryJob create(ShardMetadata shard, Peers peers)
        {
            return new RecoveryJob(shard, peers);
        }

        public static RecoveryPlan.Result recoverRange(String keyspace, Range<Token> range, RecoveryJob job)
        {
            RecoveryPlan plan = new RecoveryPlan(keyspace, range);
            plan.dependsOn(job);
            plan.begin();
            job.start();
            return plan.awaitResult();
        }
    }
}
