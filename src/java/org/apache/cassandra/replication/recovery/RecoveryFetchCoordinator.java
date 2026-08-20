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
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;

import org.agrona.collections.Int2ObjectHashMap;
import org.agrona.collections.Object2IntHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.replication.ActiveLogReconciler;
import org.apache.cassandra.replication.IncomingMutations;
import org.apache.cassandra.replication.Log2OffsetsMap;
import org.apache.cassandra.replication.MutationTrackingService;
import org.apache.cassandra.replication.MutationTrackingService.ShardDiff;
import org.apache.cassandra.replication.Offsets;
import org.apache.cassandra.replication.PullMutationsRequest;
import org.apache.cassandra.replication.ShardMetadata;
import org.apache.cassandra.replication.ShortMutationId;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Coordinates the fetching of missing mutations as part of recovery. Since there can be a lot of mutations that
 * need to be fetched, they're grouped into chunks and requests are balanced across the live, unexcluded peers.
 *
 * We monitor incoming mutations to track completion and timeout chunks based on the period of time passed since
 * the last relevant mutation was received.
 */
class RecoveryFetchCoordinator implements IncomingMutations.PersistentListener
{
    private static final Logger logger = LoggerFactory.getLogger(RecoveryFetchCoordinator.class);

    private static final long ADVANCE_INTERVAL_MIN_MILLIS = 100;
    private static final long ADVANCE_INTERVAL_MAX_MILLIS = 2_000;
    private static final int MAX_TIMEOUTS_PER_HOST = 5;

    public static long fetchTimeoutNanos()
    {
        return DatabaseDescriptor.getMutationTrackingConfig().recovery_fetch_timeout.to(NANOSECONDS);
    }

    public static int blockSize()
    {
        return DatabaseDescriptor.getMutationTrackingConfig().recovery_fetch_block_size;
    }

    public static int concurrentBlocksPerPeer()
    {
        return DatabaseDescriptor.getMutationTrackingConfig().recovery_concurrent_blocks_per_peer;
    }

    static class FetchBlock
    {
        final int blockId;
        final InetAddressAndPort peer;
        long lastReceived = Clock.Global.nanoTime();
        final Set<ShortMutationId> pending;
        final ImmutableSet<InetAddressAndPort> previousPeers;

        FetchBlock(int blockId, InetAddressAndPort peer, Set<ShortMutationId> pending, ImmutableSet<InetAddressAndPort> previousPeers)
        {
            this.blockId = blockId;
            this.peer = peer;
            this.pending = pending;
            this.previousPeers = previousPeers;
        }

        FetchBlock(int blockId, InetAddressAndPort peer, Set<ShortMutationId> pending)
        {
            this(blockId, peer, pending, ImmutableSet.of());
        }

        boolean onReceive(ShortMutationId mutationId)
        {
            if (pending.remove(mutationId))
                lastReceived = Clock.Global.nanoTime();

            return pending.isEmpty();
        }

        boolean isComplete()
        {
            return pending.isEmpty();
        }

        boolean hasTimedOut()
        {
            long deadline = lastReceived + fetchTimeoutNanos();
            return Clock.Global.nanoTime() - deadline >= 0;
        }

        boolean canRetryOn(InetAddressAndPort endpoint)
        {
            if (peer.equals(endpoint))
                return false;

            return !previousPeers.contains(endpoint);
        }

        FetchBlock retryOn(int blockId, InetAddressAndPort peer)
        {
            ImmutableSet<InetAddressAndPort> previous = ImmutableSet.<InetAddressAndPort>builder()
                                                                    .addAll(previousPeers)
                                                                    .add(this.peer)
                                                                    .build();
            return new FetchBlock(blockId, peer, pending, previous);
        }

        Log2OffsetsMap.Immutable getPendingOffsetMap()
        {
            Log2OffsetsMap.Immutable.Builder builder = new Log2OffsetsMap.Immutable.Builder();
            pending.forEach(id -> builder.add(id));
            return builder.build();
        }

        void makeRequests(PullSender sender)
        {
            for (Offsets offsets : getPendingOffsetMap().offsets())
                sender.send(peer, Offsets.Immutable.copy(offsets));
        }

    }

    @VisibleForTesting
    interface PullSender
    {
        void send(InetAddressAndPort peer, Offsets.Immutable offsets);
    }

    private static void sendPull(InetAddressAndPort peer, Offsets.Immutable offsets)
    {
        // Use RECOVERY priority so bulk fetches do not starve live traffic.
        PullMutationsRequest request = new PullMutationsRequest(offsets, ActiveLogReconciler.Priority.RECOVERY);
        MessagingService.instance().send(Message.out(Verb.MT_PULL_MUTATIONS_REQ, request), peer);
    }

    private final RecoveryInfo recoveryInfo;
    private final List<InetAddressAndPort> candidates;
    private final Iterator<ShortMutationId> toFetch;
    private final AsyncPromise<RecoveryInfo> future = new AsyncPromise<>();

    private int nextBlockId = 0;
    private final Int2ObjectHashMap<FetchBlock> activeBlocks = new Int2ObjectHashMap<>();
    private final List<FetchBlock> toRetry = new ArrayList<>();
    private final List<FetchBlock> notCompletable = new ArrayList<>();

    private final Object2IntHashMap<InetAddressAndPort> blocksPerHost = new Object2IntHashMap<>(0);
    private final Object2IntHashMap<InetAddressAndPort> timeoutsPerHost = new Object2IntHashMap<>(0);
    private final Set<InetAddressAndPort> unreachableHosts = new HashSet<>();

    private final HashMap<ShortMutationId, FetchBlock> idToBlockIndex = new HashMap<>();

    private long advanceIntervalMillis = ADVANCE_INTERVAL_MIN_MILLIS;
    private long lastProgressNanos = Clock.Global.nanoTime();

    private final ShardMetadata shard;
    private final PullSender sender;
    private final Predicate<InetAddressAndPort> isAlive;

    public RecoveryFetchCoordinator(ShardMetadata shard,
                                    RecoveryInfo recoveryInfo,
                                    List<InetAddressAndPort> candidates,
                                    Log2OffsetsMap.Immutable toFetch)
    {
        this(shard, recoveryInfo, candidates, toFetch,
             RecoveryFetchCoordinator::sendPull, FailureDetector.instance::isAlive);
    }

    @VisibleForTesting
    RecoveryFetchCoordinator(ShardMetadata shard,
                             RecoveryInfo recoveryInfo,
                             List<InetAddressAndPort> candidates,
                             Log2OffsetsMap.Immutable toFetch,
                             PullSender sender,
                             Predicate<InetAddressAndPort> isAlive)
    {
        this.shard = shard;
        this.recoveryInfo = recoveryInfo;
        this.candidates = candidates;
        this.sender = sender;
        this.isAlive = isAlive;

        this.toFetch = new AbstractIterator<>()
        {
            final List<Offsets.Immutable> offsets = new ArrayList<>(toFetch.offsets());
            Iterator<ShortMutationId> current = null;

            @Override
            protected ShortMutationId computeNext()
            {
                for (;;)
                {
                    if (current == null)
                    {
                        if (offsets.isEmpty())
                            return endOfData();

                        Offsets.Immutable head = offsets.remove(0);
                        current = head.iterator();
                    }

                    if (!current.hasNext())
                    {
                        current = null;
                        continue;
                    }

                    return current.next();
                }
            }
        };
    }

    private static int increment(Object2IntHashMap<InetAddressAndPort> map, InetAddressAndPort endpoint)
    {
        int next = map.getValue(endpoint) + 1;
        map.put(endpoint, next);

        return next;
    }

    private static int decrement(Object2IntHashMap<InetAddressAndPort> map, InetAddressAndPort endpoint)
    {
        int next = Math.max(0, map.getValue(endpoint) - 1);
        if (next == 0)
            map.remove(endpoint);
        else
            map.put(endpoint, next);
        return next;
    }

    public synchronized void start()
    {
        try
        {
            MutationTrackingService.instance().registerPersistentMutationListener(this);
            tryAdvance();
            scheduleAdvance();
        }
        catch (Throwable t)
        {
            completeFailure(t);
        }
    }

    public static Future<RecoveryInfo> start(RecoveryInfo recoveryInfo, ClusterMetadata metadata, ShardMetadata shard, ShardDiff diff)
    {
        if (diff.missingCount <= 0)
            return ImmediateFuture.success(recoveryInfo);

        List<InetAddressAndPort> candidates = RecoveryCandidates.forGeneration(metadata, shard);
        RecoveryFetchCoordinator coordinator = new RecoveryFetchCoordinator(shard, recoveryInfo, candidates, diff.missing);
        coordinator.start();
        return coordinator.future();
    }

    private void scheduleAdvance()
    {
        ScheduledExecutors.nonPeriodicTasks.schedule(this::tryAdvance, advanceIntervalMillis, MILLISECONDS);
    }

    private boolean canAssignBlockTo(InetAddressAndPort endpoint)
    {
        int limit = timeoutsPerHost.getValue(endpoint) > 0
                    ? 1
                    : concurrentBlocksPerPeer();
        return blocksPerHost.getValue(endpoint) < limit;
    }

    private List<InetAddressAndPort> orderedCandidates()
    {
        List<InetAddressAndPort> ordered = new ArrayList<>(candidates);
        ordered.sort(Comparator.comparingInt(timeoutsPerHost::getValue));
        return ordered;
    }

    private void recordAndRequestNewBlock(FetchBlock block)
    {
        activeBlocks.put(block.blockId, block);
        block.pending.forEach(id -> idToBlockIndex.put(id, block));

        increment(blocksPerHost, block.peer);

        block.makeRequests(sender);
    }

    private FetchBlock maybeAssignRetryTo(InetAddressAndPort endpoint)
    {
        for (int i=0; i<toRetry.size(); i++)
        {
            FetchBlock block = toRetry.get(i);

            if (block.canRetryOn(endpoint))
            {
                return toRetry.remove(i).retryOn(nextBlockId++, endpoint);
            }
        }
        return null;
    }

    private FetchBlock maybeCreateNextBlock(InetAddressAndPort endpoint)
    {
        Set<ShortMutationId> pending = new HashSet<>();
        int maxSize = blockSize();
        for (int i=0; i<maxSize && toFetch.hasNext(); i++)
            pending.add(toFetch.next());

        if (pending.isEmpty())
            return null;

        return new FetchBlock(nextBlockId++, endpoint, pending);
    }

    private void incrementTimeout(InetAddressAndPort peer)
    {
        int next = increment(timeoutsPerHost, peer);
        if (next > MAX_TIMEOUTS_PER_HOST)
            unreachableHosts.add(peer);
    }

    private void cleanup()
    {
        MutationTrackingService.instance().unregisterPersistentMutationListener(this);
    }

    private void completeSuccess()
    {
        future.trySuccess(recoveryInfo);
        cleanup();
    }

    private void completeFailure(Throwable throwable)
    {
        future.tryFailure(throwable);
        cleanup();
    }

    private void completeTerminal()
    {
        if (notCompletable.isEmpty())
        {
            completeSuccess();
            return;
        }

        completeFailure(incomplete(format("%d id(s) could not be fetched from any participant", outstandingIds())));
    }

    private RecoveryJob.IncompleteException incomplete(String detail)
    {
        logger.warn("Recovery fetch for {} cannot complete: {}", shard, detail);
        List<InetAddressAndPort> unreachable = candidates.stream()
                                                         .filter(c -> unreachableHosts.contains(c) || !isAlive.test(c))
                                                         .collect(Collectors.toList());
        return new RecoveryJob.IncompleteException(RecoveryJob.Result.incomplete(shard, RecoveryJob.FailureReason.FETCH_TIMEOUT, detail, unreachable));
    }

    private int outstandingIds()
    {
        int count = 0;
        for (FetchBlock block : activeBlocks.values())
            count += block.pending.size();
        for (FetchBlock block : toRetry)
            count += block.pending.size();
        for (FetchBlock block : notCompletable)
            count += block.pending.size();
        return count;
    }

    private boolean isRetryable(FetchBlock block)
    {
        for (InetAddressAndPort candidate : candidates)
        {
            if (!unreachableHosts.contains(candidate) && block.canRetryOn(candidate))
                return true;
        }
        return false;
    }

    @VisibleForTesting
    synchronized void advance()
    {
        if (future.isDone())
            return;

        List<FetchBlock> completed = new ArrayList<>();
        List<FetchBlock> timedOut = new ArrayList<>();
        for (FetchBlock block : activeBlocks.values())
        {
            if (block.isComplete())
                completed.add(block);
            else if (block.hasTimedOut())
                timedOut.add(block);
        }

        for (FetchBlock block : completed)
        {
            retireBlock(block, false);
        }

        Set<InetAddressAndPort> toPenalize = new HashSet<>();
        for (FetchBlock block : timedOut)
        {
            retireBlock(block, true);
            toRetry.add(block);
            toPenalize.add(block.peer);
        }

        toPenalize.forEach(this::incrementTimeout);

        toRetry.removeIf(FetchBlock::isComplete);

        if (toRetry.isEmpty() && !toFetch.hasNext())
        {
            if (activeBlocks.isEmpty())
                completeTerminal();
            return;
        }

        // False only when all peers are unreachable.
        boolean isCompleteable = false;

        for (InetAddressAndPort endpoint : orderedCandidates())
        {
            if (unreachableHosts.contains(endpoint))
                continue;

            isCompleteable = true;

            if (!isAlive.test(endpoint))
                continue;

            while (canAssignBlockTo(endpoint))
            {
                FetchBlock block = maybeAssignRetryTo(endpoint);

                if (block == null)
                    block = maybeCreateNextBlock(endpoint);

                if (block == null)
                    break;

                recordAndRequestNewBlock(block);
            }
        }

        // Record unretriable blocks, but continue fetching remaining blocks.
        for (Iterator<FetchBlock> iter = toRetry.iterator(); iter.hasNext(); )
        {
            FetchBlock block = iter.next();
            if (!isRetryable(block))
            {
                logger.info("No participant remains that can be asked for the {} id(s) of block {} of {}",
                            block.pending.size(), block.blockId, shard);
                iter.remove();
                notCompletable.add(block);
            }
        }

        if (!isCompleteable)
        {
            completeFailure(incomplete(format("no participant remains that can serve %d id(s)%s", outstandingIds(),
                                              toFetch.hasNext() ? ", and further ids were never requested" : "")));
            return;
        }

        if (activeBlocks.isEmpty() && (!toRetry.isEmpty() || toFetch.hasNext()))
        {
            if (Clock.Global.nanoTime() - lastProgressNanos >= fetchTimeoutNanos())
            {
                completeFailure(incomplete(format("no participant remains that can serve %d id(s)%s", outstandingIds(),
                                                  toFetch.hasNext() ? ", and further ids were never requested" : "")));
                return;
            }
        }

        if (activeBlocks.isEmpty() && toRetry.isEmpty() && !toFetch.hasNext())
            completeTerminal();
    }

    private synchronized void tryAdvance()
    {
        if (future.isDone())
            return;

        advance();
        advanceIntervalMillis = Math.min(advanceIntervalMillis * 2, ADVANCE_INTERVAL_MAX_MILLIS);
        scheduleAdvance();
    }

    private void retireBlock(FetchBlock block, boolean timedOut)
    {
        decrement(blocksPerHost, block.peer);
        if (!timedOut)
        {
            // Clear timeout penalty after a successful block.
            timeoutsPerHost.remove(block.peer);
            unreachableHosts.remove(block.peer);
        }

        activeBlocks.remove(block.blockId);
    }

    @Override
    public synchronized void onWrite(ShortMutationId mutationId)
    {
        FetchBlock block = idToBlockIndex.remove(mutationId);
        if (block == null)
            return;

        lastProgressNanos = Clock.Global.nanoTime();

        if (block.onReceive(mutationId))
            ScheduledExecutors.nonPeriodicTasks.execute(this::advance);
    }

    public AsyncPromise<RecoveryInfo> future()
    {
        return future;
    }

    @VisibleForTesting
    public static class TestAccessor
    {
        public static void expireActiveBlocks(RecoveryFetchCoordinator coordinator)
        {
            synchronized (coordinator)
            {
                for (FetchBlock block : coordinator.activeBlocks.values())
                    block.lastReceived -= fetchTimeoutNanos();
            }
        }

        public static void expireLastProgress(RecoveryFetchCoordinator coordinator)
        {
            synchronized (coordinator)
            {
                coordinator.lastProgressNanos -= fetchTimeoutNanos();
            }
        }
    }
}
