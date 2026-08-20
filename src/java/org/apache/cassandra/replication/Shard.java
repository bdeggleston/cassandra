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

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.agrona.collections.IntArrayList;
import org.jctools.maps.NonBlockingHashMap;
import org.jctools.maps.NonBlockingHashMapLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.replication.CoordinatorLog.CoordinatorLogPrimary;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;

import static java.lang.String.format;

public class Shard
{
    private static final Logger logger = LoggerFactory.getLogger(Shard.class);

    final int localNodeId;
    private final NodeId localNode;
    public final String keyspace;
    public final long sinceEpoch;
    public final Range<Token> range;
    public final Participants participants;
    private final LongSupplier logIdProvider;

    private final BiConsumer<Shard, CoordinatorLog> onNewLog;
    private final NonBlockingHashMapLong<CoordinatorLog> logs;

    @Nullable
    private volatile CoordinatorLogPrimary currentLocalLog;
    private volatile ShardState state = ShardState.ACTIVE;

    private volatile Participants excludedFromSeal = Participants.EMPTY;

    Shard(int localNodeId,
          String keyspace,
          long sinceEpoch,
          Range<Token> range,
          Participants participants,
          ShardState state,
          List<CoordinatorLog> logs,
          LongSupplier logIdProvider,
          BiConsumer<Shard, CoordinatorLog> onNewLog)
    {
        Preconditions.checkArgument(participants.contains(localNodeId));

        this.localNodeId = localNodeId;
        this.localNode = new NodeId(localNodeId);
        this.keyspace = keyspace;
        this.sinceEpoch = sinceEpoch;
        this.range = range;
        this.participants = participants;
        this.state = state;
        this.logIdProvider = logIdProvider;
        this.logs = new NonBlockingHashMapLong<>();
        this.onNewLog = onNewLog;
        for (CoordinatorLog log : logs)
        {
            this.logs.put(log.logId.asLong(), log);
            onNewLog.accept(Shard.this, log);
        }
        this.currentLocalLog = state == ShardState.ACTIVE ? createNewPrimaryLog() : null;
    }

    Shard(int localNodeId, String keyspace, long sinceEpoch, Range<Token> range, Participants participants, LongSupplier logIdProvider, BiConsumer<Shard, CoordinatorLog> onNewLog)
    {
        this(localNodeId, keyspace, sinceEpoch, range, participants, ShardState.ACTIVE, Collections.emptyList(), logIdProvider, onNewLog);
    }

    void forEachLog(Consumer<CoordinatorLog> consumer)
    {
        logs.values().forEach(consumer);
    }

    @Nullable
    public CoordinatorLogPrimary currentLocalLog()
    {
        return currentLocalLog;
    }

    Shard(int localNodeId,
          String keyspace,
          long sinceEpoch,
          Range<Token> range,
          Participants participants,
          NonBlockingHashMapLong<CoordinatorLog> logs,
          CoordinatorLog.CoordinatorLogPrimary currentLocalLog,
          LongSupplier logIdProvider,
          BiConsumer<Shard, CoordinatorLog> onNewLog)
    {
        this.localNodeId = localNodeId;
        this.localNode = new NodeId(localNodeId);
        this.keyspace = keyspace;
        this.sinceEpoch = sinceEpoch;
        this.range = range;
        this.participants = participants;
        this.logIdProvider = logIdProvider;
        this.logs = logs;
        this.onNewLog = onNewLog;
        this.currentLocalLog = currentLocalLog;
    }

    void forEachLog(BiConsumer<Shard, CoordinatorLog> callback)
    {
        logs.values().forEach(log -> callback.accept(this, log));
    }

    /**
     * Incremented before this shard allocates a MutationId.
     * Decremented once the id has been allocated and added to the pending writes set.
     * Used by shard sealing logic for drain() step.
     */
    private final AtomicInteger pendingIdAllocations = new AtomicInteger();
    private final NonBlockingHashMap<MutationId, Boolean> pendingLocalWrites = new NonBlockingHashMap<>();

    @Nonnull
    MutationId nextMutationId()
    {
        pendingIdAllocations.incrementAndGet();
        try
        {
            MutationId id = nextId();
            pendingLocalWrites.put(id, true);
            return id;
        }
        finally
        {
            pendingIdAllocations.decrementAndGet();
        }
    }

    /*
     * TODO (expected): drain() should handle tracked transfers as well (later)
     */
    @Nonnull
    MutationId nextTransferId()
    {
        return nextId();
    }

    @Nonnull
    MutationId nextId()
    {
        if (state != ShardState.ACTIVE)
            throw new IllegalStateException(format("%s cannot assign next id, state: %s", this, state));
        MutationId nextId = currentLocalLog.nextId();
        if (nextId == null)
            nextId = maybeRotateLocalLogAndGetNextId();
        logger.trace("Issuing next id {}", nextId);
        return nextId;
    }

    // if ids overflow, we need to rotate the local log
    synchronized private MutationId maybeRotateLocalLogAndGetNextId()
    {
        MutationId nextId = currentLocalLog.nextId();
        if (nextId != null) // another thread got to rotate before us
            return nextId;
        CoordinatorLogId oldLogId = currentLocalLog.logId;
        currentLocalLog = createNewPrimaryLog();
        logger.info("Rotated primary log for {}/{} from {} to {}", keyspace, range, oldLogId, currentLocalLog.logId);
        return currentLocalLog.nextId();
    }

    /**
     * Must be called at least once per {@code nextId()} invocation.
     */
    void completeLocalWrite(MutationId mutationId)
    {
        pendingLocalWrites.remove(mutationId);
    }

    void receivedWriteResponse(ShortMutationId mutationId, InetAddressAndPort fromHost)
    {
        int fromHostId = ClusterMetadata.current().directory.peerId(fromHost).id();
        getOrCreate(mutationId).receivedWriteResponse(mutationId, fromHostId);
    }

    void finishActivation(Bounds<Token> bounds, ActivationRequest activation)
    {
        getOrCreate(activation.transferId).finishActivation(bounds, activation);
    }

    void receivedActivationResponse(CoordinatedTransfer transfer, InetAddressAndPort onHost)
    {
        int onHostId = ClusterMetadata.current().directory.peerId(onHost).id();
        getOrCreate(transfer.id()).receivedActivationResponse(transfer, onHostId);
    }

    void updateReplicatedOffsets(List<? extends Offsets> offsets, boolean durable, InetAddressAndPort onHost)
    {
        // Ignore peer offset claims on sealed shards to avoid resurrecting sub-quorum mutations.
        if (isLocallySealed())
        {
            logger.trace("{} ignoring replicated offsets from {}: shard is sealed", this, onHost);
            return;
        }

        int onHostId = ClusterMetadata.current().directory.peerId(onHost).id();
        for (Offsets logOffsets : offsets)
            getOrCreate(logOffsets.logId()).updateReplicatedOffsets(logOffsets, durable, onHostId);
    }

    boolean startWriting(Mutation mutation)
    {
        return startWriting(mutation, false);
    }

    boolean startWriting(Mutation mutation, boolean isReplay)
    {
        // Replay applies committed mutations even on sealed shards.
        if (!isReplay && isLocallySealed())
        {
            logger.trace("{} refusing to start writing {}: shard is sealed", this, mutation.id());
            return false;
        }

        CoordinatorLog log = isReplay ? getOrCreateForReplay(mutation.id().logId()) : getOrCreate(mutation);
        return log.startWriting(mutation);
    }

    void finishWriting(Mutation mutation)
    {
        finishWriting(mutation, false);
    }

    void finishWriting(Mutation mutation, boolean isReplay)
    {
        CoordinatorLog log = isReplay ? getOrCreateForReplay(mutation.id().logId()) : getOrCreate(mutation);
        log.finishWriting(mutation);
        pendingLocalWrites.remove(mutation.id());
    }

    void addSummaryForKey(Token token, boolean includePending, MutationSummary.Builder builder)
    {
        // TODO (expected): this is a temporary solutions, which is racy *during* a topology change (SEALING -> SEALED transition);
        //      instead, should be gating on epochs after transition, decided by read coordinator;
        //      some of those additional TCM transitions are currently missing however (pending for unhappy path)
        if (isSealed())
            return;

        if (isLocallyExcluded(token))
            return;

        logs.forEach((id, log) -> {
            MutationSummary.CoordinatorSummary.Builder summaryBuilder = builder.builderForLog(log.logId);
            log.collectOffsetsFor(token, builder.tableId, includePending, summaryBuilder.unreconciled, summaryBuilder.reconciled);
        });
    }

    void addSummaryForRange(AbstractBounds<PartitionPosition> range, boolean includePending, MutationSummary.Builder builder)
    {
        // TODO (expected): this is a temporary solutions, which is racy *during* a topology change (SEALING -> SEALED transition);
        //      instead, should be gating on epochs after transition, decided by read coordinator
        //      some of those additional TCM transitions are currently missing however (pending for unhappy path)
        if (isSealed())
            return;

        if (isLocallyExcluded(range))
            return;

        logs.forEach((id, log) -> {
            MutationSummary.CoordinatorSummary.Builder summaryBuilder = builder.builderForLog(log.logId);
            log.collectOffsetsFor(range, builder.tableId, includePending, summaryBuilder.unreconciled, summaryBuilder.reconciled);
        });
    }

    private boolean isLocallyExcluded(Token token)
    {
        if (!RangeExclusions.isExcluded(ClusterMetadata.current(), keyspace, token, localNode))
            return false;

        logger.trace("{} contributing no summary for token {}: this node is excluded for it", this, token);
        return true;
    }

    private boolean isLocallyExcluded(AbstractBounds<PartitionPosition> bounds)
    {
        if (!RangeExclusions.isExcluded(ClusterMetadata.current(), keyspace, bounds, localNode))
            return false;

        logger.trace("{} contributing no summary for {}: this node is excluded for part of it", this, bounds);
        return true;
    }

    void collectLocallyMissingMutations(Offsets remoteOffsets, Log2OffsetsMap.Mutable into)
    {
        CoordinatorLog log = get(remoteOffsets.logId());
        log.collectLocallyMissingMutations(remoteOffsets, into);
    }

    void collectRemotelyMissingMutations(Offsets localOffsets, IntArrayList remoteNodeIds, Node2OffsetsMap into)
    {
        CoordinatorLog log = get(localOffsets.logId());
        log.collectRemotelyMissingMutations(localOffsets, remoteNodeIds, into);
    }

    List<InetAddressAndPort> remoteReplicas()
    {
        List<InetAddressAndPort> replicas = new ArrayList<>(participants.size() - 1);
        for (int i = 0, size = participants.size(); i < size; ++i)
        {
            int hostId = participants.get(i);
            if (hostId != localNodeId)
            {
                InetAddressAndPort ep = ClusterMetadata.current().directory.endpoint(new NodeId(hostId));
                if (ep == null)
                {
                    // offset broadcasting can race with topology changes
                    // TODO (expected): consider adding a more sophisticated check so we don't die during normal topology operations, but still detect bugs
                    logger.warn("No endpoint found for hostId {}", hostId);
                    continue;
                }

                replicas.add(ep);
            }
        }
        return replicas;
    }

    boolean isDurablyReconciled(ShortMutationId id)
    {
        return logs.get(id.logId()).isDurablyReconciled(id);
    }

    boolean isDurablyReconciled(long logId, CoordinatorLogOffsets<?> logOffsets)
    {
        return logs.get(logId).isDurablyReconciled(logOffsets);
    }

    /**
     * Collects replicated offsets for the logs owned by this coordinator on this shard.
     */
    BroadcastLogOffsets collectReplicatedOffsets(boolean durable)
    {
        List<Offsets.Immutable> offsets = new ArrayList<>();
        for (CoordinatorLog log : logs.values())
        {
            Offsets.Immutable logOffsets = log.collectReplicatedOffsets(durable);
            if (logOffsets != null)
                offsets.add(logOffsets);
        }

        return new BroadcastLogOffsets(keyspace, sinceEpoch, range, participants, offsets, durable);
    }

    /**
     * @return the list of the collected locally missing offsets for the logs owned by this coordinator on
     * this shard. Always empty for a sealed shard so excluded mutations are not fetched.
     */
    List<Offsets.Immutable> collectLocallyMissingOffsets()
    {
        if (isSealed())
            return Collections.emptyList();

        List<Offsets.Immutable> result = new ArrayList<>(logs.size());
        for (CoordinatorLog log : logs.values())
        {
            Offsets.Immutable missing = log.collectLocallyMissingOffsets();
            if (missing != null)
                result.add(missing);
        }
        return result;
    }

    void collectDurablyReconciledOffsets(Log2OffsetsMap.Mutable into)
    {
        for (CoordinatorLog log : logs.values())
            log.collectDurablyReconciledOffsets(into);
    }

    private CoordinatorLog getOrCreate(Mutation mutation)
    {
        return getOrCreate(mutation.id());
    }

    private CoordinatorLog getOrCreate(ShortMutationId mutationId)
    {
        Preconditions.checkArgument(!mutationId.isNone());
        return getOrCreate(mutationId.logId());
    }

    CoordinatorLog getOrCreate(CoordinatorLogId logId)
    {
        return getOrCreate(logId.asLong());
    }

    CoordinatorLog getOrCreateForReplay(CoordinatorLogId logId)
    {
        return getOrCreateForReplay(logId.asLong());
    }

    public long getUnreconciledCount()
    {
        long count = 0;
        for (CoordinatorLog log : logs.values())
        {
            count += log.getUnreconciledCount();
        }
        return count;
    }

    @Nonnull
    private CoordinatorLog get(CoordinatorLogId logId)
    {
        return Preconditions.checkNotNull(logs.get(logId.asLong()));
    }

    private CoordinatorLog getOrCreate(long logId)
    {
        CoordinatorLog log = logs.get(logId);
        return log != null ? log : createNewLog(logId);
    }

    private CoordinatorLog getOrCreateForReplay(long logId)
    {
        CoordinatorLog log = logs.get(logId);
        return log != null ? log : createNewLogForReplay(logId);
    }

    /**
     * Creates a new coordinator log for this host. Primarily on Shard init (node startup or topology change) and on keyspace creation.
     */
    private CoordinatorLog createNewLog(long logId)
    {
        if (isLocallySealed())
            throw new IllegalStateException(format("%s cannot create log %s: shard is sealed", this, new CoordinatorLogId(logId)));

        return createNewLogForReplay(logId);
    }

    private CoordinatorLog createNewLogForReplay(long logId)
    {
        CoordinatorLog next = CoordinatorLog.create(keyspace, sinceEpoch, range, localNodeId, new CoordinatorLogId(logId), participants);
        CoordinatorLog prev = logs.putIfAbsent(logId, next);
        if (null == prev) onNewLog.accept(this, next);
        return null != prev ? prev : next;
    }

    private CoordinatorLogPrimary createNewPrimaryLog()
    {
        return (CoordinatorLogPrimary) createNewLog(logIdProvider.getAsLong());
    }

    /*
     * Persist to / load from system table.
     */

    static Shard load(int localNodeId,
                      String keyspace,
                      long sinceEpoch,
                      Range<Token> range,
                      Participants participants,
                      ShardState state,
                      LongSupplier logIdProvider,
                      BiConsumer<Shard, CoordinatorLog> onNewLog)
    {
        return load(localNodeId, keyspace, sinceEpoch, range, participants, state, Participants.EMPTY, logIdProvider, onNewLog);
    }

    static Shard load(int localNodeId,
                      String keyspace,
                      long sinceEpoch,
                      Range<Token> range,
                      Participants participants,
                      ShardState state,
                      Participants excludedFromSeal,
                      LongSupplier logIdProvider,
                      BiConsumer<Shard, CoordinatorLog> onNewLog)
    {
        List<CoordinatorLog> logs = CoordinatorLog.loadFromSystemTable(keyspace, sinceEpoch, range, localNodeId);
        Shard shard = new Shard(localNodeId, keyspace, sinceEpoch, range, participants, state, logs, logIdProvider, onNewLog);
        shard.excludedFromSeal = excludedFromSeal;
        return shard;
    }

    void persistLogsToSystemTable()
    {
        for (CoordinatorLog log : logs.values())
            log.persistToSystemTable();
    }

    void updateLogsInSystemTable()
    {
        for (CoordinatorLog log : logs.values())
            log.updateLogsInSystemTable();
    }
    /*
     * Sealing
     */

    boolean isDrained()
    {
        return (state == ShardState.SEALING || state == ShardState.SEALED) && pendingIdAllocations.get() == 0 && pendingLocalWrites.isEmpty();
    }

    /**
     * @return locally-applied offsets for each log of the shard
     */
    Log2OffsetsMap.Immutable collectLocallyWitnessedOffsets()
    {
        Log2OffsetsMap.Immutable.Builder builder = new Log2OffsetsMap.Immutable.Builder();
        for (CoordinatorLog log : logs.values())
        {
            Offsets.Immutable witnessed = log.collectReplicatedOffsets(false);
            if (witnessed != null)
                builder.add(witnessed);
        }
        return builder.build();
    }

    int collectMissing(Log2OffsetsMap<?> sealedSet, Consumer<Offsets.Immutable> into)
    {
        int missing = 0;
        for (Offsets target : sealedSet.offsets())
        {
            CoordinatorLog log = logs.get(target.logId().asLong());
            Offsets.Immutable local = log == null ? null : log.collectReplicatedOffsets(false);
            Offsets.Immutable shortfall = local == null ? Offsets.Immutable.copy(target)
                                                       : Offsets.Immutable.difference(target, local);
            if (!shortfall.isEmpty())
            {
                into.accept(shortfall);
                missing += shortfall.offsetCount();
            }
        }
        return missing;
    }

    int collectExtras(Log2OffsetsMap<?> sealedSet, Consumer<Offsets.Immutable> into)
    {
        int extra = 0;
        for (CoordinatorLog log : logs.values())
        {
            Offsets.Immutable local = log.collectReplicatedOffsets(false);
            if (local == null || local.isEmpty())
                continue;

            Offsets sealedForLog = null;
            for (Offsets candidate : sealedSet.offsets())
            {
                if (candidate.logId().asLong() == log.logId.asLong())
                {
                    sealedForLog = candidate;
                    break;
                }
            }

            Offsets.Immutable surplus = sealedForLog == null ? Offsets.Immutable.copy(local)
                                                             : Offsets.Immutable.difference(local, sealedForLog);
            if (!surplus.isEmpty())
            {
                into.accept(surplus);
                extra += surplus.offsetCount();
            }
        }
        return extra;
    }

    int unwitnessedMutationCount(Log2OffsetsMap<?> offsets)
    {
        int count = 0;
        for (Offsets target : offsets.offsets())
        {
            CoordinatorLog log = logs.get(target.logId().asLong());
            if (log == null)
            {
                count += target.offsetCount();
                continue;
            }
            Offsets.Immutable local = log.collectReplicatedOffsets(false);
            if (local == null)
                count += target.offsetCount();
            else
                count += Offsets.Immutable.difference(target, local).offsetCount();
        }
        return count;
    }

    /**
     * @return whether the shard has locally applied every offset in {@code offsets}.
     */
    boolean hasWitnessed(Log2OffsetsMap<?> offsets)
    {
        for (Offsets target : offsets.offsets())
        {
            CoordinatorLog log = logs.get(target.logId().asLong());
            if (log == null)
                return false;
            Offsets.Immutable local = log.collectReplicatedOffsets(false);
            if (local == null || !Offsets.Immutable.difference(target, local).isEmpty())
                return false;
        }
        return true;
    }

    boolean servesMutationsTo(NodeId requester)
    {
        RangeExclusions exclusions = ClusterMetadata.current().rangeExclusions;

        if (exclusions.isExcluded(new NodeId(localNodeId), keyspace, range))
        {
            logger.trace("{} refusing to serve mutations to {}: this node is excluded for the range", this, requester);
            return false;
        }

        if (state != ShardState.SEALED)
            return true;

        if (exclusions.isExcluded(requester, keyspace, range))
            return true;

        logger.trace("{} refusing to serve mutations to {}, which is not recovering it", this, requester);
        return false;
    }

    public boolean isSealed()
    {
        return state == ShardState.SEALED;
    }

    public boolean isLocallySealed()
    {
        return state == ShardState.SEALED && !excludedFromSeal.contains(localNodeId);
    }

    public boolean isActive()
    {
        return state == ShardState.ACTIVE;
    }

    public ShardState state()
    {
        return state;
    }

    void setState(ShardState state)
    {
        this.state = state;
    }

    void setState(ShardState state, Participants excludedFromSeal)
    {
        this.excludedFromSeal = excludedFromSeal;
        this.state = state;
    }

    public boolean isPartiallySealed()
    {
        return state == ShardState.SEALED && !excludedFromSeal.asSet().isEmpty();
    }

    public Participants excludedFromSeal()
    {
        return excludedFromSeal;
    }

    public Range<Token> tokenRange()
    {
        return range;
    }

    /**
     * Returns the reconciled offsets for each coordinator log in this shard.
     * Reconciled offsets are the intersection of what all participants have.
     */
    public Map<CoordinatorLogId, Offsets.Immutable> collectReconciledOffsetsPerLog()
    {
        Map<CoordinatorLogId, Offsets.Immutable> result = new HashMap<>();
        for (CoordinatorLog log : logs.values())
        {
            Offsets.Immutable reconciled = log.collectReconciledOffsets();
            if (!reconciled.isEmpty())
                result.put(log.logId, reconciled);
        }
        return result;
    }

    /**
     * Returns the intersection of witnessed offsets scoped to only the specified participant host IDs.
     * If liveHostIds is null, behaves the same as {@link #collectReconciledOffsetsPerLog()}.
     */
    public Map<CoordinatorLogId, Offsets.Immutable> collectReconciledOffsetsPerLog(Set<Integer> liveHostIds)
    {
        if (liveHostIds == null)
            return collectReconciledOffsetsPerLog();

        Map<CoordinatorLogId, Offsets.Immutable> result = new HashMap<>();
        for (CoordinatorLog log : logs.values())
        {
            Offsets.Immutable reconciled = log.collectReconciledOffsets(liveHostIds);
            if (!reconciled.isEmpty())
                result.put(log.logId, reconciled);
        }
        return result;
    }

    /**
     * Returns the UNION of witnessed offsets from all participants for each coordinator log.
     * Union = all offsets that ANY replica has witnessed.
     */
    public Map<CoordinatorLogId, Offsets.Immutable> collectUnionOfWitnessedOffsetsPerLog()
    {
        Map<CoordinatorLogId, Offsets.Immutable> result = new HashMap<>();
        for (CoordinatorLog log : logs.values())
        {
            Offsets.Immutable union = log.collectUnionOfWitnessedOffsets();
            if (!union.isEmpty())
                result.put(log.logId, union);
        }
        return result;
    }

    /**
     * Returns the UNION of witnessed offsets scoped to only the specified participant host IDs.
     * If liveHostIds is null, behaves the same as {@link #collectUnionOfWitnessedOffsetsPerLog()}.
     */
    public Map<CoordinatorLogId, Offsets.Immutable> collectUnionOfWitnessedOffsetsPerLog(Set<Integer> liveHostIds)
    {
        if (liveHostIds == null)
            return collectUnionOfWitnessedOffsetsPerLog();

        Map<CoordinatorLogId, Offsets.Immutable> result = new HashMap<>();
        for (CoordinatorLog log : logs.values())
        {
            Offsets.Immutable union = log.collectUnionOfWitnessedOffsets(liveHostIds);
            if (!union.isEmpty())
                result.put(log.logId, union);
        }
        return result;
    }

    @Override
    public String toString()
    {
        return "Shard{keyspace='" + keyspace + '\'' +
               ", sinceEpoch=" + sinceEpoch +
               ", range=" + range +
               ", participants=" + participants +
               ", state=" + state +
               '}';
    }

    public DebugInfo getDebugInfo()
    {
        SortedMap<CoordinatorLogId, CoordinatorLog.DebugInfo> logDebugState = new TreeMap<>(Comparator.comparing(CoordinatorLogId::asLong));
        for (CoordinatorLog log : logs.values())
            logDebugState.put(log.getLogId(), log.getDebugState());
        return new DebugInfo(keyspace, sinceEpoch, range, localNodeId, participants, logDebugState);
    }

    public static class DebugInfo
    {
        public final String keyspace;
        public final long sinceEpoch;
        public final Range<Token> range;
        public final int localNodeId;
        public final Participants participants;
        public final SortedMap<CoordinatorLogId, CoordinatorLog.DebugInfo> logs;

        private DebugInfo(
                String keyspace, long sinceEpoch, Range<Token> range, int localNodeId,
                Participants participants, SortedMap<CoordinatorLogId, CoordinatorLog.DebugInfo> logs)
        {
            this.keyspace = keyspace;
            this.sinceEpoch = sinceEpoch;
            this.range = range;
            this.localNodeId = localNodeId;
            this.participants = participants;
            this.logs = logs;
        }
    }

    static final Comparator<Shard> COMPARATOR = (a, b) -> {
        int c = a.range.left.compareTo(b.range.left);
        if (c == 0) c = Range.compareRightToken(a.range.right, b.range.right);
        if (c == 0) c = Long.compare(a.sinceEpoch, b.sinceEpoch);
        return c;
    };
}
