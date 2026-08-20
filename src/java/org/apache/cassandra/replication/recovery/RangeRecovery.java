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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.replication.MutationJournal;
import org.apache.cassandra.replication.MutationTrackingShards.ShardKey;
import org.apache.cassandra.replication.MutationTrackingShards.ShardValue;
import org.apache.cassandra.replication.ShardMetadata;
import org.apache.cassandra.replication.ShardState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AlterRangeExclusions;

import static java.lang.String.format;
import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * Recovers excluded token ranges on the local node by fetching missing sealed mutations and stripping extra ones.
 * <p>
 * Topology changes can shift shard range boundaries, so each excluded range gets a {@link RecoveryPlan} that waits on
 * one {@link RecoveryJob} per intersecting partially sealed shard generation. Multiple plans can share a job.
 */
public class RangeRecovery
{
    private static final Logger logger = LoggerFactory.getLogger(RangeRecovery.class);

    private RangeRecovery()
    {
    }

    private static class RecoveryExecutorHandle
    {
        private static final ExecutorPlus recoveryExecutor =
            executorFactory().configurePooled("RangeRecovery", 1)
                             .withKeepAlive(1, TimeUnit.MINUTES)
                             .build();
    }


    static ExecutorPlus executor()
    {
        return RecoveryExecutorHandle.recoveryExecutor;
    }

    static class JobKey
    {
        public final String keyspace;
        public final long sinceEpoch;
        public final Range<Token> range;

        private JobKey(String keyspace, long sinceEpoch, Range<Token> range)
        {
            this.keyspace = keyspace;
            this.sinceEpoch = sinceEpoch;
            this.range = range;
        }

        public static JobKey of(ShardMetadata shard)
        {
            return new JobKey(shard.keyspace, shard.sinceEpoch, shard.range);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (!(o instanceof JobKey)) return false;
            JobKey that = (JobKey) o;
            return sinceEpoch == that.sinceEpoch && keyspace.equals(that.keyspace) && range.equals(that.range);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(keyspace, sinceEpoch, range);
        }

        @Override
        public String toString()
        {
            return keyspace + ' ' + range + '@' + sinceEpoch;
        }
    }

    public static class StripNotImplementedException extends RuntimeException
    {
        public final ShardMetadata shard;
        public final int extraIds;

        StripNotImplementedException(ShardMetadata shard, int extraIds)
        {
            super(format("Cannot finish recovering %s: this node holds %d id(s) outside the sealed set, and stripping them "
                         + "is not implemented. The seal excluded those ids, so serving them would break read monotonicity. "
                         + "Recovery cannot clear the exclusion until the strip lands.",
                         shard, extraIds));
            this.shard = shard;
            this.extraIds = extraIds;
        }
    }

    /**
     * Builds and starts recovery plans for excluded ranges matching {@code keyspace} and {@code onlyRanges} (null means all).
     * Intersecting excluded ranges are recovered in full because sealed write IDs carry no token information.
     */
    public static List<RecoveryPlan> begin(@Nullable String keyspace, @Nullable Collection<Range<Token>> onlyRanges)
    {
        ClusterMetadata metadata = ClusterMetadata.current();

        List<RecoveryPlan> planned = new ArrayList<>();
        List<RecoveryJob> starting = new ArrayList<>();

        // Share one job per shard generation across intersecting plans in this pass.
        Map<JobKey, RecoveryJob> jobs = new HashMap<>();

        for (RecoveryRequirements.Requirement requirement : RecoveryRequirements.ofSelf(metadata))
        {
            if (keyspace != null && !keyspace.equals(requirement.keyspace))
                continue;

            List<Range<Token>> planRanges = new ArrayList<>();
            for (Range<Token> range : requirement.ranges)
                if (onlyRanges == null || onlyRanges.stream().anyMatch(r -> r.intersects(range)))
                    planRanges.add(range);

            if (planRanges.isEmpty())
                continue;

            planFor(requirement.keyspace, planRanges, needingRecovery(metadata, requirement.keyspace, planRanges),
                    jobs, planned, starting);
        }

        // Start jobs only after all plans are attached to them.
        for (RecoveryPlan plan : planned)
            plan.begin();
        for (RecoveryJob job : starting)
            job.start();

        return planned;
    }

    @VisibleForTesting
    public static void planFor(String keyspace, List<Range<Token>> owed, List<ShardMetadata> needingRecovery,
                               Map<JobKey, RecoveryJob> jobs, List<RecoveryPlan> planned, List<RecoveryJob> starting)
    {
        for (Range<Token> range : owed)
        {
            RecoveryPlan plan = new RecoveryPlan(keyspace, range);

            for (ShardMetadata shard : needingRecovery)
            {
                if (!shard.range.intersects(range))
                    continue;

                JobKey key = JobKey.of(shard);
                RecoveryJob job = jobs.get(key);
                if (job == null)
                {
                    job = new RecoveryJob(shard);
                    jobs.put(key, job);
                    starting.add(job);
                }
                plan.dependsOn(job);
            }

            planned.add(plan);
        }
    }

    public static List<RecoveryPlan.Result> recover()
    {
        return recover(null, null);
    }

    /** Runs {@link #begin} and waits for all plans to finish. */
    public static List<RecoveryPlan.Result> recover(@Nullable String keyspace, @Nullable Collection<Range<Token>> onlyRanges)
    {
        List<RecoveryPlan> plans = begin(keyspace, onlyRanges);

        if (plans.isEmpty())
            logger.info("Nothing to recover for keyspace {} ranges {}", keyspace == null ? "(all)" : keyspace, onlyRanges);

        List<RecoveryPlan.Result> passes = new ArrayList<>(plans.size());
        for (RecoveryPlan plan : plans)
            passes.add(plan.awaitResult());

        for (RecoveryPlan.Result pass : passes)
            logger.info("Recovery pass for {}", pass);

        List<RecoveryPlan.Result> failures = new ArrayList<>();
        for (RecoveryPlan.Result pass : passes)
            if (pass.hasFailure())
                failures.add(pass);

        // Wait for all plans before throwing so one failure does not block other ranges.
        if (!failures.isEmpty())
            throw recoveryFailed(failures);

        return passes;
    }

    @VisibleForTesting
    public static RuntimeException recoveryFailed(List<RecoveryPlan.Result> broken)
    {
        StringBuilder sb = new StringBuilder("Recovery failed for ").append(broken.size()).append(" range(s):");
        List<Throwable> causes = new ArrayList<>();

        for (RecoveryPlan.Result pass : broken)
        {
            if (pass.abandoned != null)
            {
                sb.append("\n  ").append(pass.keyspace).append(' ').append(pass.range)
                  .append(" was still running when the pass stopped waiting -> ").append(pass.abandoned);
                causes.add(pass.abandoned);
            }

            if (pass.clearFailure != null)
            {
                sb.append("\n  ").append(pass.keyspace).append(' ').append(pass.range)
                  .append(" recovered but the clear failed -> ").append(pass.clearFailure);
                causes.add(pass.clearFailure);
            }

            for (RecoveryJob.Result result : pass.results)
            {
                if (!result.isIncomplete() || !result.asIncomplete().isError())
                    continue;

                sb.append("\n  ").append(pass.keyspace).append(' ').append(pass.range).append(' ')
                  .append(result.generation).append(" -> ").append(result.asIncomplete().cause);
                causes.add(result.asIncomplete().cause);
            }
        }

        RuntimeException e = new RuntimeException(sb.toString());
        causes.forEach(e::addSuppressed);
        return e;
    }

    static void clearExclusion(String keyspace, Range<Token> range)
    {
        CommitLog.instance.syncBlocking();
        MutationJournal.instance().syncBlocking();
        NodeId self = ClusterMetadata.current().myNodeId();
        logger.info("Recovery of range {} of keyspace {} is complete; clearing this node's exclusion", range, keyspace);
        ClusterMetadataService.instance().commit(AlterRangeExclusions.clear(self, keyspace, Collections.singletonList(range)));
    }

    @VisibleForTesting
    public static List<ShardMetadata> needingRecovery(ClusterMetadata metadata, String keyspace,
                                                      Collection<Range<Token>> terminalRanges)
    {
        NodeId self = metadata.myNodeId();
        if (self == null)
            return Collections.emptyList();

        Map<ShardKey, ShardValue> shards = metadata.mutationTrackingShards.keyspaces.get(keyspace);
        if (shards == null || shards.isEmpty())
            return Collections.emptyList();

        List<ShardMetadata> needed = new ArrayList<>();
        for (Map.Entry<ShardKey, ShardValue> entry : shards.entrySet())
        {
            ShardKey key = entry.getKey();
            ShardValue value = entry.getValue();
            boolean owedSealed = value.state == ShardState.SEALED && value.excluded.contains(self.id());
            boolean inFlightSealing = value.state == ShardState.SEALING && value.participants.contains(self.id());
            if ((owedSealed || inFlightSealing)
                && Range.intersects(Collections.singleton(key.range), terminalRanges))
            {
                needed.add(new ShardMetadata(keyspace, key.sinceEpoch, key.range, value.participants, value.state, value.excluded));
            }
        }
        return needed;
    }
}
