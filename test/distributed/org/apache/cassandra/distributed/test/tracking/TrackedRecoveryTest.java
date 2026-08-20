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

package org.apache.cassandra.distributed.test.tracking;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.replication.MutationTrackingService;
import org.apache.cassandra.replication.recovery.RangeRecovery;
import org.apache.cassandra.replication.recovery.RecoveryPlan;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TrackedRecoveryTest extends TrackedSealTestBase
{
    @Test
    public void anExcludedNodeRecoversAndClearsItsOwnExclusion() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            int silentNodeId = nodeIdOf(cluster, SILENT);
            excludeWholeRing(cluster, SILENT);

            silenceSealRpcsTo(cluster, SILENT);

            IInvokableInstance joining = startWithoutJoining(cluster);
            joining.nodetoolResult("join").asserts().success();
            ClusterUtils.awaitRingJoin(cluster.get(1), joining);

            assertThat(partialSealsExcluding(cluster, silentNodeId))
                .describedAs("precondition: the seal completed without it and recorded it")
                .isGreaterThan(0);

            ClusterUtils.stopUnchecked(cluster.get(SILENT));
            cluster.filters().reset();
            cluster.get(SILENT).startup();
            ClusterUtils.awaitRingHealthy(cluster.get(SILENT));

            cluster.get(SILENT).nodetoolResult("mtadmin", "recover", KEYSPACE)
                   .asserts()
                   .success()
                   .stdoutContains("COMPLETE: " + KEYSPACE);

            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            cluster.get(1).runOnInstance(() -> {
                assertTrue("the recovered node must no longer be excluded",
                           ClusterMetadata.current().rangeExclusions.forNode(new NodeId(silentNodeId)).isEmpty());
            });

            awaitNoPartialSeals(cluster, silentNodeId);
        }
    }

    @Test
    public void recoveryCompletesWithOneParticipantUnreachable() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            int silentNodeId = nodeIdOf(cluster, SILENT);
            excludeWholeRing(cluster, SILENT);
            silenceSealRpcsTo(cluster, SILENT);

            IInvokableInstance joining = startWithoutJoining(cluster);
            joining.nodetoolResult("join").asserts().success();
            ClusterUtils.awaitRingJoin(cluster.get(1), joining);

            assertThat(partialSealsExcluding(cluster, silentNodeId))
                .describedAs("precondition: the seal completed without the excluded node and recorded it")
                .isGreaterThan(0);

            ClusterUtils.stopUnchecked(cluster.get(SILENT));
            cluster.filters().reset();
            cluster.get(SILENT).startup();
            ClusterUtils.awaitRingHealthy(cluster.get(SILENT));

            ClusterUtils.stopUnchecked(cluster.get(RECONCILING));

            cluster.get(SILENT).runOnInstance(() -> {
                List<RecoveryPlan.Result> passes = RangeRecovery.recover();
                assertFalse("the returning node should have found something to recover", passes.isEmpty());
                for (RecoveryPlan.Result pass : passes)
                    assertTrue("one unreachable participant must not block recovery: " + pass, pass.isComplete());
            });

            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            cluster.get(1).runOnInstance(() -> {
                assertTrue("the recovered node must no longer be excluded",
                           ClusterMetadata.current().rangeExclusions.forNode(new NodeId(silentNodeId)).isEmpty());
            });
        }
    }

    @Test
    public void aRecoveringNodeWaitsForTheIdsItPulled() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            int silentNodeId = nodeIdOf(cluster, SILENT);
            excludeWholeRing(cluster, SILENT);

            setBackgroundReconciliation(cluster, SILENT, false);
            cluster.filters().verbs(Verb.MUTATION_REQ.id).to(SILENT).drop();
            cluster.filters().verbs(Verb.MT_PUSH_MUTATION_REQ.id).to(SILENT).drop();

            for (int i = ROWS; i < ROWS * 2; i++)
                cluster.coordinator(1).execute(format("INSERT INTO %s.%s (pk, v) VALUES (?, ?)", KEYSPACE, TABLE),
                                               ConsistencyLevel.QUORUM, i, i);

            silenceSealRpcsTo(cluster, SILENT);

            IInvokableInstance joining = startWithoutJoining(cluster);
            joining.nodetoolResult("join").asserts().success();
            ClusterUtils.awaitRingJoin(cluster.get(1), joining);

            assertThat(partialSealsExcluding(cluster, silentNodeId))
                .describedAs("precondition: the seal completed without it and recorded it")
                .isGreaterThan(0);

            ClusterUtils.stopUnchecked(cluster.get(SILENT));
            cluster.get(SILENT).startup();
            ClusterUtils.awaitRingHealthy(cluster.get(SILENT));

            setBackgroundReconciliation(cluster, SILENT, false);

            cluster.get(SILENT).runOnInstance(() ->
                MutationTrackingService.instance().setMutationTrackingRecoveryFetchChunkSize(5));

            cluster.filters().reset();

            AtomicInteger toFirst = new AtomicInteger();
            AtomicInteger toOther = new AtomicInteger();
            countPullsTo(cluster, 1, toFirst);
            countPullsTo(cluster, RECONCILING, toOther);

            int before = localRows(cluster, SILENT);

            cluster.get(SILENT).runOnInstance(() -> {
                List<RecoveryPlan.Result> passes = RangeRecovery.recover();
                assertFalse("the returning node should have found something to recover", passes.isEmpty());
                for (RecoveryPlan.Result pass : passes)
                    assertTrue("one pass must be enough once recovery waits for what it pulled: " + pass,
                               pass.isComplete());
            });

            assertThat(localRows(cluster, SILENT))
                .describedAs("recovery must have brought the sealed generations up to date, which means data arrived")
                .isGreaterThan(before);

            int pulls = toFirst.get() + toOther.get();
            assertThat(pulls)
                .describedAs("a gap larger than the block size must be fetched in several bounded requests")
                .isGreaterThan(2);

            assertThat(Math.min(toFirst.get(), toOther.get()))
                .describedAs("a fetch larger than one peer's capacity must use more than one peer")
                .isGreaterThan(0);

            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            cluster.get(1).runOnInstance(() -> {
                assertTrue("the recovered node must no longer be excluded",
                           ClusterMetadata.current().rangeExclusions.forNode(new NodeId(silentNodeId)).isEmpty());
            });
            awaitNoPartialSeals(cluster, silentNodeId);
        }
    }

    private static int localRows(Cluster cluster, int node)
    {
        return cluster.get(node).executeInternal(format("SELECT pk FROM %s.%s", KEYSPACE, TABLE)).length;
    }

    private static void countPullsTo(Cluster cluster, int node, AtomicInteger counter)
    {
        cluster.filters().verbs(Verb.MT_PULL_MUTATIONS_REQ.id).from(SILENT).to(node)
               .messagesMatching((from, to, msg) -> {
                   counter.incrementAndGet();
                   return false;
               }).drop();
    }
}
