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

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.replication.MutationTrackingService;
import org.apache.cassandra.replication.Shard;

import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

public class TrackedPartialSealTest extends TrackedSealTestBase
{
    private static final String NARROW_KEYSPACE = "partial_seal_narrow_ks";

    @Test
    public void sealProceedsWithoutAnExcludedParticipant() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            excludeWholeRing(cluster, SILENT);
            silenceSealRpcsTo(cluster, SILENT);

            IInvokableInstance joining = startWithoutJoining(cluster);
            joining.nodetoolResult("join").asserts().success();
            ClusterUtils.awaitRingJoin(cluster.get(1), joining);

            int silentNodeId = nodeIdOf(cluster, SILENT);
            assertThat(partialSealsExcluding(cluster, silentNodeId))
                .describedAs("a reconciling participant should have sealed and recorded the excluded one")
                .isGreaterThan(0);
        }
    }

    @Test
    public void anExcludedParticipantIsNeverAskedWhatItWitnessed() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            excludeWholeRing(cluster, SILENT);

            AtomicInteger toExcluded = new AtomicInteger();
            cluster.filters().verbs(Verb.MT_RECONCILE_CAPTURE_REQ.id).to(SILENT)
                   .messagesMatching((from, to, msg) -> {
                       toExcluded.incrementAndGet();
                       return true; // drop, so a request that is sent cannot also be answered
                   }).drop();

            AtomicInteger toReconciling = new AtomicInteger();
            cluster.filters().verbs(Verb.MT_RECONCILE_CAPTURE_REQ.id).to(RECONCILING)
                   .messagesMatching((from, to, msg) -> {
                       toReconciling.incrementAndGet();
                       return false; // observe only
                   }).drop();

            silenceSealRpcsTo(cluster, SILENT);

            IInvokableInstance joining = startWithoutJoining(cluster);
            joining.nodetoolResult("join").asserts().success();
            ClusterUtils.awaitRingJoin(cluster.get(1), joining);

            assertThat(partialSealsExcluding(cluster, nodeIdOf(cluster, SILENT)))
                .describedAs("precondition: a partial seal should have happened at all")
                .isGreaterThan(0);
            assertThat(toReconciling.get())
                .describedAs("the counter must be able to observe capture requests, or the assertion below is hollow")
                .isGreaterThan(0);
            assertThat(toExcluded.get())
                .describedAs("an excluded participant must never be asked for its witnessed offsets")
                .isEqualTo(0);
        }
    }

    @Test
    public void sealRefusesAnUnreachableParticipantThatIsNotExcluded() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            silenceSealRpcsTo(cluster, SILENT);

            IInvokableInstance joining = startWithoutJoining(cluster);
            Thread join = new Thread(() -> joining.nodetool("join"), "join");
            join.setDaemon(true);
            join.start();

            awaitLog(cluster, "Exceeded maximum retries awaiting epoch");

            assertThat(partialSealsExcluding(cluster, nodeIdOf(cluster, SILENT)))
                .describedAs("nothing may be sealed around an undeclared participant")
                .isEqualTo(0);

            join.join(MINUTES.toMillis(1));
        }
    }

    @Test
    public void oneShardFailingDoesNotBlockTheOthers() throws Throwable
    {
        try (Cluster cluster = startCluster())
        {
            cluster.schemaChange(format("CREATE KEYSPACE %s WITH replication = " +
                                        "{'class':'SimpleStrategy','replication_factor':2} AND replication_type='tracked'",
                                        NARROW_KEYSPACE));
            cluster.schemaChange(format("CREATE TABLE %s.%s (pk int PRIMARY KEY, v int)", NARROW_KEYSPACE, TABLE));
            for (int i = 0; i < ROWS; i++)
                cluster.coordinator(1).execute(format("INSERT INTO %s.%s (pk, v) VALUES (?, ?)", NARROW_KEYSPACE, TABLE),
                                               ConsistencyLevel.QUORUM, i, i);
            cluster.forEach(node -> node.flush(NARROW_KEYSPACE));
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));

            silenceSealRpcsTo(cluster, RECONCILING);

            IInvokableInstance joining = startWithoutJoining(cluster);
            Thread join = new Thread(() -> joining.nodetool("join"), "join");
            join.setDaemon(true);
            join.start();

            awaitLog(cluster, "Failed to seal [0-9]+ shard");

            assertThat(sealedShards(cluster, NARROW_KEYSPACE))
                .describedAs("shards the silenced node does not participate in must still have sealed")
                .isGreaterThan(0);

            join.join(MINUTES.toMillis(1));
        }
    }

    private static int sealedShards(Cluster cluster, String keyspace)
    {
        int total = 0;
        for (int n = 1; n <= NODES; n++)
        {
            total += cluster.get(n).callOnInstance(() -> {
                int count = 0;
                for (Shard shard : MutationTrackingService.instance().getShards())
                    if (shard.keyspace.equals(keyspace) && shard.isSealed())
                        count++;
                return count;
            });
        }
        return total;
    }
}
