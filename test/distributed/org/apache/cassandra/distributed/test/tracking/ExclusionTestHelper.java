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

import java.util.Collections;
import java.util.List;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AlterRangeExclusions;

import static java.util.concurrent.TimeUnit.MINUTES;

/** Helpers for range exclusion dtests. All methods take 1-based cluster ordinals, not {@link NodeId}s. */
public final class ExclusionTestHelper
{
    private ExclusionTestHelper()
    {
    }

    public static int nodeIdOf(Cluster cluster, int ordinal)
    {
        return cluster.get(ordinal).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());
    }

    public static void excludeWholeRing(Cluster cluster, String keyspace, int... ordinals)
    {
        alterWholeRing(cluster, keyspace, true, ordinals);
    }

    public static void clearWholeRing(Cluster cluster, String keyspace, int... ordinals)
    {
        alterWholeRing(cluster, keyspace, false, ordinals);
    }

    private static void alterWholeRing(Cluster cluster, String keyspace, boolean add, int... ordinals)
    {
        for (int ordinal : ordinals)
        {
            int nodeId = nodeIdOf(cluster, ordinal);
            cluster.get(1).runOnInstance(() -> {
                Token min = Murmur3Partitioner.instance.getMinimumToken();
                List<Range<Token>> ranges = Collections.singletonList(new Range<>(min, min));
                ClusterMetadataService.instance()
                                      .commit(add ? AlterRangeExclusions.add(new NodeId(nodeId), keyspace, ranges)
                                                  : AlterRangeExclusions.clear(new NodeId(nodeId), keyspace, ranges));
            });
        }
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
    }

    public static boolean isExcluded(Cluster cluster, String keyspace, int ordinal)
    {
        int nodeId = nodeIdOf(cluster, ordinal);
        return cluster.get(1).callOnInstance(
            () -> ClusterMetadata.current().rangeExclusions.isExcluded(new NodeId(nodeId), keyspace));
    }

    public static void assertNoExclusions(Cluster cluster)
    {
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
        cluster.get(1).runOnInstance(() -> {
            if (!ClusterMetadata.current().rangeExclusions.isEmpty())
                throw new AssertionError("exclusions should have been cleared between tests");
        });
    }

    public static void awaitLog(Cluster cluster, int nodes, String message) throws InterruptedException
    {
        long deadline = System.nanoTime() + MINUTES.toNanos(3);
        while (System.nanoTime() < deadline)
        {
            for (int node = 1; node <= nodes; node++)
                if (!cluster.get(node).logs().grep(message).getResult().isEmpty())
                    return;
            Thread.sleep(500);
        }
        throw new AssertionError("timed out waiting for a node to log: " + message);
    }
}
