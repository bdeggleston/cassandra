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

package org.apache.cassandra.distributed.test.tcm;

import java.util.Collections;

import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AlterRangeExclusions;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class RangeExclusionsRestartTest extends TestBaseImpl
{
    private static final String KEYSPACE = "range_exclusions_ks";

    @Test
    public void exclusionsSurviveRestart() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(2)
                                        .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                        .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE +
                                 " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");

            IInvokableInstance cmsNode = cluster.get(1);
            ClusterUtils.waitForCMSToQuiesce(cluster, cmsNode);

            cmsNode.runOnInstance(() -> {
                NodeId node2 = new NodeId(2);
                Token left = Murmur3Partitioner.instance.getTokenFactory().fromString("10");
                Token right = Murmur3Partitioner.instance.getTokenFactory().fromString("20");
                ClusterMetadataService.instance()
                                     .commit(AlterRangeExclusions.add(node2, KEYSPACE,
                                                                      Collections.singletonList(new Range<>(left, right))));
            });

            ClusterUtils.waitForCMSToQuiesce(cluster, cmsNode);

            cluster.get(2).runOnInstance(() -> assertExcluded(true));

            ClusterUtils.stopUnchecked(cluster.get(2));
            cluster.get(2).startup();
            ClusterUtils.waitForCMSToQuiesce(cluster, cmsNode);

            cluster.get(2).runOnInstance(() -> assertExcluded(true));

            cmsNode.runOnInstance(() -> {
                NodeId node2 = new NodeId(2);
                Token left = Murmur3Partitioner.instance.getTokenFactory().fromString("10");
                Token right = Murmur3Partitioner.instance.getTokenFactory().fromString("20");
                ClusterMetadataService.instance()
                                     .commit(AlterRangeExclusions.clear(node2, KEYSPACE,
                                                                        Collections.singletonList(new Range<>(left, right))));
            });

            ClusterUtils.waitForCMSToQuiesce(cluster, cmsNode);
            ClusterUtils.stopUnchecked(cluster.get(2));
            cluster.get(2).startup();
            ClusterUtils.waitForCMSToQuiesce(cluster, cmsNode);

            cluster.get(2).runOnInstance(() -> assertExcluded(false));
        }
    }

    private static void assertExcluded(boolean expected)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId self = metadata.myNodeId();
        Token inside = Murmur3Partitioner.instance.getTokenFactory().fromString("15");
        Token outside = Murmur3Partitioner.instance.getTokenFactory().fromString("50");

        if (expected)
        {
            assertTrue("expected to be excluded for a token inside the excluded range",
                       metadata.rangeExclusions.isExcluded(self, KEYSPACE, inside));
            assertFalse("must not be excluded for a token outside the excluded range",
                        metadata.rangeExclusions.isExcluded(self, KEYSPACE, outside));
            assertFalse("must not be excluded for another keyspace",
                        metadata.rangeExclusions.isExcluded(self, "system", inside));
        }
        else
        {
            assertFalse(metadata.rangeExclusions.isExcluded(self));
            assertTrue("cleared entry should leave no residue", metadata.rangeExclusions.isEmpty());
        }
    }
}
