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

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.replication.SealingCoordinator.SealTargets;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.ReplicationType;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AlterRangeExclusions;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.util.Collections.singleton;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SealTargetSelectionTest
{
    private static final String KEYSPACE = "seal_target_selection_ks";
    private static final String TABLE = "test_table";

    private static NodeId self;
    private static NodeId peer;
    private static NodeId otherPeer;

    @BeforeClass
    public static void setUpClass() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1, ReplicationType.tracked),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE));

        self = ClusterMetadata.current().myNodeId();
        peer = ClusterMetadataTestHelper.register(2);
        otherPeer = ClusterMetadataTestHelper.register(3);
    }

    @Test
    public void anExcludedParticipantIsNotASealRecipient()
    {
        Range<Token> range = range("a", "z");

        withExclusion(peer, range, () -> {
            SealTargets targets = resolve(range);

            assertFalse("the excluded participant must not be asked for what it witnessed",
                        targets.endpoints.contains(endpointOf(peer)));
            assertTrue("the reconciling participants must still be asked", targets.endpoints.contains(endpointOf(self)));
            assertTrue(targets.endpoints.contains(endpointOf(otherPeer)));
            assertEquals("it must be reported as excluded, so the completion records a partial seal",
                         singleton(peer.id()), targets.excluded.asSet());
        });
    }

    @Test
    public void withNothingExcludedEveryParticipantIsASealRecipient()
    {
        SealTargets targets = resolve(range("a", "z"));

        assertEquals("every participant should be a recipient when nothing is excluded", 3, targets.endpoints.size());
        assertTrue(targets.endpoints.contains(endpointOf(peer)));
        assertTrue(targets.excluded.asSet().isEmpty());
    }

    @Test
    public void anExclusionForAnotherRangeLeavesTheParticipantIn()
    {
        Range<Token> shardRange = range("a", "c");

        withExclusion(peer, range("x", "z"), () -> {
            SealTargets targets = resolve(shardRange);

            assertTrue("an exclusion over a range the shard does not cover must not drop the participant",
                       targets.endpoints.contains(endpointOf(peer)));
            assertTrue(targets.excluded.asSet().isEmpty());
        });
    }

    private static SealTargets resolve(Range<Token> range)
    {
        ShardMetadata shard = new ShardMetadata(KEYSPACE, 1L, range, participants(), ShardState.ACTIVE, Participants.EMPTY);
        List<SealTargets> targets = SealingCoordinator.resolveTargets(ClusterMetadata.current(), singleton(shard), null);
        assertEquals("precondition: one shard in, one set of targets out", 1, targets.size());
        return targets.get(0);
    }

    private static Participants participants()
    {
        return new Participants(Arrays.asList(self.id(), peer.id(), otherPeer.id()));
    }

    private static InetAddressAndPort endpointOf(NodeId nodeId)
    {
        return ClusterMetadata.current().directory.endpoint(nodeId);
    }

    private static void withExclusion(NodeId node, Range<Token> range, Runnable body)
    {
        List<Range<Token>> ranges = Collections.singletonList(range);
        ClusterMetadataService.instance().commit(AlterRangeExclusions.add(node, KEYSPACE, ranges));
        try
        {
            assertTrue("precondition: the exclusion should be recorded",
                       ClusterMetadata.current().rangeExclusions.isExcluded(node, KEYSPACE, range));
            body.run();
        }
        finally
        {
            ClusterMetadataService.instance().commit(AlterRangeExclusions.clear(node, KEYSPACE, ranges));
        }
    }

    private static Range<Token> range(String left, String right)
    {
        return new Range<>(tk(left), tk(right));
    }

    private static Token tk(String key)
    {
        return DatabaseDescriptor.getPartitioner().getToken(ByteBufferUtil.bytes(key));
    }
}
