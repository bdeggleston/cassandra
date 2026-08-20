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

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.replication.Participants;
import org.apache.cassandra.replication.SealTargetSelectionTest;
import org.apache.cassandra.replication.ShardMetadata;
import org.apache.cassandra.replication.ShardState;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.ReplicationType;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AlterRangeExclusions;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class RecoveryCandidatesTest
{
    private static final String KEYSPACE = "recovery_candidates_ks";
    private static final String TABLE = "test_table";

    private static String localDatacenter;
    private static final String REMOTE_DC = "recovery_candidates_remote_dc";

    private static NodeId self;
    private static NodeId localPeer;
    private static NodeId otherLocalPeer;
    private static NodeId remotePeer;

    @BeforeClass
    public static void setUpClass() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                   KeyspaceParams.simple(1, ReplicationType.tracked),
                                   SchemaLoader.standardCFMD(KEYSPACE, TABLE));

        self = ClusterMetadata.current().myNodeId();
        localDatacenter = ClusterMetadata.current().directory.location(self).datacenter;

        remotePeer = ClusterMetadataTestHelper.register(2, REMOTE_DC, "rack0");
        localPeer = ClusterMetadataTestHelper.register(3, localDatacenter, "rack0");
        otherLocalPeer = ClusterMetadataTestHelper.register(4, localDatacenter, "rack0");

        assertEquals("precondition: the remote peer must be in another datacentre",
                     REMOTE_DC, ClusterMetadata.current().directory.location(remotePeer).datacenter);
    }

    @Test
    public void selfAndExcludedParticipantsAreNotCandidates()
    {
        Range<Token> range = range("a", "z");

        withExclusion(localPeer, range, () -> {
            List<InetAddressAndPort> candidates = candidates(range, alwaysAlive());

            assertFalse("this node must not be asked about its own generation", candidates.contains(endpointOf(self)));
            assertFalse("an excluded participant is not authoritative for the range",
                        candidates.contains(endpointOf(localPeer)));
            assertEquals("the remaining participants must all be candidates", 2, candidates.size());
        });
    }

    @Test
    public void everyOtherParticipantIsACandidateWhenNothingIsExcluded()
    {
        List<InetAddressAndPort> candidates = candidates(range("a", "z"), alwaysAlive());

        assertEquals(3, candidates.size());
        assertTrue(candidates.contains(endpointOf(localPeer)));
        assertTrue(candidates.contains(endpointOf(otherLocalPeer)));
        assertTrue(candidates.contains(endpointOf(remotePeer)));
    }

    @Test
    public void aLocalDatacentreParticipantIsAskedFirst()
    {
        List<InetAddressAndPort> candidates = candidates(range("a", "z"), alwaysAlive());

        assertEquals("both local participants must be ordered ahead of the remote one",
                     Set.of(endpointOf(localPeer), endpointOf(otherLocalPeer)),
                     Set.copyOf(candidates.subList(0, 2)));
        assertEquals(endpointOf(remotePeer), candidates.get(2));
    }

    @Test
    public void aReachableRemoteParticipantIsAskedBeforeAnUnreachableLocalOne()
    {
        List<InetAddressAndPort> candidates = candidates(range("a", "z"), only(endpointOf(remotePeer)));

        assertEquals("the one reachable participant must be asked first", endpointOf(remotePeer), candidates.get(0));
        assertEquals("the unreachable ones must still be listed after it", 3, candidates.size());
    }

    @Test
    public void everyParticipantIsStillAskedWhenNoneLooksReachable()
    {
        List<InetAddressAndPort> candidates = candidates(range("a", "z"), endpoint -> false);

        assertEquals("a generation must not be reported unrecoverable because of a liveness hint", 3, candidates.size());
    }

    @Test
    public void aReachablePreferredSourceIsAskedFirst()
    {
        List<InetAddressAndPort> candidates = candidates(range("a", "z"), alwaysAlive());
        InetAddressAndPort remote = endpointOf(remotePeer);
        assertFalse("precondition: the remote participant is not already first", remote.equals(candidates.get(0)));

        assertEquals("a reachable preferred source must be asked first",
                     remote, RecoveryCandidates.preferring(remote, candidates, alwaysAlive()).get(0));

        assertEquals("an unreachable one must not displace a reachable participant",
                     candidates.get(0), RecoveryCandidates.preferring(remote, candidates, endpoint -> false).get(0));
    }

    private static List<InetAddressAndPort> candidates(Range<Token> range, Predicate<InetAddressAndPort> isAlive)
    {
        ShardMetadata generation = new ShardMetadata(KEYSPACE, 1L, range, participants(),
                                                     ShardState.SEALED, Participants.EMPTY);
        return RecoveryCandidates.forGeneration(ClusterMetadata.current(), generation, isAlive);
    }

    private static Participants participants()
    {
        return new Participants(Arrays.asList(self.id(), localPeer.id(), otherLocalPeer.id(), remotePeer.id()));
    }

    private static Predicate<InetAddressAndPort> alwaysAlive()
    {
        return endpoint -> true;
    }

    private static Predicate<InetAddressAndPort> only(InetAddressAndPort alive)
    {
        return alive::equals;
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
