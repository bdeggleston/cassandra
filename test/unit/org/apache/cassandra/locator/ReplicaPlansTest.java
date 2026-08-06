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

package org.apache.cassandra.locator;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.replication.RangeExclusions;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.ReplicationType;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.StubClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;

import static org.apache.cassandra.locator.Replica.fullReplica;
import static org.apache.cassandra.locator.ReplicaUtils.EP1;
import static org.apache.cassandra.locator.ReplicaUtils.EP2;
import static org.apache.cassandra.locator.ReplicaUtils.EP3;
import static org.apache.cassandra.locator.ReplicaUtils.EP4;
import static org.apache.cassandra.locator.ReplicaUtils.EP5;
import static org.apache.cassandra.locator.ReplicaUtils.EP6;
import static org.apache.cassandra.locator.ReplicaUtils.R1;
import static org.apache.cassandra.locator.ReplicaUtils.assertEquals;
import static org.apache.cassandra.locator.ReplicaUtils.tk;
import static org.apache.cassandra.locator.ReplicaUtils.trans;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ReplicaPlansTest
{
    private static final String TRACKED_KS = "tracked_ks";
    private static final String UNTRACKED_KS = "untracked_ks";

    static Keyspace ks;
    static
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static Keyspace ks(Set<InetAddressAndPort> dc1, Map<String, String> replication)
    {
        replication = ImmutableMap.<String, String>builder().putAll(replication).put("class", "NetworkTopologyStrategy").build();
        Keyspace keyspace = Keyspace.mockKS(KeyspaceMetadata.create("blah", KeyspaceParams.create(false, replication)));
        return keyspace;
    }

    private static KeyspaceMetadata ksm(String name, ReplicationType type)
    {
        Map<String, String> replication = ImmutableMap.of("class", "NetworkTopologyStrategy", "DC1", "3", "DC2", "3");
        return KeyspaceMetadata.create(name, KeyspaceParams.create(true, replication, type));
    }

    private static Keyspace trackedKs()
    {
        return Keyspace.mockKS(ksm(TRACKED_KS, ReplicationType.tracked));
    }

    private static Keyspace untrackedKs()
    {
        return Keyspace.mockKS(ksm(UNTRACKED_KS, ReplicationType.untracked));
    }

    private static ClusterMetadata withExclusion(InetAddressAndPort endpoint, String keyspace, Range<Token> range)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId node = metadata.directory.peerId(endpoint);
        RangeExclusions exclusions = metadata.rangeExclusions.with(metadata.epoch.nextEpoch(),
                                                                  node,
                                                                  keyspace,
                                                                  Collections.singletonList(range));
        DistributedSchema schema = new DistributedSchema(Keyspaces.of(ksm(TRACKED_KS, ReplicationType.tracked),
                                                                     ksm(UNTRACKED_KS, ReplicationType.untracked)));
        return metadata.transformer().with(schema).with(exclusions).build().metadata;
    }

    private static ClusterMetadata withExclusion(InetAddressAndPort endpoint, Range<Token> range)
    {
        return withExclusion(endpoint, TRACKED_KS, range);
    }

    @Before
    public void setup()
    {
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(StubClusterMetadataService.forTesting());
        ClusterMetadataTestHelper.register(EP1, "DC1", "R1");
        ClusterMetadataTestHelper.register(EP2, "DC1", "R1");
        ClusterMetadataTestHelper.register(EP3, "DC1", "R1");
        ClusterMetadataTestHelper.register(EP4, "DC2", "R2");
        ClusterMetadataTestHelper.register(EP5, "DC2", "R2");
        ClusterMetadataTestHelper.register(EP6, "DC2", "R2");
    }

    private static Replica full(InetAddressAndPort ep) { return fullReplica(ep, R1); }

    private static Range<Token> range(long left, long right)
    {
        return new Range<>(tk(left), tk(right));
    }

    private static AbstractBounds<PartitionPosition> rowRange(long left, long right)
    {
        return Range.makeRowRange(tk(left), tk(right));
    }

    @Test
    public void testWriteEachQuorum()
    {
        final Token token = tk(1L);
        {
            // all full natural
            Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3", "DC2", "3"));
            EndpointsForToken natural = EndpointsForToken.of(token, full(EP1), full(EP2), full(EP3), full(EP4), full(EP5), full(EP6));
            EndpointsForToken pending = EndpointsForToken.empty(token);
            ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(ks, ConsistencyLevel.EACH_QUORUM, (cm) -> natural, (cm) -> pending, null, Predicates.alwaysTrue(), ReplicaPlans.writeAll);
            assertEquals(natural, plan.liveAndDown);
            assertEquals(natural, plan.live);
            assertEquals(natural, plan.contacts());
        }
        {
            // all natural and up, one transient in each DC
            // Note: this is confusing because it looks misconfigured as the Keyspace has never been setup with any
            // transient replicas in its replication params.
            Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3", "DC2", "3"));
            EndpointsForToken natural = EndpointsForToken.of(token, full(EP1), full(EP2), trans(EP3), full(EP4), full(EP5), trans(EP6));
            EndpointsForToken pending = EndpointsForToken.empty(token);
            ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(ks, ConsistencyLevel.EACH_QUORUM, (cm) -> natural, (cm) -> pending, Epoch.FIRST, Predicates.alwaysTrue(), ReplicaPlans.writeAll);
            assertEquals(natural, plan.liveAndDown);
            assertEquals(natural, plan.live);
            assertEquals(natural, plan.contacts());
        }
    }

    @Test
    public void excludedReplicaIsFilteredForATokenInsideTheExclusion()
    {
        ClusterMetadata metadata = withExclusion(EP1, range(10, 20));
        Predicate<Replica> notExcluded = ReplicaPlans.isNotExcluded(metadata, trackedKs(), tk(15));

        assertFalse(notExcluded.test(full(EP1)));
        assertTrue("only the excluded node is filtered", notExcluded.test(full(EP2)));
    }

    @Test
    public void excludedReplicaIsKeptForATokenOutsideTheExclusion()
    {
        ClusterMetadata metadata = withExclusion(EP1, range(10, 20));

        assertTrue(ReplicaPlans.isNotExcluded(metadata, trackedKs(), tk(25)).test(full(EP1)));
        assertTrue(ReplicaPlans.isNotExcluded(metadata, trackedKs(), tk(5)).test(full(EP1)));
    }

    @Test
    public void excludedReplicaIsFilteredPerSubRange()
    {
        ClusterMetadata metadata = withExclusion(EP1, range(10, 20));
        Keyspace ks = trackedKs();

        assertFalse("the sub-range overlapping the exclusion drops the replica",
                    ReplicaPlans.isNotExcluded(metadata, ks, rowRange(15, 25)).test(full(EP1)));
        assertTrue("an adjacent sub-range does not",
                   ReplicaPlans.isNotExcluded(metadata, ks, rowRange(20, 30)).test(full(EP1)));
    }

    @Test
    public void untrackedKeyspacesIgnoreExclusions()
    {
        ClusterMetadata metadata = withExclusion(EP1, UNTRACKED_KS, range(10, 20));

        assertTrue("exclusions only apply to mutation tracked keyspaces",
                   ReplicaPlans.isNotExcluded(metadata, untrackedKs(), tk(15)).test(full(EP1)));
    }

    @Test
    public void anUnresolvableNodeIsNotExcluded()
    {
        ClusterMetadata metadata = withExclusion(EP1, range(10, 20));
        InetAddressAndPort unregistered = InetAddressAndPort.getByNameUnchecked("127.0.99.99");
        assertTrue("precondition: the endpoint should be absent from the directory",
                   metadata.directory.peerId(unregistered) == null);

        assertFalse(RangeExclusions.isExcluded(metadata, TRACKED_KS, tk(15), unregistered));
        assertFalse(RangeExclusions.isExcluded(metadata, TRACKED_KS, rowRange(10, 20), unregistered));
        assertTrue("an unresolvable replica must not be filtered out of a read plan",
                   ReplicaPlans.isNotExcluded(metadata, trackedKs(), tk(15)).test(full(unregistered)));
    }

    @Test
    public void noReplicaIsFilteredWithoutExclusions()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        assertTrue(metadata.rangeExclusions.isEmpty());

        assertTrue(ReplicaPlans.isNotExcluded(metadata, trackedKs(), tk(15)).test(full(EP1)));
        assertTrue(ReplicaPlans.isNotExcluded(metadata, trackedKs(), rowRange(10, 20)).test(full(EP1)));
    }

    @Test
    public void fullRangeReadDropsExcludedEndpoints()
    {
        ClusterMetadata metadata = withExclusion(EP1, range(10, 20));
        ((StubClusterMetadataService) ClusterMetadataService.instance()).setMetadata(metadata);

        ReplicaPlan.ForRangeRead plan = ReplicaPlans.forFullRangeRead(trackedKs(),
                                                                     ConsistencyLevel.ONE,
                                                                     rowRange(15, 25),
                                                                     ImmutableSet.of(EP1, EP2, EP3),
                                                                     1);

        assertFalse(plan.contacts().endpoints().contains(EP1));
        assertTrue(plan.contacts().endpoints().contains(EP2));
        assertTrue(plan.contacts().endpoints().contains(EP3));
    }

    @Test
    public void fullRangeReadIsUnavailableWhenEveryEndpointIsExcluded()
    {
        ClusterMetadata metadata = withExclusion(EP1, range(10, 20));
        ((StubClusterMetadataService) ClusterMetadataService.instance()).setMetadata(metadata);

        assertThatThrownBy(() -> ReplicaPlans.forFullRangeRead(trackedKs(),
                                                              ConsistencyLevel.ONE,
                                                              rowRange(15, 25),
                                                              ImmutableSet.of(EP1),
                                                              1))
            .isInstanceOf(UnavailableException.class);
    }

    @Test
    public void fullRangeReadKeepsEndpointsExcludedForOtherRanges()
    {
        ClusterMetadata metadata = withExclusion(EP1, range(10, 20));
        ((StubClusterMetadataService) ClusterMetadataService.instance()).setMetadata(metadata);

        ReplicaPlan.ForRangeRead plan = ReplicaPlans.forFullRangeRead(trackedKs(),
                                                                     ConsistencyLevel.ONE,
                                                                     rowRange(30, 40),
                                                                     ImmutableSet.of(EP1, EP2),
                                                                     1);

        assertTrue("EP1 is excluded for (10, 20], not for (30, 40]", plan.contacts().endpoints().contains(EP1));
    }
}
