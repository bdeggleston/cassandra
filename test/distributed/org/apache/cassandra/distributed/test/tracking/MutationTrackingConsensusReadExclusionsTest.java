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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AlterRangeExclusions;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.assertNoExclusions;
import static org.apache.cassandra.distributed.test.tracking.ExclusionTestHelper.nodeIdOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class MutationTrackingConsensusReadExclusionsTest extends TestBaseImpl
{
    private static final int NODES = 4;
    private static final String KEYSPACE = "consensus_read_exclusions_ks";
    private static int cmsReplicaKey;
    private static int cmsNonReplicaKey;

    private static Cluster cluster;

    private static final List<Integer> forwardedTo = Collections.synchronizedList(new ArrayList<>());

    @BeforeClass
    public static void setup() throws IOException
    {
        org.apache.cassandra.config.CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.setInt(org.apache.cassandra.replication.Version.V2.version());
        cluster = Cluster.build()
                         .withNodes(NODES)
                         .withConfig(cfg -> cfg.with(NETWORK, GOSSIP)
                                               .set("hinted_handoff_enabled", false)
                                               .set("dynamic_snitch", false)
                                               .set("paxos_variant", "v2"))
                         .start();

        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE +
                             " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}" +
                             " AND replication_type = 'tracked'");
        cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (k int PRIMARY KEY, v int)");

        cmsReplicaKey = findKey(true);
        cmsNonReplicaKey = findKey(false);
        for (int key : new int[]{ cmsReplicaKey, cmsNonReplicaKey })
            cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".tbl (k, v) VALUES (" + key + ", 1)",
                                           ConsistencyLevel.ALL);

        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
    }

    @AfterClass
    public static void teardown()
    {
        try
        {
            if (cluster != null)
                cluster.close();
        }
        finally
        {
            org.apache.cassandra.config.CassandraRelevantProperties.MT_CLUSTER_SAFE_VERSION.reset();
        }
    }

    private static void recordForwards()
    {
        forwardedTo.clear();
        cluster.filters().outbound()
               .verbs(Verb.CONSENSUS_READ_FORWARD_REQ.id)
               .messagesMatching((from, to, message) -> {
                   forwardedTo.add(to);
                   return false;
               }).drop();
    }

    @Test
    public void anExcludedReplicaIsNotForwardedTo()
    {
        recordForwards();
        int key = cmsNonReplicaKey;
        int coordinator = nonReplica(key);
        int target = forwardTarget(coordinator, key);

        exclude(target, key);
        forwardedTo.clear();

        assertRows(serialRead(coordinator, key), row(key, 1));
        assertThat(forwardedTo).describedAs("the read must still have been forwarded").isNotEmpty();
        assertThat(forwardedTo).describedAs("but not to the excluded replica").doesNotContain(target);
    }

    @Test
    public void anExcludedReplicaForwardsInsteadOfCoordinating()
    {
        recordForwards();
        int key = cmsNonReplicaKey;
        int replica = replicas(key).iterator().next();

        assertRows(serialRead(replica, key), row(key, 1));
        assertThat(forwardedTo).describedAs("a replica coordinates its own consensus read").isEmpty();

        exclude(replica, key);

        assertRows(serialRead(replica, key), row(key, 1));
        assertThat(forwardedTo).describedAs("an excluded replica must forward instead").isNotEmpty();
        assertThat(forwardedTo).doesNotContain(replica);
    }

    @Test
    public void aForwarderBehindTheExclusionIsRefused()
    {
        recordForwards();
        int key = cmsReplicaKey;
        int coordinator = nonReplica(key);
        int target = forwardTarget(coordinator, key);

        holdBehind(coordinator);
        long excludedAt = excludeExcept(target, key, coordinator);
        assertThat(epochOf(coordinator)).describedAs("the forwarder must not have seen the exclusion").isLessThan(excludedAt);
        forwardedTo.clear();

        assertThatThrownBy(() -> serialRead(coordinator, key))
            .hasStackTraceContaining("Forwarded consensus read was refused by");
        assertThat(forwardedTo).describedAs("the forwarder must have asked the excluded replica").containsOnly(target);
    }

    @Test
    public void aLaggingReplicaCatchesUpPastItsClearedExclusion()
    {
        recordForwards();
        int key = cmsNonReplicaKey;
        int coordinator = nonReplica(key);
        int target = forwardTarget(coordinator, key);

        exclude(target, key);
        holdBehind(target);
        long clearedAt = clearExcept(target, key, target);
        assertThat(epochOf(target)).describedAs("the replica must not have seen the clear yet").isLessThan(clearedAt);
        assertThat(isLocallyExcluded(target, key)).describedAs("so it still holds itself excluded").isTrue();
        forwardedTo.clear();

        assertRows(serialRead(coordinator, key), row(key, 1));

        assertThat(forwardedTo).describedAs("the read must have gone to the lagging replica").containsOnly(target);
        assertThat(epochOf(target)).isGreaterThanOrEqualTo(clearedAt);
        assertThat(isLocallyExcluded(target, key)).isFalse();
    }

    @Test
    public void excludedReplicaIsNotPolledOrCountedByPaxosPrepare()
    {
        int key = cmsNonReplicaKey;
        List<Integer> keyReplicas = new ArrayList<>(replicas(key));
        int coordinator = keyReplicas.get(0);
        int excluded = keyReplicas.get(1);
        int otherReplica = keyReplicas.get(2);

        exclude(excluded, key);

        List<Integer> preparedTo = Collections.synchronizedList(new ArrayList<>());
        cluster.filters().outbound()
               .verbs(Verb.PAXOS2_PREPARE_REQ.id)
               .messagesMatching((from, to, message) -> {
                   preparedTo.add(to);
                   return false;
               }).drop();

        assertRows(serialRead(coordinator, key), row(key, 1));
        assertThat(preparedTo).describedAs("PaxosPrepare must not poll the excluded replica").doesNotContain(excluded);
        assertThat(preparedTo).describedAs("PaxosPrepare must poll the remaining replica").contains(otherReplica);

        cluster.filters().outbound()
               .verbs(Verb.PAXOS2_PREPARE_REQ.id)
               .to(otherReplica)
               .drop();

        assertThatThrownBy(() -> serialRead(coordinator, key))
            .satisfies(t -> assertThat(t.getClass().getName()).isEqualTo(ReadTimeoutException.class.getName()));
    }

    @After
    public void reset()
    {
        cluster.filters().reset();
        for (int node = 1; node <= NODES; node++)
            for (int key : new int[]{ cmsReplicaKey, cmsNonReplicaKey })
                alter(node, key, false);
        assertNoExclusions(cluster);
    }

    private static int forwardTarget(int coordinator, int key)
    {
        forwardedTo.clear();
        assertRows(serialRead(coordinator, key), row(key, 1));
        assertThat(forwardedTo).describedAs("a non-replica must forward a consensus read").hasSize(1);
        return forwardedTo.get(0);
    }

    private static Object[][] serialRead(int coordinator, int key)
    {
        return cluster.coordinator(coordinator).execute("SELECT k, v FROM " + KEYSPACE + ".tbl WHERE k = " + key,
                                                        ConsistencyLevel.SERIAL);
    }

    private static void holdBehind(int node)
    {
        cluster.filters().inbound()
               .verbs(Verb.TCM_REPLICATION.id, Verb.GOSSIP_DIGEST_SYN.id, Verb.GOSSIP_DIGEST_ACK.id, Verb.GOSSIP_DIGEST_ACK2.id)
               .to(node).drop();
    }

    private static void exclude(int node, int key)
    {
        alter(node, key, true);
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
    }

    private static long excludeExcept(int node, int key, int behind)
    {
        long epoch = alter(node, key, true);
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), behind);
        return epoch;
    }

    private static long clearExcept(int node, int key, int behind)
    {
        long epoch = alter(node, key, false);
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), behind);
        return epoch;
    }

    private static long alter(int node, int key, boolean add)
    {
        int nodeId = nodeIdOf(cluster, node);
        return cluster.get(1).callOnInstance(() -> {
            List<Range<Token>> ranges = Collections.singletonList(covering(key));
            return ClusterMetadataService.instance()
                                         .commit(add ? AlterRangeExclusions.add(new NodeId(nodeId), KEYSPACE, ranges)
                                                     : AlterRangeExclusions.clear(new NodeId(nodeId), KEYSPACE, ranges))
                                         .epoch.getEpoch();
        });
    }

    private static long epochOf(int node)
    {
        return cluster.get(node).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
    }

    private static boolean isLocallyExcluded(int node, int key)
    {
        return cluster.get(node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            return metadata.rangeExclusions.isExcluded(metadata.myNodeId(), KEYSPACE, covering(key));
        });
    }

    private static int findKey(boolean cmsIsReplica)
    {
        for (int key = 0; key < 1000; key++)
            if (replicas(key).contains(1) == cmsIsReplica)
                return key;
        throw new AssertionError("no key found for which node 1 is " + (cmsIsReplica ? "" : "not ") + "a replica");
    }

    private static int nonReplica(int key)
    {
        Set<Integer> replicas = replicas(key);
        for (int node = 1; node <= NODES; node++)
            if (!replicas.contains(node))
                return node;
        throw new AssertionError("every node replicates the key: " + replicas);
    }

    private static Set<Integer> replicas(int key)
    {
        String endpoints = cluster.get(1).callOnInstance(
            () -> String.join(",", StorageService.instance.getNaturalEndpointsWithPort(KEYSPACE, "tbl", Integer.toString(key))));
        Set<Integer> replicas = new HashSet<>();
        for (String endpoint : endpoints.split(","))
        {
            String host = endpoint.substring(0, endpoint.lastIndexOf(':'));
            replicas.add(Integer.parseInt(host.substring(host.lastIndexOf('.') + 1)));
        }
        return replicas;
    }

    private static Range<Token> covering(int key)
    {
        Token min = Murmur3Partitioner.instance.getMinimumToken();
        return new Range<>(min, Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes(key)));
    }
}
