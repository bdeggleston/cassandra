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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.agrona.collections.IntArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.replication.Participants;
import org.apache.cassandra.replication.ShardMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeId;

import static java.util.Comparator.comparing;

/** Orders non-excluded shard participants to query for sealed sets and mutation fetches. */
class RecoveryCandidates
{
    private static final Logger logger = LoggerFactory.getLogger(RecoveryCandidates.class);

    private RecoveryCandidates()
    {
    }

    static List<InetAddressAndPort> forGeneration(ClusterMetadata metadata, ShardMetadata generation)
    {
        return forGeneration(metadata, generation, FailureDetector.instance::isAlive);
    }

    @VisibleForTesting
    static List<InetAddressAndPort> forGeneration(ClusterMetadata metadata, ShardMetadata generation,
                                                 Predicate<InetAddressAndPort> isAlive)
    {
        return forParticipants(metadata, generation.keyspace, generation.range, generation.participants, isAlive);
    }

    static List<InetAddressAndPort> forRange(ClusterMetadata metadata, String keyspace, Range<Token> range)
    {
        return forRange(metadata, keyspace, range, FailureDetector.instance::isAlive);
    }

    @VisibleForTesting
    static List<InetAddressAndPort> forRange(ClusterMetadata metadata, String keyspace, Range<Token> range,
                                            Predicate<InetAddressAndPort> isAlive)
    {
        KeyspaceMetadata ksm = metadata.schema.getKeyspaceMetadata(keyspace);
        if (ksm == null)
            throw new IllegalStateException(String.format("Keyspace %s does not exist", keyspace));

        Set<Integer> participantIds = new HashSet<>();
        metadata.placements.get(ksm.params.replication).writes.forEach((fullTokenRange, forRange) -> {
            if (fullTokenRange.intersects(range))
            {
                for (InetAddressAndPort ep : forRange.endpoints())
                {
                    NodeId id = metadata.directory.peerId(ep);
                    if (id != null)
                        participantIds.add(id.id());
                }
            }
        });

        IntArrayList list = new IntArrayList(participantIds.size(), IntArrayList.DEFAULT_NULL_VALUE);
        participantIds.forEach(list::add);
        return forParticipants(metadata, keyspace, range, new Participants(list), isAlive);
    }

    private static List<InetAddressAndPort> forParticipants(ClusterMetadata metadata, String keyspace, Range<Token> range,
                                                           Participants participants, Predicate<InetAddressAndPort> isAlive)
    {
        NodeId self = metadata.myNodeId();
        Location localLocation = metadata.directory.location(self);
        String localDatacenter = localLocation == null ? null : localLocation.datacenter;

        List<Candidate> eligible = new ArrayList<>(participants.size());
        for (int participant : participants.asSet())
        {
            NodeId id = new NodeId(participant);
            if (id.equals(self) || metadata.rangeExclusions.isExcluded(id, keyspace, range))
                continue;

            InetAddressAndPort endpoint = metadata.directory.endpoint(id);
            if (endpoint == null)
                continue;

            Location location = metadata.directory.location(id);
            boolean local = localDatacenter != null && location != null && localDatacenter.equals(location.datacenter);
            eligible.add(new Candidate(endpoint, isAlive.test(endpoint), local));
        }

        eligible.sort(comparing((Candidate candidate) -> !candidate.alive)
                      .thenComparing(candidate -> !candidate.localDatacenter));

        List<InetAddressAndPort> ordered = new ArrayList<>(eligible.size());
        boolean anyAlive = false;
        for (Candidate candidate : eligible)
        {
            ordered.add(candidate.endpoint);
            anyAlive |= candidate.alive;
        }

        if (!ordered.isEmpty() && !anyAlive)
            logger.debug("No participant of {} {} is recorded as reachable; asking all {} of them anyway",
                         keyspace, range, ordered.size());

        return ordered;
    }

    static List<InetAddressAndPort> preferring(@Nullable InetAddressAndPort preferred, List<InetAddressAndPort> candidates)
    {
        return preferring(preferred, candidates, FailureDetector.instance::isAlive);
    }

    @VisibleForTesting
    static List<InetAddressAndPort> preferring(@Nullable InetAddressAndPort preferred, List<InetAddressAndPort> candidates,
                                               Predicate<InetAddressAndPort> isAlive)
    {
        if (preferred == null || !isAlive.test(preferred))
            return candidates;

        int at = candidates.indexOf(preferred);
        if (at <= 0)
            return candidates;

        List<InetAddressAndPort> ordered = new ArrayList<>(candidates);
        ordered.remove(at);
        ordered.add(0, preferred);
        return ordered;
    }

    private static final class Candidate
    {
        final InetAddressAndPort endpoint;
        final boolean alive;
        final boolean localDatacenter;

        Candidate(InetAddressAndPort endpoint, boolean alive, boolean localDatacenter)
        {
            this.endpoint = endpoint;
            this.alive = alive;
            this.localDatacenter = localDatacenter;
        }
    }
}
