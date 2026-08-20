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
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import org.apache.cassandra.dht.NormalizedRanges;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.replication.RangeExclusions;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;

/** Keyspaces and token ranges currently excluded on this node. */
public class RecoveryRequirements
{
    public static class Requirement
    {
        public final String keyspace;
        public final NormalizedRanges<Token> ranges;

        Requirement(String keyspace, NormalizedRanges<Token> ranges)
        {
            this.keyspace = keyspace;
            this.ranges = ranges;
        }

        @Override
        public String toString()
        {
            return keyspace + ' ' + ranges;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (!(o instanceof Requirement)) return false;
            Requirement that = (Requirement) o;
            return keyspace.equals(that.keyspace) && ranges.equals(that.ranges);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(keyspace, ranges);
        }
    }

    public static List<Requirement> of(ClusterMetadata metadata, NodeId node)
    {
        RangeExclusions.NodeExclusions nodeExclusions = metadata.rangeExclusions.forNode(node);
        if (nodeExclusions.isEmpty())
            return Collections.emptyList();

        List<Requirement> requirements = new ArrayList<>(nodeExclusions.keyspaces().size());
        for (String keyspace : nodeExclusions.keyspaces())
        {
            // Skip keyspaces that were dropped or no longer use mutation tracking.
            if (!RangeExclusions.hasExclusions(metadata, keyspace))
                continue;

            NormalizedRanges<Token> ranges = nodeExclusions.ranges(keyspace);
            if (!ranges.isEmpty())
                requirements.add(new Requirement(keyspace, ranges));
        }
        return requirements;
    }

    public static List<Requirement> ofSelf(ClusterMetadata metadata)
    {
        NodeId self = metadata.myNodeId();
        return self == null ? Collections.emptyList() : of(metadata, self);
    }
}
