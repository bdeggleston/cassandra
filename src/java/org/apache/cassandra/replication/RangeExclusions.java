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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;

import javax.annotation.Nonnull;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.NormalizedRanges;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.CoordinatorBehindException;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataValue;
import org.apache.cassandra.tcm.listeners.ChangeListener;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.serialization.MetadataSerializer;

import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.cassandra.tcm.serialization.MutationTrackingMetadataSerializer.tcmMtEmbedded;
import static org.apache.cassandra.utils.CollectionSerializers.deserializeList;
import static org.apache.cassandra.utils.CollectionSerializers.deserializeMap;
import static org.apache.cassandra.utils.CollectionSerializers.serializeCollection;
import static org.apache.cassandra.utils.CollectionSerializers.serializeMap;
import static org.apache.cassandra.utils.CollectionSerializers.serializedCollectionSize;
import static org.apache.cassandra.utils.CollectionSerializers.serializedMapSize;

/**
 * Per-node, per-keyspace token ranges excluded from reads, repairs, and streaming for mutation-tracked keyspaces.
 * Excluded nodes continue to receive writes and can be omitted from shard seals (partial seals).
 * <p>
 * Stored as normalized token ranges rather than shard IDs because exclusions outlive topology changes;
 * lookups match by intersection.
 *
 * @see SealingCoordinator
 */
public class RangeExclusions implements MetadataValue<RangeExclusions>
{
    public static final RangeExclusions EMPTY = new RangeExclusions(Epoch.EMPTY, ImmutableMap.of());

    @Nonnull
    private final ImmutableMap<NodeId, NodeExclusions> exclusions;

    @Nonnull
    private final Epoch lastModified;

    public RangeExclusions(@Nonnull Epoch lastModified, @Nonnull Map<NodeId, NodeExclusions> exclusions)
    {
        checkNotNull(lastModified);
        checkNotNull(exclusions);
        this.lastModified = lastModified;
        this.exclusions = ImmutableMap.copyOf(exclusions);
    }

    public static boolean hasExclusions(ClusterMetadata metadata, String keyspace)
    {
        if (metadata.rangeExclusions.isEmpty())
            return false;

        KeyspaceMetadata ksm = metadata.schema.getKeyspaces().getNullable(keyspace);
        return ksm != null && ksm.replicationStrategy.usesMutationTracking();
    }

    public static class NewlyExcluded
    {
        public final NodeId node;
        public final String keyspace;
        public final NormalizedRanges<Token> ranges;

        private NewlyExcluded(NodeId node, String keyspace, NormalizedRanges<Token> ranges)
        {
            this.node = node;
            this.keyspace = keyspace;
            this.ranges = ranges;
        }

        @Override
        public String toString()
        {
            return node + " " + keyspace + " " + ranges;
        }
    }

    public static List<NewlyExcluded> newlyExcluded(RangeExclusions prev, RangeExclusions next)
    {
        if (next.equals(prev))
            return Collections.emptyList();

        List<NewlyExcluded> added = new ArrayList<>();
        for (NodeId node : next.excludedNodes())
        {
            for (String keyspace : next.forNode(node).keyspaces())
            {
                NormalizedRanges<Token> newRanges = next.excludedRanges(node, keyspace)
                                                       .subtract(prev.excludedRanges(node, keyspace));
                if (!newRanges.isEmpty())
                    added.add(new NewlyExcluded(node, keyspace, newRanges));
            }
        }
        return added;
    }

    public interface NewlyExcludedHandler
    {
        void onNewlyExcluded(InetAddressAndPort endpoint, String keyspace, NormalizedRanges<Token> ranges);
    }

    /**
     * Returns a metadata listener that reports newly added exclusions to {@code handler}.
     * Reports additions only so existing exclusions do not abort work started after them (such as recovery).
     */
    public static ChangeListener.Async listener(NewlyExcludedHandler handler)
    {
        return listener(false, handler);
    }

    /** Like {@link #listener}, filtered to exclusions on the local node. */
    public static ChangeListener.Async selfListener(NewlyExcludedHandler handler)
    {
        return listener(true, handler);
    }

    private static ChangeListener.Async listener(boolean selfOnly, NewlyExcludedHandler handler)
    {
        return new ChangeListener.Async()
        {
            @Override
            public void notifyPostCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
            {
                if (next.rangeExclusions == prev.rangeExclusions)
                    return;

                for (NewlyExcluded excluded : newlyExcluded(prev.rangeExclusions, next.rangeExclusions))
                {
                    if (selfOnly && !excluded.node.equals(next.myNodeId()))
                        continue;

                    InetAddressAndPort endpoint = next.directory.endpoint(excluded.node);
                    if (endpoint != null)
                        handler.onNewlyExcluded(endpoint, excluded.keyspace, excluded.ranges);
                }
            }
        };
    }

    public static Range<Token> firstExcluded(ClusterMetadata metadata, String keyspace, Iterable<Range<Token>> ranges, NodeId nodeId)
    {
        if (!hasExclusions(metadata, keyspace))
            return null;

        for (Range<Token> range : ranges)
        {
            if (metadata.rangeExclusions.isExcluded(nodeId, keyspace, range))
                return range;
        }
        return null;
    }

    public static Range<Token> firstExcluded(ClusterMetadata metadata, String keyspace, Iterable<Range<Token>> ranges, InetAddressAndPort endpoint)
    {
        return firstExcluded(metadata, keyspace, ranges, metadata.directory.peerId(endpoint));
    }

    public static Range<Token> firstExcluded(ClusterMetadata metadata, String keyspace, Iterable<Range<Token>> ranges)
    {
        return firstExcluded(metadata, keyspace, ranges, metadata.myNodeId());
    }

    public static boolean isExcluded(ClusterMetadata metadata, String keyspace, Token token, NodeId nodeId)
    {
        return hasExclusions(metadata, keyspace) && metadata.rangeExclusions.isExcluded(nodeId, keyspace, token);
    }

    public static boolean isExcluded(ClusterMetadata metadata, String keyspace, Token token, InetAddressAndPort endpoint)
    {
        return isExcluded(metadata, keyspace, token, metadata.directory.peerId(endpoint));
    }

    public static boolean isExcluded(ClusterMetadata metadata, String keyspace, Token token)
    {
        return isExcluded(metadata, keyspace, token, metadata.myNodeId());
    }

    public static boolean isExcluded(ClusterMetadata metadata, String keyspace, Range<Token> range, NodeId nodeId)
    {
        return hasExclusions(metadata, keyspace) && metadata.rangeExclusions.isExcluded(nodeId, keyspace, range);
    }

    public static boolean isExcluded(ClusterMetadata metadata, String keyspace, Range<Token> range, InetAddressAndPort endpoint)
    {
        return isExcluded(metadata, keyspace, range, metadata.directory.peerId(endpoint));
    }

    public static boolean isExcluded(ClusterMetadata metadata, String keyspace, Range<Token> range)
    {
        return isExcluded(metadata, keyspace, range, metadata.myNodeId());
    }

    public static boolean isExcluded(ClusterMetadata metadata, String keyspace, AbstractBounds<PartitionPosition> range, NodeId nodeId)
    {
        return hasExclusions(metadata, keyspace) && metadata.rangeExclusions.isExcluded(nodeId, keyspace, range);
    }

    public static boolean isExcluded(ClusterMetadata metadata, String keyspace, AbstractBounds<PartitionPosition> range, InetAddressAndPort endpoint)
    {
        return isExcluded(metadata, keyspace, range, metadata.directory.peerId(endpoint));
    }

    public static boolean isExcluded(ClusterMetadata metadata, String keyspace, AbstractBounds<PartitionPosition> range)
    {
        return isExcluded(metadata, keyspace, range, metadata.myNodeId());
    }

    /** Rejects a request if {@code isExcluded} holds, catching up cluster metadata first when the sender's epoch is ahead. */
    public static ClusterMetadata checkNotExcluded(Message<?> message,
                                                   Predicate<ClusterMetadata> isExcluded,
                                                   Function<ClusterMetadata, String> failureMessage)
    {
        return checkNotExcluded(ClusterMetadata.current(), message, message.from(), isExcluded, failureMessage);
    }

    public static ClusterMetadata checkNotExcluded(ClusterMetadata metadata,
                                                   Message<?> message,
                                                   Predicate<ClusterMetadata> isExcluded,
                                                   Function<ClusterMetadata, String> failureMessage)
    {
        return checkNotExcluded(metadata, message, message.from(), isExcluded, failureMessage);
    }

    public static ClusterMetadata checkNotExcluded(ClusterMetadata metadata,
                                                   Message<?> message,
                                                   InetAddressAndPort peer,
                                                   Predicate<ClusterMetadata> isExcluded,
                                                   Function<ClusterMetadata, String> failureMessage)
    {
        if (!isExcluded.test(metadata))
            return metadata;

        if (message.epoch().isAfter(metadata.epoch))
        {
            metadata = ClusterMetadataService.instance().fetchLogFromPeerOrCMS(metadata, peer, message.epoch());
            if (!isExcluded.test(metadata))
                return metadata;
        }

        throw new CoordinatorBehindException(failureMessage.apply(metadata));
    }

    @Override
    public RangeExclusions withLastModified(Epoch epoch)
    {
        return new RangeExclusions(epoch, exclusions);
    }

    @Override
    public Epoch lastModified()
    {
        return lastModified;
    }

    public static class NodeExclusions
    {
        public static final NodeExclusions EMPTY = new NodeExclusions(ImmutableMap.of());

        @Nonnull
        private final ImmutableMap<String, NormalizedRanges<Token>> byKeyspace;

        private NodeExclusions(@Nonnull ImmutableMap<String, NormalizedRanges<Token>> byKeyspace)
        {
            this.byKeyspace = byKeyspace;
        }

        public static NodeExclusions of(@Nonnull String keyspace, @Nonnull Collection<Range<Token>> ranges)
        {
            NormalizedRanges<Token> normalized = NormalizedRanges.normalizedRanges(ranges);
            return normalized.isEmpty() ? EMPTY : new NodeExclusions(ImmutableMap.of(keyspace, normalized));
        }

        public boolean isEmpty()
        {
            return byKeyspace.isEmpty();
        }

        @Nonnull
        public NormalizedRanges<Token> ranges(@Nonnull String keyspace)
        {
            NormalizedRanges<Token> ranges = byKeyspace.get(keyspace);
            return ranges != null ? ranges : NormalizedRanges.empty();
        }

        @Nonnull
        public Set<String> keyspaces()
        {
            return byKeyspace.keySet();
        }

        public boolean isExcluded(@Nonnull String keyspace, @Nonnull Token token)
        {
            NormalizedRanges<Token> ranges = ranges(keyspace);
            return !ranges.isEmpty() && ranges.intersects(token);
        }

        public boolean isExcluded(@Nonnull String keyspace, @Nonnull Range<Token> range)
        {
            NormalizedRanges<Token> ranges = ranges(keyspace);
            return !ranges.isEmpty() && ranges.intersects(range);
        }

        public boolean isExcluded(@Nonnull String keyspace, @Nonnull AbstractBounds<PartitionPosition> bounds)
        {
            NormalizedRanges<Token> ranges = ranges(keyspace);
            return !ranges.isEmpty() && intersects(ranges, bounds);
        }

        public boolean isExcluded(@Nonnull String keyspace)
        {
            return !ranges(keyspace).isEmpty();
        }

        NodeExclusions with(@Nonnull String keyspace, @Nonnull Collection<Range<Token>> ranges)
        {
            if (ranges.isEmpty())
                return this;

            NormalizedRanges<Token> existing = ranges(keyspace);
            NormalizedRanges<Token> merged = union(existing, NormalizedRanges.normalizedRanges(ranges));
            return merged.equals(existing) ? this : withRanges(keyspace, merged);
        }

        NodeExclusions without(@Nonnull String keyspace, @Nonnull Collection<Range<Token>> ranges)
        {
            NormalizedRanges<Token> existing = ranges(keyspace);
            if (existing.isEmpty() || ranges.isEmpty())
                return this;

            NormalizedRanges<Token> remaining = existing.subtract(NormalizedRanges.normalizedRanges(ranges));
            return remaining.equals(existing) ? this : withRanges(keyspace, remaining);
        }

        NodeExclusions withoutKeyspace(@Nonnull String keyspace)
        {
            return byKeyspace.containsKey(keyspace) ? withRanges(keyspace, NormalizedRanges.empty()) : this;
        }

        private NodeExclusions withRanges(String keyspace, NormalizedRanges<Token> ranges)
        {
            ImmutableMap.Builder<String, NormalizedRanges<Token>> updated = ImmutableMap.builder();
            for (Map.Entry<String, NormalizedRanges<Token>> entry : byKeyspace.entrySet())
            {
                if (!entry.getKey().equals(keyspace))
                    updated.put(entry.getKey(), entry.getValue());
            }
            if (!ranges.isEmpty())
                updated.put(keyspace, ranges);
            return new NodeExclusions(updated.build());
        }

        private static NormalizedRanges<Token> union(NormalizedRanges<Token> a, NormalizedRanges<Token> b)
        {
            if (a.isEmpty())
                return b;
            if (b.isEmpty())
                return a;
            List<Range<Token>> combined = new ArrayList<>(a.size() + b.size());
            combined.addAll(a);
            combined.addAll(b);
            return NormalizedRanges.normalizedRanges(combined);
        }

        private static boolean intersects(NormalizedRanges<Token> ranges, AbstractBounds<PartitionPosition> bounds)
        {
            for (AbstractBounds<PartitionPosition> unwrapped : bounds.unwrap())
            {
                for (Range<Token> excluded : ranges)
                {
                    if (Range.intersectionAndRemainder(unwrapped, excluded).left != null)
                        return true;
                }
            }
            return false;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            return byKeyspace.equals(((NodeExclusions) o).byKeyspace);
        }

        @Override
        public int hashCode()
        {
            return byKeyspace.hashCode();
        }

        @Override
        public String toString()
        {
            return byKeyspace.toString();
        }

        static final MetadataSerializer<NodeExclusions> serializer = new MetadataSerializer<>()
        {
            @Override
            public void serialize(NodeExclusions t, DataOutputPlus out, org.apache.cassandra.tcm.serialization.Version version) throws IOException
            {
                serializeMap(t.byKeyspace, out, version, keyspaceSerializer, rangesSerializer);
            }

            @Override
            public NodeExclusions deserialize(DataInputPlus in, org.apache.cassandra.tcm.serialization.Version version) throws IOException
            {
                Map<String, NormalizedRanges<Token>> byKeyspace =
                    deserializeMap(in, version, keyspaceSerializer, rangesSerializer, Maps::newHashMapWithExpectedSize);
                return new NodeExclusions(ImmutableMap.copyOf(byKeyspace));
            }

            @Override
            public long serializedSize(NodeExclusions t, org.apache.cassandra.tcm.serialization.Version version)
            {
                return serializedMapSize(t.byKeyspace, version, keyspaceSerializer, rangesSerializer);
            }
        };
    }

    @Nonnull
    public NodeExclusions forNode(@Nonnull NodeId node)
    {
        NodeExclusions forNode = exclusions.get(node);
        return forNode != null ? forNode : NodeExclusions.EMPTY;
    }

    public boolean isExcluded(@Nonnull NodeId node, @Nonnull String keyspace, @Nonnull Token token)
    {
        return forNode(node).isExcluded(keyspace, token);
    }

    public boolean isExcluded(@Nonnull NodeId node, @Nonnull String keyspace, @Nonnull Range<Token> range)
    {
        return forNode(node).isExcluded(keyspace, range);
    }

    public boolean isExcluded(@Nonnull NodeId node, @Nonnull String keyspace, @Nonnull AbstractBounds<PartitionPosition> bounds)
    {
        return forNode(node).isExcluded(keyspace, bounds);
    }

    public boolean isExcluded(@Nonnull NodeId node, @Nonnull String keyspace)
    {
        return forNode(node).isExcluded(keyspace);
    }

    public boolean isExcluded(@Nonnull NodeId node)
    {
        return !forNode(node).isEmpty();
    }

    @Nonnull
    public NormalizedRanges<Token> excludedRanges(@Nonnull NodeId node, @Nonnull String keyspace)
    {
        return forNode(node).ranges(keyspace);
    }

    @Nonnull
    public Set<NodeId> excludedNodes()
    {
        return exclusions.keySet();
    }

    public boolean isEmpty()
    {
        return exclusions.isEmpty();
    }

    public RangeExclusions with(@Nonnull Epoch epoch,
                                @Nonnull NodeId node,
                                @Nonnull String keyspace,
                                @Nonnull Collection<Range<Token>> ranges)
    {
        checkNotNull(epoch);
        checkNotNull(node);
        checkNotNull(keyspace);
        checkNotNull(ranges);
        return withNode(epoch, node, forNode(node).with(keyspace, ranges));
    }

    public RangeExclusions without(@Nonnull Epoch epoch,
                                   @Nonnull NodeId node,
                                   @Nonnull String keyspace,
                                   @Nonnull Collection<Range<Token>> ranges)
    {
        checkNotNull(epoch);
        checkNotNull(node);
        checkNotNull(keyspace);
        checkNotNull(ranges);
        return withNode(epoch, node, forNode(node).without(keyspace, ranges));
    }

    public RangeExclusions without(@Nonnull Epoch epoch, @Nonnull NodeId node, @Nonnull String keyspace)
    {
        checkNotNull(epoch);
        checkNotNull(node);
        checkNotNull(keyspace);
        return withNode(epoch, node, forNode(node).withoutKeyspace(keyspace));
    }

    public RangeExclusions without(@Nonnull Epoch epoch, @Nonnull NodeId node)
    {
        checkNotNull(epoch);
        checkNotNull(node);
        return withNode(epoch, node, NodeExclusions.EMPTY);
    }

    private RangeExclusions withNode(Epoch epoch, NodeId node, NodeExclusions updatedForNode)
    {
        NodeExclusions existing = forNode(node);
        if (updatedForNode.equals(existing))
            return this;

        ImmutableMap.Builder<NodeId, NodeExclusions> updated = ImmutableMap.builder();
        for (Map.Entry<NodeId, NodeExclusions> entry : exclusions.entrySet())
        {
            if (!entry.getKey().equals(node))
                updated.put(entry.getKey(), entry.getValue());
        }
        if (!updatedForNode.isEmpty())
            updated.put(node, updatedForNode);

        return new RangeExclusions(epoch, updated.build());
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        RangeExclusions that = (RangeExclusions) o;
        return exclusions.equals(that.exclusions) && lastModified.equals(that.lastModified);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(exclusions, lastModified);
    }

    @Override
    public String toString()
    {
        return "RangeExclusions{" + exclusions + ", lastModified=" + lastModified + '}';
    }

    private static final MetadataSerializer<String> keyspaceSerializer = new MetadataSerializer<>()
    {
        @Override
        public void serialize(String keyspace, DataOutputPlus out, org.apache.cassandra.tcm.serialization.Version version) throws IOException
        {
            out.writeUTF(keyspace);
        }

        @Override
        public String deserialize(DataInputPlus in, org.apache.cassandra.tcm.serialization.Version version) throws IOException
        {
            return in.readUTF();
        }

        @Override
        public long serializedSize(String keyspace, org.apache.cassandra.tcm.serialization.Version version)
        {
            return TypeSizes.sizeof(keyspace);
        }
    };

    private static final MetadataSerializer<NormalizedRanges<Token>> rangesSerializer = new MetadataSerializer<>()
    {
        @Override
        public void serialize(NormalizedRanges<Token> ranges, DataOutputPlus out, org.apache.cassandra.tcm.serialization.Version version) throws IOException
        {
            serializeCollection(ranges, out, version, Range.serializer);
        }

        @Override
        public NormalizedRanges<Token> deserialize(DataInputPlus in, org.apache.cassandra.tcm.serialization.Version version) throws IOException
        {
            return NormalizedRanges.normalizedRanges(deserializeList(in, version, Range.serializer));
        }

        @Override
        public long serializedSize(NormalizedRanges<Token> ranges, org.apache.cassandra.tcm.serialization.Version version)
        {
            return serializedCollectionSize(ranges, version, Range.serializer);
        }
    };

    public static final MetadataSerializer<RangeExclusions> serializer = tcmMtEmbedded(new Serializer());

    public static class Serializer implements VersionedSerializer<RangeExclusions>
    {
        @Override
        public void serialize(RangeExclusions t, DataOutputPlus out, Version version) throws IOException
        {
            Epoch.serializer.serialize(t.lastModified, out, version.tcmVersion());
            serializeMap(t.exclusions, out, version.tcmVersion(), NodeId.serializer, NodeExclusions.serializer);
        }

        @Override
        public RangeExclusions deserialize(DataInputPlus in, Version version) throws IOException
        {
            Epoch lastModified = Epoch.serializer.deserialize(in, version.tcmVersion());
            Map<NodeId, NodeExclusions> exclusions =
                deserializeMap(in, version.tcmVersion(), NodeId.serializer, NodeExclusions.serializer, Maps::newHashMapWithExpectedSize);
            return new RangeExclusions(lastModified, exclusions);
        }

        @Override
        public long serializedSize(RangeExclusions t, Version version)
        {
            return Epoch.serializer.serializedSize(t.lastModified, version.tcmVersion())
                   + serializedMapSize(t.exclusions, version.tcmVersion(), NodeId.serializer, NodeExclusions.serializer);
        }
    }
}
