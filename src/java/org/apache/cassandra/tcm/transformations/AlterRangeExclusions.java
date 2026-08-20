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

package org.apache.cassandra.tcm.transformations;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;

import javax.annotation.Nonnull;

import com.google.common.collect.ImmutableMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.replication.MutationTrackingShards;
import org.apache.cassandra.replication.MutationTrackingShards.ShardKey;
import org.apache.cassandra.replication.MutationTrackingShards.ShardValue;
import org.apache.cassandra.replication.RangeExclusions;
import org.apache.cassandra.replication.ShardState;
import org.apache.cassandra.replication.Version;
import org.apache.cassandra.replication.VersionedAsymmetricSerializer;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.sequences.LockedRanges;
import org.apache.cassandra.tcm.serialization.AsymmetricMetadataSerializer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.cassandra.exceptions.ExceptionCode.INVALID;
import static org.apache.cassandra.tcm.ClusterMetadata.Transformer;
import static org.apache.cassandra.tcm.serialization.MutationTrackingMetadataSerializer.tcmMtEmbedded;
import static org.apache.cassandra.utils.CollectionSerializers.deserializeList;
import static org.apache.cassandra.utils.CollectionSerializers.serializeCollection;
import static org.apache.cassandra.utils.CollectionSerializers.serializedCollectionSize;

/**
 * Adds or removes token ranges in a node's {@link RangeExclusions}.
 * {@link Operation#CLEAR} is self-certified by the recovering node after local recovery completes,
 * matching {@link AdvanceMutationTrackingMigration}.
 */
public class AlterRangeExclusions implements Transformation
{
    private static final Logger logger = LoggerFactory.getLogger(AlterRangeExclusions.class);
    public static final AsymmetricMetadataSerializer<Transformation, AlterRangeExclusions> serializer = tcmMtEmbedded(new Serializer());

    public enum Operation
    {
        ADD, CLEAR;

        private static final Operation[] VALUES = values();

        static Operation fromOrdinal(int ordinal)
        {
            checkArgument(ordinal >= 0 && ordinal < VALUES.length, "Unknown AlterRangeExclusions.Operation %s", ordinal);
            return VALUES[ordinal];
        }
    }

    @Nonnull
    public final Operation operation;

    @Nonnull
    public final NodeId node;

    @Nonnull
    public final String keyspace;

    @Nonnull
    public final Collection<Range<Token>> ranges;

    public AlterRangeExclusions(@Nonnull Operation operation,
                                @Nonnull NodeId node,
                                @Nonnull String keyspace,
                                @Nonnull Collection<Range<Token>> ranges)
    {
        checkNotNull(operation, "operation should not be null");
        checkNotNull(node, "node should not be null");
        checkNotNull(keyspace, "keyspace should not be null");
        checkArgument(ranges != null && !ranges.isEmpty(), "ranges should not be null/empty");
        this.operation = operation;
        this.node = node;
        this.keyspace = keyspace;
        this.ranges = ranges;
    }

    public static AlterRangeExclusions add(NodeId node, String keyspace, Collection<Range<Token>> ranges)
    {
        return new AlterRangeExclusions(Operation.ADD, node, keyspace, ranges);
    }

    public static AlterRangeExclusions clear(NodeId node, String keyspace, Collection<Range<Token>> ranges)
    {
        return new AlterRangeExclusions(Operation.CLEAR, node, keyspace, ranges);
    }

    @Override
    public Kind kind()
    {
        return Kind.ALTER_RANGE_EXCLUSIONS;
    }

    @Override
    public Result execute(ClusterMetadata prev)
    {
        if (operation == Operation.ADD && prev.directory.endpoint(node) == null)
            return new Rejected(INVALID, String.format("Unknown node %s", node));

        Transformer transformer = prev.transformer();
        RangeExclusions updated = operation == Operation.ADD
                                  ? prev.rangeExclusions.with(transformer.epoch(), node, keyspace, ranges)
                                  : prev.rangeExclusions.without(transformer.epoch(), node, keyspace, ranges);

        if (updated == prev.rangeExclusions)
            logger.debug("{} for node {} over ranges {} of keyspace {} was a no-op", operation, node, ranges, keyspace);
        else if (operation == Operation.ADD)
            logger.info("Excluding node {} for ranges {} of keyspace {}", node, ranges, keyspace);
        else
            logger.info("Clearing exclusion of node {} for ranges {} of keyspace {}", node, ranges, keyspace);

        transformer = transformer.with(updated);

        if (operation == Operation.CLEAR)
        {
            ImmutableMap<ShardKey, ShardValue> ksShards = prev.mutationTrackingShards.keyspaces.get(keyspace);
            if (ksShards != null)
            {
                for (Map.Entry<ShardKey, ShardValue> entry : ksShards.entrySet())
                {
                    ShardKey key = entry.getKey();
                    ShardValue value = entry.getValue();
                    if (value.state == ShardState.SEALING && Range.intersects(ranges, Collections.singleton(key.range)))
                    {
                        return new Rejected(INVALID, String.format("Cannot clear exclusion for node %s on keyspace %s: shard %s is currently SEALING",
                                                                   node, keyspace, key));
                    }
                }

                MutationTrackingShards updatedShards = prev.mutationTrackingShards.withoutExcluded(
                    node.id(), (ks, key) -> ks.equals(keyspace) && !updated.isExcluded(node, keyspace, key.range));
                if (updatedShards != prev.mutationTrackingShards)
                    transformer = transformer.with(updatedShards);
            }
        }

        return Transformation.success(transformer, LockedRanges.AffectedRanges.EMPTY);
    }

    @Override
    public String toString()
    {
        return "AlterRangeExclusions{" + operation +
               ", node=" + node +
               ", keyspace=" + keyspace +
               ", ranges=" + ranges + '}';
    }

    public static class Serializer implements VersionedAsymmetricSerializer<Transformation, AlterRangeExclusions>
    {
        @Override
        public void serialize(Transformation t, DataOutputPlus out, Version version) throws IOException
        {
            AlterRangeExclusions v = (AlterRangeExclusions) t;
            out.writeByte(v.operation.ordinal());
            NodeId.serializer.serialize(v.node, out, version.tcmVersion());
            out.writeUTF(v.keyspace);
            serializeCollection(v.ranges, out, version.tcmVersion(), Range.serializer);
        }

        @Override
        public AlterRangeExclusions deserialize(DataInputPlus in, Version version) throws IOException
        {
            Operation operation = Operation.fromOrdinal(in.readByte());
            NodeId node = NodeId.serializer.deserialize(in, version.tcmVersion());
            String keyspace = in.readUTF();
            Collection<Range<Token>> ranges = deserializeList(in, version.tcmVersion(), Range.serializer);
            return new AlterRangeExclusions(operation, node, keyspace, ranges);
        }

        @Override
        public long serializedSize(Transformation t, Version version)
        {
            AlterRangeExclusions v = (AlterRangeExclusions) t;
            return TypeSizes.BYTE_SIZE
                   + NodeId.serializer.serializedSize(v.node, version.tcmVersion())
                   + TypeSizes.sizeof(v.keyspace)
                   + serializedCollectionSize(v.ranges, version.tcmVersion(), Range.serializer);
        }
    }
}
