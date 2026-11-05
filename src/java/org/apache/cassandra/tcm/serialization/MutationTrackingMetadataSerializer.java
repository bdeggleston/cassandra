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

package org.apache.cassandra.tcm.serialization;

import java.io.IOException;

import org.apache.cassandra.io.AsymmetricVersionedSerializer;
import org.apache.cassandra.io.VersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/**
 * Bypasses the embedded version header and defaults to {@link org.apache.cassandra.replication.Version#V1}
 * for TCM versions prior to {@link Version#MIN_MUTATION_TRACKING_TOPOLOGY_VERSION}.
 */
public class MutationTrackingMetadataSerializer<In, Out> extends EmbeddedMetadataSerializer<In, Out, org.apache.cassandra.replication.Version>
{
    public MutationTrackingMetadataSerializer(AsymmetricVersionedSerializer<In, Out, org.apache.cassandra.replication.Version> delegate)
    {
        super(org.apache.cassandra.replication.Version::getClusterSafeVersion,
              org.apache.cassandra.replication.Version.serializer,
              delegate);
    }

    @Override
    public void serialize(In t, DataOutputPlus out, Version version) throws IOException
    {
        if (version.isBefore(Version.MIN_MUTATION_TRACKING_TOPOLOGY_VERSION))
            delegate.serialize(t, out, org.apache.cassandra.replication.Version.V1);
        else
            super.serialize(t, out, version);
    }

    @Override
    public Out deserialize(DataInputPlus in, Version version) throws IOException
    {
        if (version.isBefore(Version.MIN_MUTATION_TRACKING_TOPOLOGY_VERSION))
            return delegate.deserialize(in, org.apache.cassandra.replication.Version.V1);
        else
            return super.deserialize(in, version);
    }

    @Override
    public long serializedSize(In t, Version version)
    {
        if (version.isBefore(Version.MIN_MUTATION_TRACKING_TOPOLOGY_VERSION))
            return delegate.serializedSize(t, org.apache.cassandra.replication.Version.V1);
        else
            return super.serializedSize(t, version);
    }

    public static <In, Out> AsymmetricMetadataSerializer<In, Out> tcmMtEmbedded(AsymmetricVersionedSerializer<In, Out, org.apache.cassandra.replication.Version> delegate)
    {
        return new MutationTrackingMetadataSerializer<>(delegate);
    }

    public static <T> MetadataSerializer<T> tcmMtEmbedded(VersionedSerializer<T, org.apache.cassandra.replication.Version> delegate)
    {
        return new Single<>(delegate);
    }

    public static class Single<T> extends MutationTrackingMetadataSerializer<T, T> implements MetadataSerializer<T>
    {
        public Single(VersionedSerializer<T, org.apache.cassandra.replication.Version> delegate)
        {
            super(delegate);
        }
    }
}
