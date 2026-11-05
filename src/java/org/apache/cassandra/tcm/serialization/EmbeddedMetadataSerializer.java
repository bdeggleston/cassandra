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
import java.util.function.Supplier;

import org.apache.cassandra.io.AsymmetricVersionedSerializer;
import org.apache.cassandra.io.UnversionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/**
 * Wraps a versioned serializer whose version is embedded in the stream
 * when serialized under TCM metadata serialization.
 */
public class EmbeddedMetadataSerializer<In, Out, V> implements AsymmetricMetadataSerializer<In, Out>
{
    protected final Supplier<V> versionSupplier;
    protected final UnversionedSerializer<V> versionSerializer;
    protected final AsymmetricVersionedSerializer<In, Out, V> delegate;

    public EmbeddedMetadataSerializer(Supplier<V> versionSupplier,
                                      UnversionedSerializer<V> versionSerializer,
                                      AsymmetricVersionedSerializer<In, Out, V> delegate)
    {
        this.versionSupplier = versionSupplier;
        this.versionSerializer = versionSerializer;
        this.delegate = delegate;
    }

    @Override
    public void serialize(In t, DataOutputPlus out, Version version) throws IOException
    {
        V v = versionSupplier.get();
        versionSerializer.serialize(v, out);
        delegate.serialize(t, out, v);
    }

    @Override
    public Out deserialize(DataInputPlus in, Version version) throws IOException
    {
        V v = versionSerializer.deserialize(in);
        return delegate.deserialize(in, v);
    }

    @Override
    public long serializedSize(In t, Version version)
    {
        V v = versionSupplier.get();
        return versionSerializer.serializedSize(v) + delegate.serializedSize(t, v);
    }

    public static class Single<T, V> extends EmbeddedMetadataSerializer<T, T, V> implements MetadataSerializer<T>
    {
        public Single(Supplier<V> versionSupplier,
                      UnversionedSerializer<V> versionSerializer,
                      AsymmetricVersionedSerializer<T, T, V> delegate)
        {
            super(versionSupplier, versionSerializer, delegate);
        }
    }
}
