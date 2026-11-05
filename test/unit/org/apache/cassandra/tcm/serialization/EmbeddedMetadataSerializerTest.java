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

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.UnversionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.replication.VersionedAsymmetricSerializer;
import org.apache.cassandra.replication.VersionedSerializer;

import static org.apache.cassandra.tcm.serialization.MutationTrackingMetadataSerializer.tcmMtEmbedded;

public class EmbeddedMetadataSerializerTest
{
    private static org.apache.cassandra.replication.Version originalVersion;

    @BeforeClass
    public static void setUp()
    {
        originalVersion = org.apache.cassandra.replication.Version.getClusterSafeVersion();
    }

    @AfterClass
    public static void tearDown()
    {
        org.apache.cassandra.replication.Version.setClusterSafeVersion(originalVersion);
    }

    private enum SubVersion
    {
        V1, V2;

        static final UnversionedSerializer<SubVersion> serializer = new UnversionedSerializer<>()
        {
            @Override
            public void serialize(SubVersion t, DataOutputPlus out) throws IOException
            {
                out.writeByte(t.ordinal());
            }

            @Override
            public SubVersion deserialize(DataInputPlus in) throws IOException
            {
                return values()[in.readByte()];
            }

            @Override
            public long serializedSize(SubVersion t)
            {
                return TypeSizes.BYTE_SIZE;
            }
        };
    }

    private static class GenericPayload
    {
        final String data;
        final SubVersion versionUsed;

        GenericPayload(String data, SubVersion versionUsed)
        {
            this.data = data;
            this.versionUsed = versionUsed;
        }
    }

    @Test
    public void testBaseEmbeddedMetadataSerializer() throws IOException
    {
        MetadataSerializer<GenericPayload> serializer = new EmbeddedMetadataSerializer.Single<>(
            () -> SubVersion.V2,
            SubVersion.serializer,
            new org.apache.cassandra.io.VersionedSerializer<>()
            {
                @Override
                public void serialize(GenericPayload t, DataOutputPlus out, SubVersion v) throws IOException
                {
                    out.writeUTF(t.data);
                }

                @Override
                public GenericPayload deserialize(DataInputPlus in, SubVersion v) throws IOException
                {
                    return new GenericPayload(in.readUTF(), v);
                }

                @Override
                public long serializedSize(GenericPayload t, SubVersion v)
                {
                    return TypeSizes.sizeof(t.data);
                }
            }
        );

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            GenericPayload input = new GenericPayload("test-payload", SubVersion.V2);
            serializer.serialize(input, out, Version.V0);
            Assert.assertEquals(serializer.serializedSize(input, Version.V0), out.getLength());

            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                GenericPayload deserialized = serializer.deserialize(in, Version.V0);
                Assert.assertEquals("test-payload", deserialized.data);
                Assert.assertEquals(SubVersion.V2, deserialized.versionUsed);
                Assert.assertEquals(0, in.available());
            }
        }
    }

    private static class MtPayload
    {
        final String data;
        final org.apache.cassandra.replication.Version versionUsed;

        MtPayload(String data, org.apache.cassandra.replication.Version versionUsed)
        {
            this.data = data;
            this.versionUsed = versionUsed;
        }
    }

    private static class MtPayloadSerializer implements VersionedSerializer<MtPayload>
    {
        @Override
        public void serialize(MtPayload payload, DataOutputPlus out, org.apache.cassandra.replication.Version version) throws IOException
        {
            out.writeUTF(payload.data);
            out.writeInt(version.version());
        }

        @Override
        public MtPayload deserialize(DataInputPlus in, org.apache.cassandra.replication.Version version) throws IOException
        {
            String data = in.readUTF();
            int versionInt = in.readInt();
            Assert.assertEquals(version.version(), versionInt);
            return new MtPayload(data, version);
        }

        @Override
        public long serializedSize(MtPayload payload, org.apache.cassandra.replication.Version version)
        {
            return TypeSizes.sizeof(payload.data) + TypeSizes.INT_SIZE;
        }
    }

    @Test
    public void testMutationTrackingMetadataSerializerLegacyVersion() throws IOException
    {
        MetadataSerializer<MtPayload> serializer = tcmMtEmbedded(new MtPayloadSerializer());

        MtPayload input = new MtPayload("legacy-payload", org.apache.cassandra.replication.Version.V1);
        long expectedPayloadSize = TypeSizes.sizeof(input.data) + TypeSizes.INT_SIZE;

        // V8 and V9 are both before MIN_MUTATION_TRACKING_TOPOLOGY_VERSION (V10) - no embedded header
        for (Version tcmVersion : new Version[]{ Version.V8, Version.V9 })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                serializer.serialize(input, out, tcmVersion);
                Assert.assertEquals(expectedPayloadSize, out.getLength());
                Assert.assertEquals(serializer.serializedSize(input, tcmVersion), out.getLength());

                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
                {
                    MtPayload deserialized = serializer.deserialize(in, tcmVersion);
                    Assert.assertEquals("legacy-payload", deserialized.data);
                    Assert.assertEquals(org.apache.cassandra.replication.Version.V1, deserialized.versionUsed);
                    Assert.assertEquals(0, in.available());
                }
            }
        }
    }

    @Test
    public void testMutationTrackingMetadataSerializerModernVersion() throws IOException
    {
        org.apache.cassandra.replication.Version.setClusterSafeVersion(org.apache.cassandra.replication.Version.V2);
        MetadataSerializer<MtPayload> serializer = tcmMtEmbedded(new MtPayloadSerializer());

        MtPayload input = new MtPayload("modern-payload", org.apache.cassandra.replication.Version.V2);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(input, out, Version.V10);
            Assert.assertEquals(serializer.serializedSize(input, Version.V10), out.getLength());

            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                MtPayload deserialized = serializer.deserialize(in, Version.V10);
                Assert.assertEquals("modern-payload", deserialized.data);
                Assert.assertEquals(org.apache.cassandra.replication.Version.V2, deserialized.versionUsed);
                Assert.assertEquals(0, in.available());
            }
        }
    }

    @Test
    public void testMutationTrackingMetadataSerializerAsymmetric() throws IOException
    {
        org.apache.cassandra.replication.Version.setClusterSafeVersion(org.apache.cassandra.replication.Version.V1);

        VersionedAsymmetricSerializer<Object, MtPayload> asymmetricDelegate = new VersionedAsymmetricSerializer<>()
        {
            @Override
            public void serialize(Object t, DataOutputPlus out, org.apache.cassandra.replication.Version version) throws IOException
            {
                MtPayload p = (MtPayload) t;
                out.writeUTF(p.data);
            }

            @Override
            public MtPayload deserialize(DataInputPlus in, org.apache.cassandra.replication.Version version) throws IOException
            {
                return new MtPayload(in.readUTF(), version);
            }

            @Override
            public long serializedSize(Object t, org.apache.cassandra.replication.Version version)
            {
                return TypeSizes.sizeof(((MtPayload) t).data);
            }
        };

        AsymmetricMetadataSerializer<Object, MtPayload> serializer = tcmMtEmbedded(asymmetricDelegate);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            MtPayload input = new MtPayload("asym-v9", org.apache.cassandra.replication.Version.V1);
            serializer.serialize(input, out, Version.V9);
            Assert.assertEquals(serializer.serializedSize(input, Version.V9), out.getLength());

            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                MtPayload deserialized = serializer.deserialize(in, Version.V9);
                Assert.assertEquals("asym-v9", deserialized.data);
                Assert.assertEquals(org.apache.cassandra.replication.Version.V1, deserialized.versionUsed);
            }
        }

        org.apache.cassandra.replication.Version.setClusterSafeVersion(org.apache.cassandra.replication.Version.V2);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            MtPayload input = new MtPayload("asym-v10", org.apache.cassandra.replication.Version.V2);
            serializer.serialize(input, out, Version.V10);
            Assert.assertEquals(serializer.serializedSize(input, Version.V10), out.getLength());

            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                MtPayload deserialized = serializer.deserialize(in, Version.V10);
                Assert.assertEquals("asym-v10", deserialized.data);
                Assert.assertEquals(org.apache.cassandra.replication.Version.V2, deserialized.versionUsed);
            }
        }
    }
}
