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
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.CassandraTestBase;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.io.Serializers;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.replication.recovery.RecoveryInfo;

import static java.util.Collections.singleton;
import static java.util.Collections.singletonList;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class ShardMetadataSerializationTest extends CassandraTestBase
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        ClusterMetadataTestHelper.setInstanceForTest();
    }

    @Test
    public void serializedSizeMatchesBytesWritten() throws IOException
    {
        try (DataOutputBuffer output = new DataOutputBuffer())
        {
            Serializers.testSerde(output, ShardMetadata.serializer,
                                  shardMetadata(ShardState.SEALED, new Participants(Arrays.asList(7, 9))), Version.CURRENT);
        }
    }

    @Test
    public void sealStateAndExcludedSetSurviveTheRoundTrip() throws IOException
    {
        ShardMetadata partial = roundTrip(shardMetadata(ShardState.SEALED, new Participants(singletonList(7))));
        assertEquals(ShardState.SEALED, partial.state);
        assertEquals(singleton(7), partial.excludedFromSeal.asSet());
        assertTrue(partial.isPartiallySealed());

        ShardMetadata full = roundTrip(shardMetadata(ShardState.SEALED, Participants.EMPTY));
        assertEquals(ShardState.SEALED, full.state);
        assertTrue(full.excludedFromSeal.asSet().isEmpty());
        assertFalse("a full seal must not reload as partial", full.isPartiallySealed());

        ShardMetadata unsealed = roundTrip(shardMetadata(ShardState.SEALING, Participants.EMPTY));
        assertEquals(ShardState.SEALING, unsealed.state);
        assertFalse(unsealed.isPartiallySealed());
    }

    @Test
    public void sealStateIsNotPartOfIdentity()
    {
        ShardMetadata unsealed = shardMetadata(ShardState.SEALING, Participants.EMPTY);
        ShardMetadata partial = shardMetadata(ShardState.SEALED, new Participants(singletonList(7)));
        ShardMetadata full = shardMetadata(ShardState.SEALED, Participants.EMPTY);

        assertEquals("the same shard reported with different seal state must compare equal", unsealed, partial);
        assertEquals(partial, full);
        assertEquals(unsealed.hashCode(), partial.hashCode());

        Set<ShardMetadata> merged = new HashSet<>();
        merged.add(unsealed);
        merged.add(partial);
        merged.add(full);
        assertEquals("unioning peers' reports must not duplicate the shard", 1, merged.size());

        assertFalse(unsealed.equals(new ShardMetadata("other_ks", 1L, range(), participants(), ShardState.SEALING, Participants.EMPTY)));
    }

    @Test
    public void recoveryInfoCarriesSealedAndUnsealedGenerations() throws IOException
    {
        long logId = CoordinatorLogId.asLong(1, 1);
        MutationId first = new MutationId(logId, 1, 1);
        MutationId second = new MutationId(logId, 5, 1);
        Log2OffsetsMap.Immutable.Builder sealedSet = new Log2OffsetsMap.Immutable.Builder();
        sealedSet.add(first);
        sealedSet.add(second);

        RecoveryInfo sealed = roundTrip(RecoveryInfo.forTesting(true, sealedSet.build(),
                                                                new Participants(singletonList(7))));
        assertTrue(sealed.known);
        assertFalse("a sealed generation is something to recover", sealed.isSealing());
        assertTrue("its sealed set is the target to reach", sealed.sealedSet.contains(first));
        assertTrue(sealed.sealedSet.contains(second));
        assertEquals(singleton(7), sealed.excluded.asSet());

        RecoveryInfo unsealed = roundTrip(RecoveryInfo.forTesting(true, null, Participants.EMPTY));
        assertTrue(unsealed.known);
        assertTrue("an unsealed generation is something to wait for, not recover", unsealed.isSealing());
        assertNull(unsealed.sealedSet);

        RecoveryInfo notHeld = roundTrip(RecoveryInfo.forTesting(false, null, Participants.EMPTY));
        assertFalse("a generation this node does not hold is not an answer", notHeld.known);
        assertFalse("it must not read as a generation still sealing", notHeld.isSealing());
    }

    private static RecoveryInfo roundTrip(RecoveryInfo response)
        throws IOException
    {
        try (DataOutputBuffer output = new DataOutputBuffer())
        {
            RecoveryInfo.serializer.serialize(response, output, Version.CURRENT);
            return RecoveryInfo.serializer.deserialize(
                new DataInputBuffer(output.unsafeGetBufferAndFlip(), false), Version.CURRENT);
        }
    }

    private static ShardMetadata roundTrip(ShardMetadata metadata) throws IOException
    {
        try (DataOutputBuffer output = new DataOutputBuffer())
        {
            ShardMetadata.serializer.serialize(metadata, output, Version.CURRENT);
            return ShardMetadata.serializer.deserialize(new DataInputBuffer(output.unsafeGetBufferAndFlip(), false),
                                                        Version.CURRENT);
        }
    }

    private static ShardMetadata shardMetadata(ShardState state, Participants excludedFromSeal)
    {
        return new ShardMetadata("test_ks", 1L, range(), participants(), state, excludedFromSeal);
    }

    private static Range<Token> range()
    {
        return new Range<>(new ByteOrderedPartitioner.BytesToken("key1".getBytes()),
                           new ByteOrderedPartitioner.BytesToken("key100".getBytes()));
    }

    private static Participants participants()
    {
        return new Participants(Arrays.asList(1, 2, 3));
    }
}
