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

import java.io.IOException;
import java.util.concurrent.TimeoutException;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.replication.Log2OffsetsMap;
import org.apache.cassandra.replication.MutationTrackingService;
import org.apache.cassandra.replication.Participants;
import org.apache.cassandra.replication.ShardMetadata;
import org.apache.cassandra.replication.Version;
import org.apache.cassandra.replication.VersionedSerializer;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static java.lang.String.format;

/**
 * Peer response for a shard being recovered.
 * Any non-excluded participant holds the full sealed set, so the first valid response suffices.
 */
public final class RecoveryInfo
{
    private static final RecoveryInfo UNKNOWN_SHARD = new RecoveryInfo(false, null, Participants.EMPTY);
    private static final RecoveryInfo UNSEALED_SHARD = new RecoveryInfo(true, null, Participants.EMPTY);;

    public final boolean known;

    @Nullable
    public final Log2OffsetsMap.Immutable sealedSet;

    public final Participants excluded;

    private RecoveryInfo(boolean known, @Nullable Log2OffsetsMap.Immutable sealedSet, Participants excluded)
    {
        this.known = known;
        this.sealedSet = sealedSet;
        this.excluded = excluded;
    }

    public static RecoveryInfo unknownShard()
    {
        return UNKNOWN_SHARD;
    }

    public static RecoveryInfo unsealedShard()
    {
        return UNSEALED_SHARD;
    }

    public static RecoveryInfo sealed(Log2OffsetsMap.Immutable sealedSet, Participants excluded)
    {
        return new RecoveryInfo(true, sealedSet, excluded);
    }

    public boolean isSealing()
    {
        return known && sealedSet == null;
    }

    @VisibleForTesting
    public static RecoveryInfo forTesting(boolean known, @Nullable Log2OffsetsMap.Immutable sealedSet, Participants excluded)
    {
        return new RecoveryInfo(known, sealedSet, excluded);
    }

    @Override
    public String toString()
    {
        if (!known)
            return "RecoveryInfo{not held}";
        return isSealing() ? "RecoveryInfo{not sealed yet}"
                           : "RecoveryInfo{sealed, excluded=" + excluded.asSet() + '}';
    }

    public static AsyncPromise<RecoveryInfo> requestFrom(ShardMetadata generation, InetAddressAndPort peer)
    {
        AsyncPromise<RecoveryInfo> promise = new AsyncPromise<>();
        Request request = new Request(generation.keyspace, generation.sinceEpoch, generation.range);

        RequestCallback<RecoveryInfo> callback = new RequestCallback<>()
        {
            @Override
            public void onResponse(Message<RecoveryInfo> msg)
            {
                promise.trySuccess(msg.payload);
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailure failure)
            {
                promise.tryFailure(failure == RequestFailure.TIMEOUT ? new TimeoutException():
                                   new RuntimeException(format("Failed to fetch recovery info for %s from %s: %s", generation, from, failure)));
            }

            @Override
            public boolean invokeOnFailure()
            {
                return true;
            }
        };

        MessagingService.instance().sendWithCallback(Message.out(Verb.MT_RECOVERY_INFO_REQ, request), peer, callback);
        return promise;
    }

    public static final class Request
    {
        final String keyspace;
        final long sinceEpoch;
        final Range<Token> range;

        Request(String keyspace, long sinceEpoch, Range<Token> range)
        {
            this.keyspace = keyspace;
            this.sinceEpoch = sinceEpoch;
            this.range = range;
        }

        @Override
        public String toString()
        {
            return "RecoveryInfo.Request{" + keyspace + ' ' + range + '@' + sinceEpoch + '}';
        }

        public static final VersionedSerializer<Request> serializer = new VersionedSerializer<>()
        {
            @Override
            public void serialize(Request r, DataOutputPlus out, Version version) throws IOException
            {
                out.writeUTF(r.keyspace);
                out.writeUnsignedVInt(r.sinceEpoch);
                AbstractBounds.tokenSerializer.serialize(r.range, out, version.messagingVersion());
            }

            @Override
            @SuppressWarnings("unchecked")
            public Request deserialize(DataInputPlus in, Version version) throws IOException
            {
                String keyspace = in.readUTF();
                long sinceEpoch = in.readUnsignedVInt();
                Range<Token> range = (Range<Token>) AbstractBounds.tokenSerializer.deserialize(in, IPartitioner.global(), version.messagingVersion());
                return new Request(keyspace, sinceEpoch, range);
            }

            @Override
            public long serializedSize(Request r, Version version)
            {
                return TypeSizes.sizeof(r.keyspace)
                       + TypeSizes.sizeofUnsignedVInt(r.sinceEpoch)
                       + AbstractBounds.tokenSerializer.serializedSize(r.range, version.messagingVersion());
            }
        };
    }

    public static final IVerbHandler<Request> verbHandler = message ->
    {
        MutationTrackingService.ensureEnabled();
        Request request = message.payload;
        RecoveryInfo info = MutationTrackingService.instance()
                                                   .recoveryInfoFor(request.keyspace, request.sinceEpoch, request.range);
        MessagingService.instance().send(message.responseWith(info), message.from());
    };

    public static final VersionedSerializer<RecoveryInfo> serializer = new VersionedSerializer<>()
    {
        @Override
        public void serialize(RecoveryInfo info, DataOutputPlus out, Version version) throws IOException
        {
            out.writeBoolean(info.known);
            out.writeBoolean(info.sealedSet != null);
            if (info.sealedSet != null)
                Log2OffsetsMap.serializer.serialize(info.sealedSet, out);
            Participants.serializer.serialize(info.excluded, out);
        }

        @Override
        public RecoveryInfo deserialize(DataInputPlus in, Version version) throws IOException
        {
            boolean known = in.readBoolean();
            Log2OffsetsMap.Immutable sealedSet = in.readBoolean() ? Log2OffsetsMap.serializer.deserialize(in) : null;
            return new RecoveryInfo(known, sealedSet, Participants.serializer.deserialize(in));
        }

        @Override
        public long serializedSize(RecoveryInfo info, Version version)
        {
            long size = TypeSizes.BOOL_SIZE * 2;
            if (info.sealedSet != null)
                size += Log2OffsetsMap.serializer.serializedSize(info.sealedSet);
            return size + Participants.serializer.serializedSize(info.excluded);
        }
    };
}
