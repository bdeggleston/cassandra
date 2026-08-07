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

package org.apache.cassandra.streaming;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.Lists;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.ReplicationType;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.messages.SessionFailedMessage;
import org.apache.cassandra.streaming.messages.StreamMessage;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AlterRangeExclusions;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import io.netty.util.concurrent.Future;

import static org.apache.cassandra.config.CassandraRelevantProperties.ORG_APACHE_CASSANDRA_DISABLE_MBEAN_REGISTRATION;
import static org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper.broadcastAddress;
import static org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper.node1;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.apache.cassandra.tcm.ownership.OwnershipUtils.generateRangesAtEndpoint;
import static org.apache.cassandra.tcm.ownership.OwnershipUtils.setLocalTokens;
import static org.apache.cassandra.tcm.ownership.OwnershipUtils.token;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class StreamSessionExclusionsTest
{
    private static final String TEST_NAME = "stream_exclusions_test_";
    private static final String TRACKED_KEYSPACE = TEST_NAME + "tracked_ks";
    private static final String TABLE = "table1";

    static
    {
        ORG_APACHE_CASSANDRA_DISABLE_MBEAN_REGISTRATION.setBoolean(true);
    }

    @BeforeClass
    public static void setupClass() throws Exception
    {
        SchemaLoader.loadSchema();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.recreateCMS();
        SchemaLoader.createKeyspace(TRACKED_KEYSPACE,
                                    KeyspaceParams.create(true,
                                                          Collections.singletonMap("class", "SimpleStrategy"),
                                                          ReplicationType.tracked),
                                    SchemaLoader.standardCFMD(TRACKED_KEYSPACE, TABLE));
        ClusterMetadataTestHelper.register(broadcastAddress);
        ServerTestUtils.markCMS();
        StorageService.instance.unsafeSetInitialized();
    }

    @Before
    public void setup()
    {
        ServerTestUtils.resetCMS();
        ClusterMetadataTestHelper.addEndpoint(node1, Lists.newArrayList(token(0), token(200), token(400)));
        setLocalTokens(100);
    }

    @Test
    public void requestForAnExcludedRangeIsRefused() throws Throwable
    {
        exclude(localNodeId(), range(0, 100));

        tryPrepareExpectingFailure(requestsFor(0, 10), StreamRequestOutOfTokenRangeException.class);
    }

    @Test
    public void requestForAnUnexcludedRangeIsServed() throws Throwable
    {
        exclude(localNodeId(), range(200, 300));

        tryPrepareExpectingSuccess(requestsFor(0, 10));
    }

    @Test
    public void incomingDataFromAnExcludedPeerIsRefused() throws Throwable
    {
        exclude(ClusterMetadata.current().directory.peerId(node1), range(0, 100));

        tryReceiveExpectingFailure(summariesFor(0, 10), RuntimeException.class);
    }

    @Test
    public void incomingDataFromAnUnexcludedPeerIsAccepted() throws Throwable
    {
        exclude(ClusterMetadata.current().directory.peerId(node1), range(200, 300));

        List<StreamMessage> sent = new ArrayList<>();
        StreamSession session = StreamSessionOwnedRangesTest.session(sent);
        session.state(StreamSession.State.PREPARING);
        assertNull(session.prepare(Collections.emptyList(), summariesFor(0, 10)).get());
    }

    @Test
    public void inFlightSessionFromNewlyExcludedPeerFailsStreamResultFuture() throws Throwable
    {
        List<StreamMessage> sent = new ArrayList<>();
        StreamSession session = new StreamSession(StreamOperation.BOOTSTRAP,
                                                  node1,
                                                  StreamReaderTest.channelFactory,
                                                  null,
                                                  current_version,
                                                  true,
                                                  0,
                                                  null,
                                                  PreviewKind.NONE)
        {
            @Override
            public void progress(String filename, ProgressInfo.Direction direction, long bytes, long delta, long total)
            {
            }

            @Override
            protected Future<?> sendControlMessage(StreamMessage message)
            {
                sent.add(message);
                return ImmediateFuture.success(null);
            }
        };
        StreamCoordinator coordinator = new StreamCoordinator(StreamOperation.BOOTSTRAP,
                                                              1,
                                                              StreamReaderTest.channelFactory,
                                                              false,
                                                              false,
                                                              null,
                                                              PreviewKind.NONE)
        {
            @Override
            public synchronized Collection<StreamSession> getAllStreamSessions()
            {
                return Collections.singleton(session);
            }

            @Override
            public synchronized boolean hasActiveSessions()
            {
                return !session.state().isFinalState();
            }
        };
        StreamResultFuture future = new StreamResultFuture(nextTimeUUID(), StreamOperation.BOOTSTRAP, coordinator);
        StreamManager.instance.start();
        try
        {
            StreamManager.instance.registerInitiator(future);
            session.init(future);
            session.state(StreamSession.State.PREPARING);
            assertNull(session.prepare(Collections.emptyList(), summariesFor(0, 10)).get());

            exclude(ClusterMetadata.current().directory.peerId(node1), range(0, 100));

            try
            {
                future.get(10, TimeUnit.SECONDS);
                fail("expected StreamResultFuture to fail when source peer is excluded");
            }
            catch (ExecutionException e)
            {
                assertTrue("expected StreamException, got " + e.getCause(), e.getCause() instanceof StreamException);
                assertEquals(StreamSession.State.FAILED, session.state());
                assertTrue("expected exclusion reason in message, got: " + e.getCause().getMessage(),
                           e.getCause().getMessage().contains("is excluded for ranges"));
            }
        }
        finally
        {
            StreamManager.instance.stop();
        }
    }

    private static void tryPrepareExpectingSuccess(Collection<StreamRequest> requests) throws Throwable
    {
        List<StreamMessage> sent = new ArrayList<>();
        StreamSession session = StreamSessionOwnedRangesTest.session(sent);
        session.state(StreamSession.State.PREPARING);
        assertNull("expected the request to be served", session.prepare(requests, Collections.emptySet()).get());
    }

    private static void tryPrepareExpectingFailure(Collection<StreamRequest> requests, Class<? extends Exception> expected) throws Throwable
    {
        List<StreamMessage> sent = new ArrayList<>();
        StreamSession session = StreamSessionOwnedRangesTest.session(sent);
        sent.clear();

        session.state(StreamSession.State.PREPARING);
        Exception ex = session.prepare(requests, Collections.emptySet()).get();
        assertNotNull("expected the exclusion to be refused", ex);
        assertTrue("unexpected exception: " + ex, expected.isInstance(ex));

        assertEquals(1, sent.size());
        assertTrue(sent.get(0) instanceof SessionFailedMessage);
    }

    private static void tryReceiveExpectingFailure(Collection<StreamSummary> summaries, Class<? extends Exception> expected) throws Throwable
    {
        List<StreamMessage> sent = new ArrayList<>();
        StreamSession session = StreamSessionOwnedRangesTest.session(sent);
        sent.clear();

        session.state(StreamSession.State.PREPARING);
        Exception ex = session.prepare(Collections.emptyList(), summaries).get();
        assertNotNull("expected data from an excluded peer to be refused", ex);
        assertTrue("unexpected exception: " + ex, expected.isInstance(ex));
    }

    private static Collection<StreamRequest> requestsFor(int left, int right)
    {
        InetAddressAndPort endpoint = broadcastAddress;
        return Collections.singleton(new StreamRequest(TRACKED_KEYSPACE,
                                                       generateRangesAtEndpoint(endpoint, left, right),
                                                       RangesAtEndpoint.empty(endpoint),
                                                       Collections.singleton(TABLE)));
    }

    private static Collection<StreamSummary> summariesFor(int left, int right)
    {
        TableMetadata table = Schema.instance.getTableMetadata(TRACKED_KEYSPACE, TABLE);
        assertNotNull(table);
        TableId tableId = table.id;
        return Collections.singleton(new StreamSummary(tableId, Arrays.asList(range(left, right)), 1, 1));
    }

    private static NodeId localNodeId()
    {
        return ClusterMetadata.current().myNodeId();
    }

    private static Range<Token> range(long left, long right)
    {
        return new Range<>(token(left), token(right));
    }

    private static void exclude(NodeId node, Range<Token> range) throws Exception
    {
        ClusterMetadataTestHelper.commit(AlterRangeExclusions.add(node, TRACKED_KEYSPACE, Collections.singletonList(range)));
    }
}
