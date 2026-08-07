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

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.assertj.core.api.Assertions;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.repair.RepairJob;
import org.apache.cassandra.repair.SyncNodePair;
import org.apache.cassandra.repair.SyncStat;
import org.apache.cassandra.repair.SyncTask;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static org.apache.cassandra.replication.CoordinatedTransfer.SingleTransferResult.State.COMMITTED;
import static org.apache.cassandra.replication.CoordinatedTransfer.SingleTransferResult.State.COMMITTING;
import static org.apache.cassandra.replication.CoordinatedTransfer.SingleTransferResult.State.PREPARE_FAILED;
import static org.apache.cassandra.replication.CoordinatedTransfer.SingleTransferResult.State.PREPARING;
import static org.apache.cassandra.replication.CoordinatedTransfer.SingleTransferResult.State.STREAM_COMPLETE;
import static org.apache.cassandra.replication.CoordinatedTransfer.SingleTransferResult.State.STREAM_FAILED;
import static org.apache.cassandra.replication.CoordinatedTransfer.SingleTransferResult.State.STREAM_NOOP;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TransferTrackingServiceTest
{
    private TransferTrackingService transferTrackingService;
    private ShortMutationId transferId;
    private TimeUUID planId;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @Before
    public void setUp() throws Exception
    {
        transferTrackingService = new TransferTrackingService();
        transferId = new ShortMutationId(1, 100);
        planId = nextTimeUUID();
    }

    private TrackedImportTransfer coordinatedTransfer(ShortMutationId transferId)
    {
        return coordinatedTransfer(transferId, new Range<>(tk(0), tk(1000)));
    }

    private TrackedImportTransfer coordinatedTransfer(ShortMutationId transferId, Range<Token> range)
    {
        MutationId mutationId = transferId != null
            ? new MutationId(transferId.logId(), transferId.offset(), (int) System.currentTimeMillis())
            : null;
        return new TrackedImportTransfer(range, mutationId);
    }

    private TrackedImportTransfer coordinatedTransfer(String keyspace, ShortMutationId transferId, Range<Token> range)
    {
        return new TrackedImportTransfer(keyspace, range, new MutationId(transferId.logId(), transferId.offset(), 0));
    }

    private PendingLocalTransfer pendingTransfer(TimeUUID planId, ShortMutationId transferId)
    {
        SSTableReader mockSSTable = mock(SSTableReader.class);
        Collection<SSTableReader> sstables = Collections.singletonList(mockSSTable);

        return new PendingLocalTransfer(planId, transferId, sstables);
    }

    private ActivationRequest activationRequest(ShortMutationId transferId)
    {
        return new ActivationRequest(StreamOperation.IMPORT,
                                     Pair.create(FBUtilities.getBroadcastAddressAndPort(), FBUtilities.getBroadcastAddressAndPort()),
                                     ActivationRequest.Phase.PREPARE,
                                     transferId,
                                     new NodeId(1),
                                     new Range<>(tk(0), tk(1000)),
                                     1L,
                                     "ks",
                                     planId);
    }

    @Test
    public void testActivationFailsWhenStagedSSTablesAreNoLongerTracked()
    {
        ServerTestUtils.prepareServer();

        ColumnFamilyStore cfs = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.LOCAL);
        TimeUUID stagedPlanId = nextTimeUUID();
        cfs.getDirectories().getPendingLocationForDisk(cfs.getDirectories().getWriteableLocations()[0], stagedPlanId);

        assertThatThrownBy(() -> repairActivation(stagedPlanId).apply())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("pending transfer is no longer tracked");

        assertThatCode(() -> repairActivation(nextTimeUUID()).apply()).doesNotThrowAnyException();
    }

    private ActivationRequest repairActivation(TimeUUID planId)
    {
        return new ActivationRequest(StreamOperation.REPAIR,
                                     Pair.create(FBUtilities.getBroadcastAddressAndPort(), FBUtilities.getBroadcastAddressAndPort()),
                                     ActivationRequest.Phase.PREPARE,
                                     transferId,
                                     new NodeId(1),
                                     new Range<>(tk(0), tk(1000)),
                                     1L,
                                     SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                     planId);
    }

    private static Token tk(long token)
    {
        return new Murmur3Partitioner.LongToken(token);
    }

    @Test
    public void testExclusionPurgesOnlyIntersectingCoordinatedTransfers()
    {
        ShortMutationId intersecting = new ShortMutationId(1, 100);
        ShortMutationId disjoint = new ShortMutationId(1, 101);
        ShortMutationId otherKeyspace = new ShortMutationId(1, 102);
        transferTrackingService.save(coordinatedTransfer("ks", intersecting, new Range<>(tk(0), tk(1000))));
        transferTrackingService.save(coordinatedTransfer("ks", disjoint, new Range<>(tk(2000), tk(3000))));
        transferTrackingService.save(coordinatedTransfer("other_ks", otherKeyspace, new Range<>(tk(0), tk(1000))));

        int purged = transferTrackingService.purgeCoordinatedOver("ks", List.of(new Range<>(tk(500), tk(600))));

        assertThat(purged).isEqualTo(1);
        assertThat(transferTrackingService.getActivatedTransfer(intersecting)).isNull();
        assertThat(transferTrackingService.getActivatedTransfer(disjoint)).isNotNull();
        assertThat(transferTrackingService.getActivatedTransfer(otherKeyspace)).isNotNull();
    }

    @Test
    public void testExclusionNotifiesPeersOfTransferFailure()
    {
        NotifyingTransfer transfer = new NotifyingTransfer("ks", transferId, new Range<>(tk(0), tk(1000)));
        transferTrackingService.save(transfer);

        int purged = transferTrackingService.purgeCoordinatedOver("ks", List.of(new Range<>(tk(500), tk(600))));

        assertThat(purged).isEqualTo(1);
        assertThat(transfer.notified.get()).describedAs("peers must be notified of transfer failure").isTrue();
    }

    @Test
    public void testExclusionPreservesTransfersThatStartedCommit()
    {
        ShortMutationId committingId = new ShortMutationId(1, 200);
        ShortMutationId committedId = new ShortMutationId(1, 201);
        ShortMutationId preparingId = new ShortMutationId(1, 202);
        Range<Token> range = new Range<>(tk(0), tk(1000));
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort peer = InetAddressAndPort.getByNameUnchecked("127.0.0.2");

        NotifyingTransfer committing = new NotifyingTransfer("ks", committingId, range);
        committing.streamResults.put(Pair.create(self, self), new CoordinatedTransfer.SingleTransferResult(COMMITTING, planId));
        committing.streamResults.put(Pair.create(peer, self), new CoordinatedTransfer.SingleTransferResult(PREPARING, planId));

        NotifyingTransfer committed = new NotifyingTransfer("ks", committedId, range);
        committed.streamResults.put(Pair.create(self, self), new CoordinatedTransfer.SingleTransferResult(COMMITTED, planId));
        committed.streamResults.put(Pair.create(peer, self), new CoordinatedTransfer.SingleTransferResult(STREAM_COMPLETE, planId));

        NotifyingTransfer preparing = new NotifyingTransfer("ks", preparingId, range);
        preparing.streamResults.put(Pair.create(self, self), new CoordinatedTransfer.SingleTransferResult(PREPARING, planId));
        preparing.streamResults.put(Pair.create(peer, self), new CoordinatedTransfer.SingleTransferResult(STREAM_COMPLETE, planId));

        transferTrackingService.save(committing);
        transferTrackingService.save(committed);
        transferTrackingService.save(preparing);

        int purged = transferTrackingService.purgeCoordinatedOver("ks", List.of(new Range<>(tk(500), tk(600))));

        assertThat(purged).isEqualTo(1);
        assertThat(transferTrackingService.getActivatedTransfer(committingId)).isSameAs(committing);
        assertThat(committing.notified.get()).isFalse();
        assertThat(transferTrackingService.getActivatedTransfer(committedId)).isSameAs(committed);
        assertThat(committed.notified.get()).isFalse();
        assertThat(transferTrackingService.getActivatedTransfer(preparingId)).isNull();
        assertThat(preparing.notified.get()).isTrue();
    }

    @Test
    public void testRepairSyncSuccessWithPurgedTransferCompletes()
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        SyncStat stat = new SyncStat(new SyncNodePair(self, self), Collections.emptyList())
                        .withSummaries(Collections.emptyList(), planId, transferId);

        Future<List<SyncStat>> activation =
            transferTrackingService.onRepairSyncCompletion(null, ImmediateFuture.success(List.of(stat)), ImmediateExecutor.INSTANCE);

        assertThat(activation.isDone()).describedAs("activation future must complete").isTrue();
        assertThat(activation.isSuccess()).describedAs("activation must fail cleanly").isFalse();
    }

    @Test
    public void testRepairSyncFailureWithPurgedTransferCompletes()
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        SyncTask task = mock(SyncTask.class);
        when(task.getTransferId()).thenReturn(transferId);
        when(task.getPlanId()).thenReturn(planId);
        when(task.nodePair()).thenReturn(new SyncNodePair(self, self));
        RepairJob job = mock(RepairJob.class);
        when(job.getSyncTasks()).thenReturn(List.of(task));

        Future<List<SyncStat>> activation =
            transferTrackingService.onRepairSyncCompletion(job, ImmediateFuture.failure(new RuntimeException("sync failed")), ImmediateExecutor.INSTANCE);

        assertThat(activation.isDone()).describedAs("activation future must complete").isTrue();
        assertThat(activation.isSuccess()).describedAs("sync failure must be propagated").isFalse();
    }

    private static class NotifyingTransfer extends TrackedImportTransfer
    {
        final AtomicBoolean notified = new AtomicBoolean();

        NotifyingTransfer(String keyspace, ShortMutationId id, Range<Token> range)
        {
            super(keyspace, range, new MutationId(id.logId(), id.offset(), 0));
        }

        @Override
        protected void notifyFailure() throws ExecutionException, InterruptedException
        {
            notified.set(true);
            super.notifyFailure();
        }
    }

    @Test
    public void testSaveCoordinatedTransfer()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        transferTrackingService.save(transfer);

        CoordinatedTransfer loaded = transferTrackingService.getActivatedTransfer(transferId);
        Assertions.assertThat(loaded).isEqualTo(transfer);

        assertThatThrownBy(() -> transferTrackingService.save(transfer))
            .isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testActivatingTransfer()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        transferTrackingService.save(transfer);

        CoordinatedTransfer retrieved = transferTrackingService.getActivatedTransfer(transferId);
        assertThat(retrieved).isEqualTo(transfer);
    }

    @Test
    public void testReceivedTransfer()
    {
        TimeUUID planId = nextTimeUUID();
        PendingLocalTransfer transfer = pendingTransfer(planId, transferId);
        transferTrackingService.received(transfer);
        PendingLocalTransfer retrieved = transferTrackingService.getPendingTransfer(planId);
        assertThat(retrieved).isEqualTo(transfer);
    }

    @Test
    public void testReceivedEmptyTransferThrows()
    {
        assertThatThrownBy(() -> new PendingLocalTransfer(planId, transferId, Collections.emptyList()))
            .isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testActivatingWithMismatchedTransferIdThrows()
    {
        PendingLocalTransfer transfer = pendingTransfer(planId, transferId);
        ShortMutationId otherTransferId = new ShortMutationId(transferId.logId() + 1, transferId.offset() + 1);

        assertThatThrownBy(() -> transfer.activate(activationRequest(otherTransferId), new Bounds<>(tk(0), tk(1000))))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Cannot activate a transfer staged for");

        assertThat(transfer.activated).isFalse();
    }

    @Test
    public void testGetPendingTransferNotFound()
    {
        PendingLocalTransfer retrieved = transferTrackingService.getPendingTransfer(planId);
        assertThat(retrieved).isNull();
    }

    @Test
    public void testGetActivatedTransferNotFound()
    {
        CoordinatedTransfer retrieved = transferTrackingService.getActivatedTransfer(transferId);
        assertThat(retrieved).isNull();
    }

    @Test
    public void testPurgingTransferNotStarted()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        // All streams in INIT state - should NOT be purgeable (stream hasn't started yet)
        TrackedImportTransfer.SingleTransferResult result = TrackedImportTransfer.SingleTransferResult.Init();
        transfer.streamResults.put(mock(Pair.class), result);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isFalse();
    }

    @Test
    public void testPurgingTransferAllStreamsComplete()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        // All streams in STREAM_COMPLETE state - should NOT be purgeable (no failures)
        TrackedImportTransfer.SingleTransferResult result1 = TrackedImportTransfer.SingleTransferResult.StreamComplete(nextTimeUUID());
        TrackedImportTransfer.SingleTransferResult result2 = TrackedImportTransfer.SingleTransferResult.StreamComplete(nextTimeUUID());

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isFalse();
    }

    @Test
    public void testPurgingTransferPrepareFailed()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        TrackedImportTransfer.SingleTransferResult result1 = new TrackedImportTransfer.SingleTransferResult(PREPARE_FAILED, planId);
        TrackedImportTransfer.SingleTransferResult result2 = new TrackedImportTransfer.SingleTransferResult(PREPARING, planId);

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isTrue();
    }

    @Test
    public void testPurgingTransferAllActivationCommitted()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        // All streams in ACTIVATE_COMMITTED state - should be purgeable (allComplete = true)
        TrackedImportTransfer.SingleTransferResult result1 = new TrackedImportTransfer.SingleTransferResult(COMMITTED, planId);
        TrackedImportTransfer.SingleTransferResult result2 = new TrackedImportTransfer.SingleTransferResult(COMMITTED, planId);

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isTrue();
    }

    @Test
    public void testPurgingTransferMixedCommittedAndNoop()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        // Mix of ACTIVATE_COMMITTED and STREAM_NOOP - should be purgeable (allComplete = true)
        TrackedImportTransfer.SingleTransferResult result1 = new TrackedImportTransfer.SingleTransferResult(COMMITTED, planId);
        TrackedImportTransfer.SingleTransferResult result2 = new TrackedImportTransfer.SingleTransferResult(STREAM_NOOP, null);

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isTrue();
    }

    @Test
    public void testPurgingTransferActivationPartialCommitted()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        // One stream in ACTIVATE_PREPARING - should NOT be purgeable
        TrackedImportTransfer.SingleTransferResult result1 = new TrackedImportTransfer.SingleTransferResult(PREPARING, planId);
        TrackedImportTransfer.SingleTransferResult result2 = new TrackedImportTransfer.SingleTransferResult(COMMITTING, planId);

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isFalse();
    }

    @Test
    public void testPurgingTransferAllStreamsFailed()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        // All streams in STREAM_FAILED state - should be purgeable (noneActivated = true)
        TrackedImportTransfer.SingleTransferResult result1 = new TrackedImportTransfer.SingleTransferResult(STREAM_FAILED, planId);
        TrackedImportTransfer.SingleTransferResult result2 = new TrackedImportTransfer.SingleTransferResult(STREAM_FAILED, planId);

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isTrue();
    }

    @Test
    public void testPurgingTransferMixedInitAndFailed()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        // Mix of INIT and STREAM_FAILED - should be purgeable (has failure, none activated)
        TrackedImportTransfer.SingleTransferResult result1 = TrackedImportTransfer.SingleTransferResult.Init();
        TrackedImportTransfer.SingleTransferResult result2 = TrackedImportTransfer.SingleTransferResult.Init().streamFailed(nextTimeUUID());

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isTrue();
    }

    @Test
    public void testPurgingTransferMixedCompleteAndFailed()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        // Mix of STREAM_COMPLETE and STREAM_FAILED - should be purgeable (has failure, none activated)
        TrackedImportTransfer.SingleTransferResult result1 = TrackedImportTransfer.SingleTransferResult.StreamComplete(nextTimeUUID());
        TrackedImportTransfer.SingleTransferResult result2 = TrackedImportTransfer.SingleTransferResult.Init().streamFailed(nextTimeUUID());

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isTrue();
    }

    @Test
    public void testPurgingTransferMixedStreamingCompleteAndPreparing()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        // Mix of STREAM_COMPLETE and ACTIVATE_PREPARING - should NOT be purgeable
        // (noneActivated = false because of ACTIVATE_PREPARING, allComplete = false)
        TrackedImportTransfer.SingleTransferResult result1 = new TrackedImportTransfer.SingleTransferResult(STREAM_COMPLETE, planId);
        TrackedImportTransfer.SingleTransferResult result2 = new TrackedImportTransfer.SingleTransferResult(PREPARING, planId);

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isFalse();
    }

    @Test
    public void testPurgingTransferMixedCommittingCommitted()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        TrackedImportTransfer.SingleTransferResult result1 = new TrackedImportTransfer.SingleTransferResult(COMMITTING, planId);
        TrackedImportTransfer.SingleTransferResult result2 = new TrackedImportTransfer.SingleTransferResult(COMMITTED, planId);

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isFalse();
    }

    @Test
    public void testPurgingTransferWithNullTransferId()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(null);

        // All streams complete but transferId is null - should NOT be purgeable
        TrackedImportTransfer.SingleTransferResult result1 = new TrackedImportTransfer.SingleTransferResult(STREAM_COMPLETE, null);
        TrackedImportTransfer.SingleTransferResult result2 = new TrackedImportTransfer.SingleTransferResult(STREAM_COMPLETE, null);

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        // allComplete = true, but transferId is null, so should not purge
        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isFalse();
    }

    @Test
    public void testPurgingTransferNoopOnly()
    {
        TrackedImportTransfer transfer = coordinatedTransfer(transferId);

        // All streams in STREAM_NOOP - should be purgeable (both noneActivated and allComplete are true)
        TrackedImportTransfer.SingleTransferResult result1 = TrackedImportTransfer.SingleTransferResult.Noop();
        TrackedImportTransfer.SingleTransferResult result2 = TrackedImportTransfer.SingleTransferResult.Noop();

        transfer.streamResults.put(mock(Pair.class), result1);
        transfer.streamResults.put(mock(Pair.class), result2);

        Assertions.assertThat(transferTrackingService.purger.test(transfer)).isTrue();
    }
}
