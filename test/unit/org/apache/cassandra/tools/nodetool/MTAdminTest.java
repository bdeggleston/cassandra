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

package org.apache.cassandra.tools.nodetool;

import java.io.PrintStream;
import java.util.Collections;
import java.util.List;

import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import org.apache.cassandra.tools.NodeProbe;

import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MTAdminTest
{
    @Mock
    private NodeProbe probe;

    @Mock
    private PrintStream out;

    private MTAdmin.SetConfig cmd;

    @Before
    public void setUp()
    {
        MockitoAnnotations.initMocks(this);
        when(probe.isMutationTrackingDisabled()).thenReturn(false);
        cmd = new MTAdmin.SetConfig();
        cmd.out = out;
    }

    @Test(expected = IllegalArgumentException.class)
    public void testNoArgs()
    {
        cmd.execute(probe);
    }

    @Test
    public void testMutationTrackingDisabled()
    {
        when(probe.isMutationTrackingDisabled()).thenReturn(true);
        cmd.args = List.of("background_reconciliation_enabled", "true");

        cmd.execute(probe);

        verify(out, times(1)).println("Mutation tracking is not enabled");
        verify(probe, times(0)).setMutationTrackingBackgroundReconciliationEnabled(true);
    }

    @Test
    public void testSetBackgroundReconciliationEnabled()
    {
        cmd.args = List.of("background_reconciliation_enabled", "true");

        cmd.execute(probe);

        verify(probe, times(1)).setMutationTrackingBackgroundReconciliationEnabled(true);
    }

    @Test
    public void testSetBackgroundReconciliationDisabled()
    {
        cmd.args = List.of("background_reconciliation_enabled", "false");

        cmd.execute(probe);

        verify(probe, times(1)).setMutationTrackingBackgroundReconciliationEnabled(false);
    }

    @Test
    public void testSetBackgroundReconciliationIntervalMs()
    {
        cmd.args = List.of("background_reconciliation_interval_ms", "5000");

        cmd.execute(probe);

        verify(probe, times(1)).setMutationTrackingBackgroundReconciliationIntervalMilliseconds(5000L);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testInvalidParamType()
    {
        cmd.args = List.of("unknown_param", "value");

        cmd.execute(probe);
    }

    @Test(expected = NumberFormatException.class)
    public void testInvalidIntervalValue()
    {
        cmd.args = List.of("background_reconciliation_interval_ms", "not_a_number");

        cmd.execute(probe);
    }

    @Test
    public void testSetRecoveryFetchBlockSize()
    {
        cmd.args = List.of("recovery_fetch_block_size", "250");

        cmd.execute(probe);

        verify(probe, times(1)).setMutationTrackingRecoveryFetchChunkSize(250);
    }

    @Test
    public void testSetRecoveryConcurrentBlocksPerPeer()
    {
        cmd.args = List.of("recovery_concurrent_blocks_per_peer", "8");

        cmd.execute(probe);

        verify(probe, times(1)).setMutationTrackingRecoveryConcurrentFetches(8);
    }

    @Test
    public void testSetRecoveryFetchTimeoutMs()
    {
        cmd.args = List.of("recovery_fetch_timeout_ms", "30000");

        cmd.execute(probe);

        verify(probe, times(1)).setMutationTrackingRecoveryFetchTimeoutMilliseconds(30000L);
    }

    @Test
    public void testGetConfig()
    {
        when(probe.getMutationTrackingBackgroundReconciliationEnabled()).thenReturn(true);
        when(probe.getMutationTrackingBackgroundReconciliationIntervalMilliseconds()).thenReturn(1000L);
        when(probe.getMutationTrackingRecoveryFetchChunkSize()).thenReturn(1000);
        when(probe.getMutationTrackingRecoveryConcurrentFetches()).thenReturn(4);
        when(probe.getMutationTrackingRecoveryFetchTimeoutMilliseconds()).thenReturn(120000L);

        MTAdmin.GetConfig getCmd = new MTAdmin.GetConfig();
        getCmd.out = out;
        getCmd.execute(probe);

        verify(out).println("background_reconciliation_enabled: true");
        verify(out).println("background_reconciliation_interval_ms: 1000");
        verify(out).println("recovery_fetch_block_size: 1000");
        verify(out).println("recovery_concurrent_blocks_per_peer: 4");
        verify(out).println("recovery_fetch_timeout_ms: 120000");
    }

    @Test
    public void testRecoverDisabled()
    {
        when(probe.isMutationTrackingDisabled()).thenReturn(true);
        MTAdmin.Recover recoverCmd = new MTAdmin.Recover();
        recoverCmd.out = out;

        recoverCmd.execute(probe);

        verify(out).println("Mutation tracking is not enabled");
        verify(probe, times(0)).recoverExcludedRanges(any(), any(), any());
    }

    @Test
    public void testRecoverAllNothingToRecover()
    {
        when(probe.recoverExcludedRanges(null, null, null)).thenReturn(Collections.emptyList());
        MTAdmin.Recover recoverCmd = new MTAdmin.Recover();
        recoverCmd.out = out;

        recoverCmd.execute(probe);

        verify(probe).recoverExcludedRanges(null, null, null);
        verify(out).println("Nothing to recover.");
    }

    @Test
    public void testRecoverKeyspaceAndRange()
    {
        when(probe.recoverExcludedRanges("ks1", "10", "20"))
            .thenReturn(List.of("COMPLETE: ks1 (10,20]: recovered"));
        MTAdmin.Recover recoverCmd = new MTAdmin.Recover();
        recoverCmd.out = out;
        recoverCmd.keyspace = "ks1";
        recoverCmd.startToken = "10";
        recoverCmd.endToken = "20";

        recoverCmd.execute(probe);

        verify(probe).recoverExcludedRanges("ks1", "10", "20");
        verify(out).println("COMPLETE: ks1 (10,20]: recovered");
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRecoverRejectsStartTokenWithoutEndToken()
    {
        MTAdmin.Recover recoverCmd = new MTAdmin.Recover();
        recoverCmd.out = out;
        recoverCmd.startToken = "10";

        recoverCmd.execute(probe);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRecoverRejectsEndTokenWithoutStartToken()
    {
        MTAdmin.Recover recoverCmd = new MTAdmin.Recover();
        recoverCmd.out = out;
        recoverCmd.endToken = "20";

        recoverCmd.execute(probe);
    }

    @Test
    public void testRecoverThrowsOnIncomplete()
    {
        when(probe.recoverExcludedRanges("ks1", null, null))
            .thenReturn(List.of("COMPLETE: ks1 (0,10]: recovered",
                                "INCOMPLETE: ks1 (10,20]: {FETCH_TIMEOUT=1}"));
        MTAdmin.Recover recoverCmd = new MTAdmin.Recover();
        recoverCmd.out = out;
        recoverCmd.keyspace = "ks1";

        try
        {
            recoverCmd.execute(probe);
            fail("Expected RuntimeException when recovery is incomplete");
        }
        catch (RuntimeException expected)
        {
            verify(out).println("COMPLETE: ks1 (0,10]: recovered");
            verify(out).println("INCOMPLETE: ks1 (10,20]: {FETCH_TIMEOUT=1}");
        }
    }
}
