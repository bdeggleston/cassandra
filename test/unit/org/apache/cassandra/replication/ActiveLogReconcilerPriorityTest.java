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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.agrona.concurrent.ManyToOneConcurrentLinkedQueue;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class ActiveLogReconcilerPriorityTest
{
    private static final int HIGH = 0;
    private static final int REGULAR = 1;
    private static final int RECOVERY = 2;

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void aReadArrivingDuringABacklogIsNotDelayedByIt()
    {
        List<ManyToOneConcurrentLinkedQueue<String>> queues = queues();
        int backlog = 10_000;
        for (int i = 0; i < backlog; i++)
            queues.get(RECOVERY).offer("recovery");

        int[] limits = { 4, 2, 3 };
        List<String> sent = new ArrayList<>();
        ActiveLogReconciler.sendByPriority(queues, limits, task -> {
            sent.add(task);
            if (sent.size() == 10)
                queues.get(HIGH).offer("read");
        });

        int readAt = sent.indexOf("read");
        assertTrue("the read's mutation must be sent", readAt >= 0);
        assertTrue("the read must not wait behind the whole backlog, only the batch in progress: sent at " + readAt,
                   readAt <= 10 + limits[RECOVERY]);

        assertEquals("everything queued must still be sent", backlog + 1, sent.size());
    }

    @Test
    public void sustainedReadTrafficDoesNotStarveTheLowerQueues()
    {
        List<ManyToOneConcurrentLinkedQueue<String>> queues = queues();
        for (int i = 0; i < 100; i++)
            queues.get(HIGH).offer("read");
        queues.get(REGULAR).offer("retry");
        queues.get(RECOVERY).offer("recovery");

        int[] limits = { 10, 2, 1 };
        List<String> sent = new ArrayList<>();
        ActiveLogReconciler.sendByPriority(queues, limits, sent::add);

        assertTrue("a write retry must be reached", sent.contains("retry"));
        assertTrue(sent.contains("recovery"));
        assertTrue("the retry must come before the high queue is exhausted",
                   sent.indexOf("retry") < sent.lastIndexOf("read"));
    }

    @Test
    public void higherPriorityGoesFirstWithinAPass()
    {
        List<ManyToOneConcurrentLinkedQueue<String>> queues = queues();
        queues.get(RECOVERY).offer("recovery");
        queues.get(REGULAR).offer("retry");
        queues.get(HIGH).offer("read");

        List<String> sent = new ArrayList<>();
        ActiveLogReconciler.sendByPriority(queues, new int[]{ 8, 8, 8 }, sent::add);

        assertEquals(Arrays.asList("read", "retry", "recovery"), sent);
    }

    @Test
    public void anAbsentQueueIsSkipped()
    {
        List<ManyToOneConcurrentLinkedQueue<String>> queues = new ArrayList<>();
        queues.add(new ManyToOneConcurrentLinkedQueue<>());
        queues.add(null);
        queues.add(new ManyToOneConcurrentLinkedQueue<>());
        queues.get(HIGH).offer("read");
        queues.get(RECOVERY).offer("recovery");

        List<String> sent = new ArrayList<>();
        ActiveLogReconciler.sendByPriority(queues, new int[]{ 8, 8, 8 }, sent::add);

        assertEquals(Arrays.asList("read", "recovery"), sent);
    }

    @Test
    public void recoveryPriorityRoundTripsById()
    {
        assertEquals(ActiveLogReconciler.Priority.RECOVERY,
                     ActiveLogReconciler.Priority.fromId(ActiveLogReconciler.Priority.RECOVERY.id));
    }

    @Test
    public void failedMutationTaskRetriesAtOriginalPriority()
    {
        MutationTrackingService service = MutationTrackingService.instance();
        ActiveLogReconciler reconciler = service.activeReconciler();
        InetAddressAndPort peer = InetAddressAndPort.getByNameUnchecked("127.0.0.2");
        ShortMutationId id = new MutationId(CoordinatorLogId.asLong(1, 0), 1, 0);

        service.pauseActiveReconciler();
        try
        {
            for (ActiveLogReconciler.Priority priority : new ActiveLogReconciler.Priority[] { ActiveLogReconciler.Priority.RECOVERY,
                                                                                              ActiveLogReconciler.Priority.HIGH })
            {
                reconciler.schedule(id, peer, priority);
                ActiveLogReconciler.Task task = reconciler.pollForTesting(priority);
                assertNotNull(task);

                task.onFailure(peer, RequestFailure.TIMEOUT);

                assertEquals("failed " + priority + " task must be rescheduled at " + priority,
                             1, reconciler.queueSize(priority));
                assertEquals("failed " + priority + " task must not be rescheduled at REGULAR",
                             0, reconciler.queueSize(ActiveLogReconciler.Priority.REGULAR));

                while (reconciler.pollForTesting(priority) != null) {}
            }
        }
        finally
        {
            for (ActiveLogReconciler.Priority p : ActiveLogReconciler.Priority.values())
                while (reconciler.pollForTesting(p) != null) {}
            service.resumeActiveReconciler();
        }
    }

    private static List<ManyToOneConcurrentLinkedQueue<String>> queues()
    {
        List<ManyToOneConcurrentLinkedQueue<String>> queues = new ArrayList<>();
        for (int i = 0; i < 3; i++)
            queues.add(new ManyToOneConcurrentLinkedQueue<>());
        return queues;
    }
}
