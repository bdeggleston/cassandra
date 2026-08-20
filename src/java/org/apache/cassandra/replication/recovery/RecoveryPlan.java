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

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.FutureCombiner;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

/** Tracks the {@link RecoveryJob}s required before clearing one excluded range. */
public class RecoveryPlan
{
    private static final Logger logger = LoggerFactory.getLogger(RecoveryPlan.class);
    private static final long AWAIT_MARGIN_MILLIS = 60_000;

    public final String keyspace;
    public final Range<Token> range;

    private final List<RecoveryJob> dependencies = new ArrayList<>();
    private final AsyncPromise<Result> progress = new AsyncPromise<>();

    RecoveryPlan(String keyspace, Range<Token> range)
    {
        this.keyspace = keyspace;
        this.range = range;
    }

    void dependsOn(RecoveryJob job)
    {
        dependencies.add(job);
    }

    @VisibleForTesting
    public List<RecoveryJob> dependencies()
    {
        return dependencies;
    }

    void begin()
    {
        if (progress.isDone())
            return;

        if (dependencies.isEmpty())
        {
            finish(Collections.emptyList());
            return;
        }

        List<Future<RecoveryJob.Result>> results = new ArrayList<>(dependencies.size());
        for (RecoveryJob job : dependencies)
            results.add(job.result());

        // jobs complete with a Result value rather than failing their promise.
        FutureCombiner.allOf(results)
                      .addCallback(this::finish,
                                   t -> finish(List.of(RecoveryJob.Result.error(dependencies.get(0).shard(), t, Collections.emptyList()))),
                                   RangeRecovery.executor());
    }

    private void finish(List<RecoveryJob.Result> results)
    {
        Throwable clearFailure = null;
        if (RecoveryJob.Result.isRecovered(results))
        {
            try
            {
                RangeRecovery.clearExclusion(keyspace, range);
            }
            catch (Throwable t)
            {
                // Record rather than throw because this callback runs on the last job's completion thread.
                clearFailure = t;
                logger.error("Recovered range {} of keyspace {} but failed to clear its exclusion", range, keyspace, t);
            }
        }

        Result finished = new Result(keyspace, range, results, clearFailure, null);
        if (!RecoveryJob.Result.isRecovered(results))
            logger.info("Not clearing the exclusion of range {} of keyspace {} yet: {}", range, keyspace, finished);

        progress.trySuccess(finished);
    }

    Result awaitResult()
    {
        long timeout = RecoveryJob.fetchTimeoutMillis() + AWAIT_MARGIN_MILLIS;
        try
        {
            return progress.get(timeout, MILLISECONDS);
        }
        catch (TimeoutException e)
        {
            logger.warn("Stopped waiting on range {} of keyspace {} after {}ms; its jobs are still running",
                                      range, keyspace, timeout);
            return abandoned(e);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            return abandoned(e);
        }
        catch (Throwable t)
        {
            return abandoned(t);
        }
    }

    private Result abandoned(Throwable cause)
    {
        return new Result(keyspace, range, Collections.emptyList(), null, cause);
    }

    @Override
    public String toString()
    {
        return "RecoveryPlan{" + keyspace + ' ' + range + ", " + dependencies.size() + " generation(s)}";
    }

    public static class Result
    {
        public final String keyspace;
        public final Range<Token> range;

        public final List<RecoveryJob.Result> results;

        @Nullable
        public final Throwable clearFailure;

        @Nullable
        public final Throwable abandoned;

        private Result(String keyspace, Range<Token> range, List<RecoveryJob.Result> results,
                       @Nullable Throwable clearFailure, @Nullable Throwable abandoned)
        {
            this.keyspace = keyspace;
            this.range = range;
            this.results = List.copyOf(results);
            this.clearFailure = clearFailure;
            this.abandoned = abandoned;
        }

        @VisibleForTesting
        public static Result forTesting(String keyspace, Range<Token> range, RecoveryJob.Result... results)
        {
            return new Result(keyspace, range, List.of(results), null, null);
        }

        @VisibleForTesting
        public static Result forTestingWithClearFailure(String keyspace, Range<Token> range, Throwable clearFailure,
                                                        RecoveryJob.Result... results)
        {
            return new Result(keyspace, range, List.of(results), clearFailure, null);
        }

        public boolean isComplete()
        {
            return abandoned == null && RecoveryJob.Result.isRecovered(results);
        }

        public boolean hasFailure()
        {
            if (clearFailure != null || abandoned != null)
                return true;
            for (RecoveryJob.Result result : results)
                if (result.isIncomplete() && result.asIncomplete().isError())
                    return true;
            return false;
        }

        @Override
        public String toString()
        {
            Map<RecoveryJob.FailureReason, Integer> counts = new EnumMap<>(RecoveryJob.FailureReason.class);
            for (RecoveryJob.Result result : results)
            {
                if (!result.isRecovered())
                    counts.merge(((RecoveryJob.Incomplete) result).reason, 1, Integer::sum);
            }

            StringBuilder sb = new StringBuilder(keyspace).append(' ').append(range).append(": ");
            if (abandoned != null)
                sb.append("still running when the pass stopped waiting");
            else if (results.isEmpty())
                sb.append("nothing owed");
            else if (counts.isEmpty())
                sb.append("recovered");
            else
                sb.append(counts);
            if (clearFailure != null)
                sb.append(", clear failed: ").append(clearFailure);
            return sb.toString();
        }
    }
}
