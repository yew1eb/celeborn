/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.client.read;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Map;

import org.junit.Test;

import org.apache.celeborn.client.listener.ReadMetricsSeqTracker;
import org.apache.celeborn.client.listener.ShuffleReadMetricsBatch;
import org.apache.celeborn.common.protocol.message.ControlMessages.ShuffleReadDelta;
import org.apache.celeborn.common.protocol.message.ControlMessages.WorkerFetchDelta;

/** Unit tests for executor interval aggregation and LM sequence deduplication. */
public class ReadMetricsAggregatorSuiteJ {

  @Test
  public void testMergeDrainAndResetIntervals() {
    ReadMetricsAggregator aggregator = new ReadMetricsAggregator();
    assertNull(aggregator.drainBatch());

    ReadStreamStats s1 = new ReadStreamStats();
    s1.addReadBytes(1000L);
    s1.addChunkWaitTimeNanos(10_000_000L);
    s1.addDecompressTimeNanos(5_000_000L);
    s1.addRetryCount(1L);
    s1.recordWorkerChunk("w1:1:2:3:4", 800L, 6_000_000L, 1_000_000L);

    ReadStreamStats s2 = new ReadStreamStats();
    s2.addReadBytes(500L);
    s2.addChunkWaitTimeNanos(3_000_000L);
    s2.recordWorkerChunk("w1:1:2:3:4", 500L, 9_000_000L, 1_000_000L);
    s2.recordWorkerChunk("w2:1:2:3:4", 300L, 2_000_000L, 1_000_000L);

    aggregator.merge(4, 10, s1);
    aggregator.merge(4, 10, s2);
    aggregator.merge(4, 11, s2); // s2 already deactivated after first merge -> ignored!

    assertFalse(s1.isActive());
    assertEquals(1, aggregator.shuffleCount());

    // Use a fresh non-deactivated stream for shuffle 11.
    ReadStreamStats s3 = new ReadStreamStats();
    s3.addReadBytes(500L);
    s3.recordWorkerChunk("w2:1:2:3:4", 300L, 2_000_000L, 1_000_000L);
    aggregator.merge(4, 11, s3);

    ShuffleReadMetricsBatch batch = aggregator.drainBatch();
    assertNotNull(batch);
    assertEquals(2, batch.getShuffleDeltas().size());
    Map<Integer, ShuffleReadDelta> byShuffle = new HashMap<>();
    for (ShuffleReadDelta d : batch.getShuffleDeltas()) byShuffle.put(d.shuffleId(), d);
    assertEquals(Integer.valueOf(4), Integer.valueOf(byShuffle.get(10).appShuffleId()));
    assertEquals(Long.valueOf(1500L), Long.valueOf(byShuffle.get(10).readBytes()));
    assertEquals(Long.valueOf(13_000_000L), Long.valueOf(byShuffle.get(10).chunkWaitTimeNanos()));
    assertEquals(Long.valueOf(500L), Long.valueOf(byShuffle.get(11).readBytes()));
    assertEquals(Long.valueOf(1L), Long.valueOf(batch.getTotals().retryCount()));
    assertEquals(Long.valueOf(9_000_000L), Long.valueOf(batch.getTotals().maxChunkRttNanos()));

    Map<String, WorkerFetchDelta> byWorker = new HashMap<>();
    for (WorkerFetchDelta w : batch.getWorkerFetchDeltas()) byWorker.put(w.workerUniqueId(), w);
    assertEquals(Long.valueOf(2L), Long.valueOf(byWorker.get("w1:1:2:3:4").chunkCount()));
    assertEquals(Long.valueOf(9_000_000L), Long.valueOf(byWorker.get("w1:1:2:3:4").maxRttNanos()));
    assertEquals(Long.valueOf(2L), Long.valueOf(byWorker.get("w2:1:2:3:4").chunkCount()));

    // Drained interval is reset; next drain with no new data returns null.
    assertNull(aggregator.drainBatch());
    assertEquals(0, aggregator.shuffleCount());

    // Double-merge guard: merging same deactivated stats object again is a no-op.
    aggregator.merge(4, 10, s1);
    assertNull(aggregator.drainBatch());
  }

  @Test
  public void testSeqTrackerDeduplicatesPerSender() {
    ReadMetricsSeqTracker tracker = new ReadMetricsSeqTracker();
    assertTrue(tracker.accept("a", 1L));
    assertFalse(tracker.accept("a", 1L)); // duplicate retry
    assertFalse(tracker.accept("a", 0L)); // old seq
    assertTrue(tracker.accept("b", 1L)); // independent sender
    assertTrue(tracker.accept("a", 3L));
    assertFalse(tracker.accept("a", 2L)); // out-of-order older batch rejected
    assertTrue(tracker.accept("a", 4L));
  }
}
