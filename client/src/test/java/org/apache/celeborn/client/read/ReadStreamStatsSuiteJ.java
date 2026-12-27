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
import static org.junit.Assert.assertTrue;

import org.junit.Test;

/** Verifies ReadStreamStats nanosecond accumulators, worker cost tracking and deactivate guard. */
public class ReadStreamStatsSuiteJ {

  @Test
  public void testCountersAndWorkerCostsAccumulate() {
    ReadStreamStats stats = new ReadStreamStats();
    assertTrue(stats.isActive());
    assertEquals(0L, stats.getReadBytes());
    assertEquals(0L, stats.getMaxChunkRttNanos());

    stats.addReadBytes(1024L);
    stats.addChunkWaitTimeNanos(2_000_000L);
    stats.addDecompressTimeNanos(3_000_000L);
    stats.addCopyTimeNanos(4_000_000L);
    stats.addRetryCount(2L);
    stats.addRetryWaitTimeNanos(50_000_000L);
    stats.addPeerSwitchCount(1L);
    stats.addExcludeAttemptCount(2L);

    stats.recordWorkerChunk("hostA:1:2:3:4", 500L, 80_000_000L, 50_000_000L);
    stats.recordWorkerChunk("hostA:1:2:3:4", 700L, 20_000_000L, 50_000_000L);
    stats.recordWorkerChunk("hostB:1:2:3:4", 300L, 10_000_000L, 50_000_000L);

    assertEquals(1024L, stats.getReadBytes());
    assertEquals(3L, stats.getChunkCount());
    assertEquals(80_000_000L, stats.getMaxChunkRttNanos());
    assertEquals(1L, stats.getSlowChunkCount());
    assertEquals(2_000_000L, stats.getChunkWaitTimeNanos());
    assertEquals(3_000_000L, stats.getDecompressTimeNanos());
    assertEquals(4_000_000L, stats.getCopyTimeNanos());
    assertEquals(2L, stats.getRetryCount());
    assertEquals(50_000_000L, stats.getRetryWaitTimeNanos());
    assertEquals(1L, stats.getPeerSwitchCount());
    assertEquals(2L, stats.getExcludeAttemptCount());

    assertEquals(2, stats.getWorkerFetchCosts().size());
    ReadStreamStats.WorkerFetchCost wa = stats.getWorkerFetchCosts().get("hostA:1:2:3:4");
    assertEquals(2L, wa.getChunkCount());
    assertEquals(1200L, wa.getBytes());
    assertEquals(100_000_000L, wa.getTotalRttNanos());
    assertEquals(80_000_000L, wa.getMaxRttNanos());
  }

  @Test
  public void testDeactivateStopsFurtherAccumulation() {
    ReadStreamStats stats = new ReadStreamStats();
    stats.addReadBytes(100L);
    stats.recordWorkerChunk("w:1:2:3:4", 100L, 5L, 1L);
    stats.deactivate();
    assertFalse(stats.isActive());
    stats.addReadBytes(50L);
    stats.addRetryCount(1L);
    stats.recordWorkerChunk("w:1:2:3:4", 50L, 100L, 1L);
    assertEquals(100L, stats.getReadBytes());
    assertEquals(0L, stats.getRetryCount());
    assertEquals(1L, stats.getChunkCount());
    assertEquals(1L, stats.getWorkerFetchCosts().size());
  }
}
