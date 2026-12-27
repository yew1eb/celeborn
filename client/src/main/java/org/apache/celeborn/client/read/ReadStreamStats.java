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

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Per-input-stream read statistics accumulated in nanoseconds/counts. Chunk wait, decompress and
 * copy times are measured at non-overlapping points in the input stream (poll wait, decompress
 * call, buffer copy), so they are never summed with an overlapping nested deserialization timer.
 * Merge into an executor aggregator happens once when the stream is closed; reporting RPCs are done
 * asynchronously by a background daemon, never on the stream close path.
 */
public class ReadStreamStats {
  private volatile boolean active = true;

  private final LongAdder readBytes = new LongAdder();
  private final LongAdder chunkCount = new LongAdder();
  private final LongAdder chunkWaitTimeNanos = new LongAdder();
  private final LongAdder decompressTimeNanos = new LongAdder();
  private final LongAdder copyTimeNanos = new LongAdder();
  private final LongAdder retryCount = new LongAdder();
  private final LongAdder retryWaitTimeNanos = new LongAdder();
  private final LongAdder peerSwitchCount = new LongAdder();
  private final LongAdder excludeAttemptCount = new LongAdder();
  private final LongAdder slowChunkCount = new LongAdder();
  private final AtomicLong maxChunkRttNanos = new AtomicLong(0L);

  private final ConcurrentHashMap<String, WorkerFetchCost> workerFetchCosts =
      new ConcurrentHashMap<>();

  public boolean isActive() {
    return active;
  }

  public void deactivate() {
    active = false;
  }

  public void addReadBytes(long bytes) {
    if (active && bytes > 0) readBytes.add(bytes);
  }

  public void addChunkWaitTimeNanos(long nanos) {
    if (active && nanos > 0) chunkWaitTimeNanos.add(nanos);
  }

  public void addDecompressTimeNanos(long nanos) {
    if (active && nanos > 0) decompressTimeNanos.add(nanos);
  }

  public void addCopyTimeNanos(long nanos) {
    if (active && nanos > 0) copyTimeNanos.add(nanos);
  }

  public void addRetryCount(long count) {
    if (active && count > 0) retryCount.add(count);
  }

  public void addRetryWaitTimeNanos(long nanos) {
    if (active && nanos > 0) retryWaitTimeNanos.add(nanos);
  }

  public void addPeerSwitchCount(long count) {
    if (active && count > 0) peerSwitchCount.add(count);
  }

  public void addExcludeAttemptCount(long count) {
    if (active && count > 0) excludeAttemptCount.add(count);
  }

  /**
   * Records a completed worker chunk fetch RTT, updating both stream totals and per-worker stats.
   */
  public void recordWorkerChunk(
      String workerUniqueId, long bytes, long rttNanos, long slowChunkThresholdNanos) {
    if (!active) return;
    chunkCount.increment();
    maxChunkRttNanos.accumulateAndGet(rttNanos, Math::max);
    if (rttNanos >= slowChunkThresholdNanos) {
      slowChunkCount.increment();
    }
    if (workerUniqueId != null && !workerUniqueId.isEmpty()) {
      workerFetchCosts
          .computeIfAbsent(workerUniqueId, k -> new WorkerFetchCost())
          .add(bytes, rttNanos);
    }
  }

  public long getReadBytes() {
    return readBytes.sum();
  }

  public long getChunkCount() {
    return chunkCount.sum();
  }

  public long getChunkWaitTimeNanos() {
    return chunkWaitTimeNanos.sum();
  }

  public long getDecompressTimeNanos() {
    return decompressTimeNanos.sum();
  }

  public long getCopyTimeNanos() {
    return copyTimeNanos.sum();
  }

  public long getRetryCount() {
    return retryCount.sum();
  }

  public long getRetryWaitTimeNanos() {
    return retryWaitTimeNanos.sum();
  }

  public long getPeerSwitchCount() {
    return peerSwitchCount.sum();
  }

  public long getExcludeAttemptCount() {
    return excludeAttemptCount.sum();
  }

  public long getSlowChunkCount() {
    return slowChunkCount.sum();
  }

  public long getMaxChunkRttNanos() {
    return maxChunkRttNanos.get();
  }

  public Map<String, WorkerFetchCost> getWorkerFetchCosts() {
    return Collections.unmodifiableMap(new HashMap<>(workerFetchCosts));
  }

  public static class WorkerFetchCost {
    private final LongAdder chunkCount = new LongAdder();
    private final LongAdder bytes = new LongAdder();
    private final LongAdder totalRttNanos = new LongAdder();
    private final AtomicLong maxRttNanos = new AtomicLong(0L);

    private void add(long chunkBytes, long rttNanos) {
      chunkCount.increment();
      bytes.add(chunkBytes);
      totalRttNanos.add(rttNanos);
      maxRttNanos.accumulateAndGet(rttNanos, Math::max);
    }

    public long getChunkCount() {
      return chunkCount.sum();
    }

    public long getBytes() {
      return bytes.sum();
    }

    public long getTotalRttNanos() {
      return totalRttNanos.sum();
    }

    public long getMaxRttNanos() {
      return maxRttNanos.get();
    }
  }
}
