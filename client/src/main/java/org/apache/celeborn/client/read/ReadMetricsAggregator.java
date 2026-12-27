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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.celeborn.client.listener.ShuffleReadMetricsBatch;
import org.apache.celeborn.common.protocol.message.ControlMessages.ReadTotalsDelta;
import org.apache.celeborn.common.protocol.message.ControlMessages.ShuffleReadDelta;
import org.apache.celeborn.common.protocol.message.ControlMessages.WorkerFetchDelta;

/**
 * Executor-local accumulator of merged per-stream {@link ReadStreamStats}. Methods are synchronized
 * because merge happens once per closed input stream (low frequency) and drain happens periodically
 * on a single reporter thread; synchronization makes drain-and-reset exact with no lost increments.
 */
public class ReadMetricsAggregator {
  private long readBytes;
  private long chunkCount;
  private long chunkWaitTimeNanos;
  private long decompressTimeNanos;
  private long copyTimeNanos;
  private long retryCount;
  private long retryWaitTimeNanos;
  private long peerSwitchCount;
  private long excludeAttemptCount;
  private long slowChunkCount;
  private long maxChunkRttNanos;

  private final Map<Integer, ShuffleAccum> shuffleAccums = new HashMap<>();
  private final Map<String, WorkerAccum> workerAccums = new HashMap<>();

  public synchronized void merge(int appShuffleId, int shuffleId, ReadStreamStats stats) {
    if (stats == null || !stats.isActive()) return;
    try {
      long sReadBytes = stats.getReadBytes();
      long sChunkCount = stats.getChunkCount();
      long sChunkWait = stats.getChunkWaitTimeNanos();
      long sDecompress = stats.getDecompressTimeNanos();
      long sCopy = stats.getCopyTimeNanos();
      long sRetry = stats.getRetryCount();
      long sRetryWait = stats.getRetryWaitTimeNanos();
      long sPeerSwitch = stats.getPeerSwitchCount();
      long sExclude = stats.getExcludeAttemptCount();
      long sSlow = stats.getSlowChunkCount();
      long sMaxRtt = stats.getMaxChunkRttNanos();

      readBytes += sReadBytes;
      chunkCount += sChunkCount;
      chunkWaitTimeNanos += sChunkWait;
      decompressTimeNanos += sDecompress;
      copyTimeNanos += sCopy;
      retryCount += sRetry;
      retryWaitTimeNanos += sRetryWait;
      peerSwitchCount += sPeerSwitch;
      excludeAttemptCount += sExclude;
      slowChunkCount += sSlow;
      if (sMaxRtt > maxChunkRttNanos) maxChunkRttNanos = sMaxRtt;

      if (sReadBytes != 0
          || sChunkCount != 0
          || sChunkWait != 0
          || sDecompress != 0
          || sCopy != 0) {
        ShuffleAccum sa = shuffleAccums.get(shuffleId);
        if (sa == null) {
          sa = new ShuffleAccum(appShuffleId);
          shuffleAccums.put(shuffleId, sa);
        }
        sa.appShuffleId = appShuffleId;
        sa.readBytes += sReadBytes;
        sa.chunkCount += sChunkCount;
        sa.chunkWaitTimeNanos += sChunkWait;
        sa.decompressTimeNanos += sDecompress;
        sa.copyTimeNanos += sCopy;
      }

      for (Map.Entry<String, ReadStreamStats.WorkerFetchCost> e :
          stats.getWorkerFetchCosts().entrySet()) {
        ReadStreamStats.WorkerFetchCost cost = e.getValue();
        long wc = cost.getChunkCount();
        long wb = cost.getBytes();
        long wrtt = cost.getTotalRttNanos();
        long wmax = cost.getMaxRttNanos();
        if (wc == 0 && wb == 0 && wrtt == 0) continue;
        WorkerAccum wa = workerAccums.get(e.getKey());
        if (wa == null) {
          wa = new WorkerAccum();
          workerAccums.put(e.getKey(), wa);
        }
        wa.chunkCount += wc;
        wa.bytes += wb;
        wa.totalRttNanos += wrtt;
        if (wmax > wa.maxRttNanos) wa.maxRttNanos = wmax;
      }
    } finally {
      stats.deactivate();
    }
  }

  /** Drains current interval totals and resets them to zero; returns null when completely empty. */
  public synchronized ShuffleReadMetricsBatch drainBatch() {
    boolean empty =
        readBytes == 0
            && chunkCount == 0
            && chunkWaitTimeNanos == 0
            && decompressTimeNanos == 0
            && copyTimeNanos == 0
            && retryCount == 0
            && retryWaitTimeNanos == 0
            && peerSwitchCount == 0
            && excludeAttemptCount == 0
            && slowChunkCount == 0
            && maxChunkRttNanos == 0
            && shuffleAccums.isEmpty()
            && workerAccums.isEmpty();
    if (empty) return null;

    ReadTotalsDelta totals =
        new ReadTotalsDelta(
            chunkWaitTimeNanos,
            decompressTimeNanos,
            copyTimeNanos,
            retryCount,
            retryWaitTimeNanos,
            peerSwitchCount,
            excludeAttemptCount,
            slowChunkCount,
            maxChunkRttNanos);
    List<ShuffleReadDelta> shuffleDeltas = new ArrayList<>(shuffleAccums.size());
    for (Map.Entry<Integer, ShuffleAccum> e : shuffleAccums.entrySet()) {
      ShuffleAccum sa = e.getValue();
      shuffleDeltas.add(
          new ShuffleReadDelta(
              e.getKey(),
              sa.appShuffleId,
              sa.readBytes,
              sa.chunkCount,
              sa.chunkWaitTimeNanos,
              sa.decompressTimeNanos,
              sa.copyTimeNanos));
    }
    List<WorkerFetchDelta> workerDeltas = new ArrayList<>(workerAccums.size());
    for (Map.Entry<String, WorkerAccum> e : workerAccums.entrySet()) {
      WorkerAccum wa = e.getValue();
      workerDeltas.add(
          new WorkerFetchDelta(
              e.getKey(), wa.chunkCount, wa.bytes, wa.totalRttNanos, wa.maxRttNanos));
    }
    clearLocked();
    return new ShuffleReadMetricsBatch(totals, shuffleDeltas, workerDeltas);
  }

  public synchronized void clear() {
    clearLocked();
  }

  public synchronized int shuffleCount() {
    return shuffleAccums.size();
  }

  private void clearLocked() {
    readBytes = 0;
    chunkCount = 0;
    chunkWaitTimeNanos = 0;
    decompressTimeNanos = 0;
    copyTimeNanos = 0;
    retryCount = 0;
    retryWaitTimeNanos = 0;
    peerSwitchCount = 0;
    excludeAttemptCount = 0;
    slowChunkCount = 0;
    maxChunkRttNanos = 0;
    shuffleAccums.clear();
    workerAccums.clear();
  }

  private static class ShuffleAccum {
    int appShuffleId;
    long readBytes;
    long chunkCount;
    long chunkWaitTimeNanos;
    long decompressTimeNanos;
    long copyTimeNanos;

    ShuffleAccum(int appShuffleId) {
      this.appShuffleId = appShuffleId;
    }
  }

  private static class WorkerAccum {
    long chunkCount;
    long bytes;
    long totalRttNanos;
    long maxRttNanos;
  }
}
