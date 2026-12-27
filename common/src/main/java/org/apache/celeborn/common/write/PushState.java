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

package org.apache.celeborn.common.write;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

import org.apache.commons.lang3.tuple.Pair;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.CommitMetadata;
import org.apache.celeborn.common.exception.CelebornIOException;
import org.apache.celeborn.common.protocol.PartitionLocation;
import org.apache.celeborn.common.util.JavaUtils;

public class PushState {

  private final int pushBufferMaxSize;
  public AtomicReference<IOException> exception = new AtomicReference<>();
  private final InFlightRequestTracker inFlightRequestTracker;
  // partition id -> CommitMetadata
  private final ConcurrentHashMap<Integer, CommitMetadata> commitMetadataMap =
      JavaUtils.newConcurrentHashMap();

  private final Map<String, LocationPushFailedBatches> failedBatchMap;

  // Extended write-path timing/cost counters in nanoseconds (keyed by map task lifetime).
  private final LongAdder queueWaitTimeNanos = new LongAdder();
  private final LongAdder queueStallTimeNanos = new LongAdder();
  private final LongAdder inflightWaitTimeNanos = new LongAdder();
  private final LongAdder drainWaitTimeNanos = new LongAdder();
  private final LongAdder compressTimeNanos = new LongAdder();
  private final LongAdder slowPushCount = new LongAdder();
  private final AtomicLong maxPushRttNanos = new AtomicLong(0L);
  private final ConcurrentHashMap<String, PushWorkerCounters> perWorkerPush =
      JavaUtils.newConcurrentHashMap();

  public PushState(CelebornConf conf) {
    pushBufferMaxSize = conf.clientPushBufferMaxSize();
    inFlightRequestTracker = new InFlightRequestTracker(conf, this);
    failedBatchMap = JavaUtils.newConcurrentHashMap();
  }

  public void addQueueWaitTimeNanos(long nanos) {
    if (nanos > 0) queueWaitTimeNanos.add(nanos);
  }

  public void addQueueStallTimeNanos(long nanos) {
    if (nanos > 0) queueStallTimeNanos.add(nanos);
  }

  public void addInflightWaitTimeNanos(long nanos) {
    if (nanos > 0) inflightWaitTimeNanos.add(nanos);
  }

  public void addDrainWaitTimeNanos(long nanos) {
    if (nanos > 0) drainWaitTimeNanos.add(nanos);
  }

  public void addCompressTimeNanos(long nanos) {
    if (nanos > 0) compressTimeNanos.add(nanos);
  }

  public long getQueueWaitTimeNanos() {
    return queueWaitTimeNanos.sum();
  }

  public long getQueueStallTimeNanos() {
    return queueStallTimeNanos.sum();
  }

  public long getInflightWaitTimeNanos() {
    return inflightWaitTimeNanos.sum();
  }

  public long getDrainWaitTimeNanos() {
    return drainWaitTimeNanos.sum();
  }

  public long getCompressTimeNanos() {
    return compressTimeNanos.sum();
  }

  public long getSlowPushCount() {
    return slowPushCount.sum();
  }

  public long getMaxPushRttNanos() {
    return maxPushRttNanos.get();
  }

  private PushWorkerCounters countersFor(String workerUniqueId) {
    if (workerUniqueId == null || workerUniqueId.isEmpty()) return null;
    return perWorkerPush.computeIfAbsent(workerUniqueId, k -> new PushWorkerCounters());
  }

  public void recordPushSuccess(
      String workerUniqueId, long pushBytes, long rttNanos, long slowPushThresholdNanos) {
    try {
      PushWorkerCounters counters = countersFor(workerUniqueId);
      if (counters != null) {
        counters.pushCount.increment();
        counters.pushBytes.add(pushBytes);
        counters.totalPushRttNanos.add(rttNanos);
      }
      maxPushRttNanos.accumulateAndGet(rttNanos, Math::max);
      if (rttNanos >= slowPushThresholdNanos) {
        slowPushCount.increment();
      }
    } catch (Throwable ignored) {
      // Metrics must never interfere with push callbacks.
    }
  }

  public void recordPushFailure(String workerUniqueId, String reason) {
    try {
      PushWorkerCounters counters = countersFor(workerUniqueId);
      if (counters != null) {
        counters.failureCount.increment();
        if (reason != null) {
          counters.lastFailureReason.set(reason.length() > 200 ? reason.substring(0, 200) : reason);
        }
      }
    } catch (Throwable ignored) {
      // Metrics must never interfere with push callbacks.
    }
  }

  public void recordPushCongested(String workerUniqueId, boolean primary) {
    try {
      PushWorkerCounters counters = countersFor(workerUniqueId);
      if (counters != null) {
        if (primary) counters.primaryCongestedCount.increment();
        else counters.replicaCongestedCount.increment();
      }
    } catch (Throwable ignored) {
      // Metrics must never interfere with push callbacks.
    }
  }

  public List<PushWorkerSnapshot> getPushWorkerSnapshots() {
    List<PushWorkerSnapshot> result = new ArrayList<>(perWorkerPush.size());
    for (Map.Entry<String, PushWorkerCounters> entry : perWorkerPush.entrySet()) {
      PushWorkerCounters c = entry.getValue();
      result.add(
          new PushWorkerSnapshot(
              entry.getKey(),
              c.pushCount.sum(),
              c.pushBytes.sum(),
              c.totalPushRttNanos.sum(),
              c.failureCount.sum(),
              c.lastFailureReason.get(),
              c.primaryCongestedCount.sum(),
              c.replicaCongestedCount.sum()));
    }
    return result;
  }

  private static class PushWorkerCounters {
    final LongAdder pushCount = new LongAdder();
    final LongAdder pushBytes = new LongAdder();
    final LongAdder totalPushRttNanos = new LongAdder();
    final LongAdder failureCount = new LongAdder();
    final AtomicReference<String> lastFailureReason = new AtomicReference<>("");
    final LongAdder primaryCongestedCount = new LongAdder();
    final LongAdder replicaCongestedCount = new LongAdder();
  }

  public static class PushWorkerSnapshot {
    public final String workerUniqueId;
    public final long pushCount;
    public final long pushBytes;
    public final long totalPushRttNanos;
    public final long failureCount;
    public final String lastFailureReason;
    public final long primaryCongestedCount;
    public final long replicaCongestedCount;

    public PushWorkerSnapshot(
        String workerUniqueId,
        long pushCount,
        long pushBytes,
        long totalPushRttNanos,
        long failureCount,
        String lastFailureReason,
        long primaryCongestedCount,
        long replicaCongestedCount) {
      this.workerUniqueId = workerUniqueId;
      this.pushCount = pushCount;
      this.pushBytes = pushBytes;
      this.totalPushRttNanos = totalPushRttNanos;
      this.failureCount = failureCount;
      this.lastFailureReason = lastFailureReason == null ? "" : lastFailureReason;
      this.primaryCongestedCount = primaryCongestedCount;
      this.replicaCongestedCount = replicaCongestedCount;
    }
  }

  public void cleanup() {
    inFlightRequestTracker.cleanup();
  }

  // key: ${primary addr}, ${replica addr} value: list of data batch
  public final ConcurrentHashMap<Pair<String, String>, DataBatches> batchesMap =
      JavaUtils.newConcurrentHashMap();

  public boolean addBatchData(
      Pair<String, String> addressPair, PartitionLocation loc, int batchId, byte[] body) {
    DataBatches batches = batchesMap.computeIfAbsent(addressPair, (s) -> new DataBatches());
    batches.addDataBatch(loc, batchId, body);
    return batches.getTotalSize() > pushBufferMaxSize;
  }

  public DataBatches takeDataBatches(Pair<String, String> addressPair) {
    return batchesMap.remove(addressPair);
  }

  public int nextBatchId() {
    return inFlightRequestTracker.nextBatchId();
  }

  public void addBatch(int batchId, int batchBytesSize, String hostAndPushPort) {
    inFlightRequestTracker.addBatch(batchId, batchBytesSize, hostAndPushPort);
  }

  public void removeBatch(int batchId, String hostAndPushPort) {
    try {
      inFlightRequestTracker.removeBatch(batchId, hostAndPushPort);
    } catch (Throwable t) {
      exception.compareAndSet(
          null,
          new CelebornIOException(
              "Failed to remove batch " + batchId + " for " + hostAndPushPort, t));
      throw t;
    }
  }

  public void onSuccess(String hostAndPushPort) {
    inFlightRequestTracker.onSuccess(hostAndPushPort);
  }

  public void onCongestControl(String hostAndPushPort) {
    inFlightRequestTracker.onCongestControl(hostAndPushPort);
  }

  public boolean limitMaxInFlight(String hostAndPushPort) throws IOException {
    return inFlightRequestTracker.limitMaxInFlight(hostAndPushPort);
  }

  public boolean limitZeroInFlight() throws IOException {
    return inFlightRequestTracker.limitZeroInFlight();
  }

  public int remainingAllowPushes(String hostAndPushPort) {
    return inFlightRequestTracker.remainingAllowPushes(hostAndPushPort);
  }

  public void recordFailedBatch(String partitionId, int mapId, int attemptId, int batchId) {
    this.failedBatchMap
        .computeIfAbsent(partitionId, (s) -> new LocationPushFailedBatches())
        .addFailedBatch(mapId, attemptId, batchId);
  }

  public Map<String, LocationPushFailedBatches> getFailedBatches() {
    return this.failedBatchMap;
  }

  public int[] getCRC32PerPartition(boolean shuffleIntegrityCheckEnabled, int numPartitions) {
    if (!shuffleIntegrityCheckEnabled) {
      return new int[0];
    }

    int[] crc32PerPartition = new int[numPartitions];
    for (Map.Entry<Integer, CommitMetadata> entry : commitMetadataMap.entrySet()) {
      crc32PerPartition[entry.getKey()] = entry.getValue().getChecksum();
    }
    return crc32PerPartition;
  }

  public long[] getBytesWrittenPerPartition(
      boolean shuffleIntegrityCheckEnabled, int numPartitions) {
    if (!shuffleIntegrityCheckEnabled) {
      return new long[0];
    }
    long[] bytesWrittenPerPartition = new long[numPartitions];
    for (Map.Entry<Integer, CommitMetadata> entry : commitMetadataMap.entrySet()) {
      bytesWrittenPerPartition[entry.getKey()] = entry.getValue().getBytes();
    }
    return bytesWrittenPerPartition;
  }

  public void addDataWithOffsetAndLength(int partitionId, byte[] data, int offset, int length) {
    CommitMetadata commitMetadata =
        commitMetadataMap.computeIfAbsent(partitionId, id -> new CommitMetadata());
    commitMetadata.addDataWithOffsetAndLength(data, offset, length);
  }

  public void addData(int partitionId, ByteBuffer data) {
    CommitMetadata commitMetadata =
        commitMetadataMap.computeIfAbsent(partitionId, id -> new CommitMetadata());
    commitMetadata.addData(data);
  }
}
