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

package org.apache.celeborn.client.listener;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/** Immutable detailed summary of one shuffle's final commit. */
public final class ShuffleCommitDetail {
  private final int shuffleId;
  private final int appShuffleId;
  private final long commitFilesTimeMs;
  private final boolean dataLost;

  // Count and bytes of files >= minPartitionSizeToEstimate (used for map size estimation).
  private final long largeFileCount;
  private final long largeFileBytes;

  // Counts of all committed non-empty files (bytes > 0), independent of the estimation threshold.
  private final long primaryFileCount;
  private final long replicaFileCount;

  private final long failedPrimaryFileCount;
  private final long failedReplicaFileCount;

  // Highest primary epochs per partition in final commit; -1 when empty.
  private final int minEpoch;
  private final int maxEpoch;

  private final long commitRetryTimes;
  private final int failedWorkerCount;
  private final long partitionSizeThresholdBytes;
  private final Map<String, Long> storageTypeCounts;

  public ShuffleCommitDetail(
      int shuffleId,
      int appShuffleId,
      long commitFilesTimeMs,
      boolean dataLost,
      long largeFileCount,
      long largeFileBytes,
      long primaryFileCount,
      long replicaFileCount,
      long failedPrimaryFileCount,
      long failedReplicaFileCount,
      int minEpoch,
      int maxEpoch,
      long commitRetryTimes,
      int failedWorkerCount,
      long partitionSizeThresholdBytes,
      Map<String, Long> storageTypeCounts) {
    this.shuffleId = shuffleId;
    this.appShuffleId = appShuffleId;
    this.commitFilesTimeMs = commitFilesTimeMs;
    this.dataLost = dataLost;
    this.largeFileCount = largeFileCount;
    this.largeFileBytes = largeFileBytes;
    this.primaryFileCount = primaryFileCount;
    this.replicaFileCount = replicaFileCount;
    this.failedPrimaryFileCount = failedPrimaryFileCount;
    this.failedReplicaFileCount = failedReplicaFileCount;
    this.minEpoch = minEpoch;
    this.maxEpoch = maxEpoch;
    this.commitRetryTimes = commitRetryTimes;
    this.failedWorkerCount = failedWorkerCount;
    this.partitionSizeThresholdBytes = partitionSizeThresholdBytes;
    this.storageTypeCounts =
        storageTypeCounts == null
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new HashMap<>(storageTypeCounts));
  }

  public int getShuffleId() {
    return shuffleId;
  }

  public int getAppShuffleId() {
    return appShuffleId;
  }

  public long getCommitFilesTimeMs() {
    return commitFilesTimeMs;
  }

  public boolean isDataLost() {
    return dataLost;
  }

  public long getLargeFileCount() {
    return largeFileCount;
  }

  public long getLargeFileBytes() {
    return largeFileBytes;
  }

  public long getPrimaryFileCount() {
    return primaryFileCount;
  }

  public long getReplicaFileCount() {
    return replicaFileCount;
  }

  public long getFailedPrimaryFileCount() {
    return failedPrimaryFileCount;
  }

  public long getFailedReplicaFileCount() {
    return failedReplicaFileCount;
  }

  public int getMinEpoch() {
    return minEpoch;
  }

  public int getMaxEpoch() {
    return maxEpoch;
  }

  public long getCommitRetryTimes() {
    return commitRetryTimes;
  }

  public int getFailedWorkerCount() {
    return failedWorkerCount;
  }

  public long getPartitionSizeThresholdBytes() {
    return partitionSizeThresholdBytes;
  }

  public Map<String, Long> getStorageTypeCounts() {
    return storageTypeCounts;
  }
}
