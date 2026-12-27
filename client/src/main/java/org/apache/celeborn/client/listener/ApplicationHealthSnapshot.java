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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Immutable snapshot of client/master health taken after an application heartbeat attempt. */
public final class ApplicationHealthSnapshot {
  private final long timestampMs;
  private final long lastSuccessHeartbeatMs;
  private final String heartbeatStatus;
  private final boolean quotaAvailable;
  private final String quotaReason;
  private final int allocatedWorkerCount;
  private final int excludedWorkerCount;
  private final int shuttingWorkerCount;
  private final int registeredShufflesOnMaster;
  private final Map<String, String> excludedWorkerReasons;
  private final Map<String, Long> excludedWorkerTimestampsMs;
  private final List<String> shuttingWorkers;
  private final Map<String, Long> shuffleFallbackDelta;

  public ApplicationHealthSnapshot(
      long timestampMs,
      long lastSuccessHeartbeatMs,
      String heartbeatStatus,
      boolean quotaAvailable,
      String quotaReason,
      int allocatedWorkerCount,
      int excludedWorkerCount,
      int shuttingWorkerCount,
      int registeredShufflesOnMaster,
      Map<String, String> excludedWorkerReasons,
      Map<String, Long> excludedWorkerTimestampsMs,
      List<String> shuttingWorkers,
      Map<String, Long> shuffleFallbackDelta) {
    this.timestampMs = timestampMs;
    this.lastSuccessHeartbeatMs = lastSuccessHeartbeatMs;
    this.heartbeatStatus = heartbeatStatus;
    this.quotaAvailable = quotaAvailable;
    this.quotaReason = quotaReason == null ? "" : quotaReason;
    this.allocatedWorkerCount = allocatedWorkerCount;
    this.excludedWorkerCount = excludedWorkerCount;
    this.shuttingWorkerCount = shuttingWorkerCount;
    this.registeredShufflesOnMaster = registeredShufflesOnMaster;
    this.excludedWorkerReasons =
        excludedWorkerReasons == null
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new HashMap<>(excludedWorkerReasons));
    this.excludedWorkerTimestampsMs =
        excludedWorkerTimestampsMs == null
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new HashMap<>(excludedWorkerTimestampsMs));
    this.shuttingWorkers =
        shuttingWorkers == null
            ? Collections.emptyList()
            : Collections.unmodifiableList(new ArrayList<>(shuttingWorkers));
    this.shuffleFallbackDelta =
        shuffleFallbackDelta == null
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new HashMap<>(shuffleFallbackDelta));
  }

  public long getTimestampMs() {
    return timestampMs;
  }

  public long getLastSuccessHeartbeatMs() {
    return lastSuccessHeartbeatMs;
  }

  public String getHeartbeatStatus() {
    return heartbeatStatus;
  }

  public boolean isQuotaAvailable() {
    return quotaAvailable;
  }

  public String getQuotaReason() {
    return quotaReason;
  }

  public int getAllocatedWorkerCount() {
    return allocatedWorkerCount;
  }

  public int getExcludedWorkerCount() {
    return excludedWorkerCount;
  }

  public int getShuttingWorkerCount() {
    return shuttingWorkerCount;
  }

  public int getRegisteredShufflesOnMaster() {
    return registeredShufflesOnMaster;
  }

  public Map<String, String> getExcludedWorkerReasons() {
    return excludedWorkerReasons;
  }

  public Map<String, Long> getExcludedWorkerTimestampsMs() {
    return excludedWorkerTimestampsMs;
  }

  public List<String> getShuttingWorkers() {
    return shuttingWorkers;
  }

  public Map<String, Long> getShuffleFallbackDelta() {
    return shuffleFallbackDelta;
  }
}
