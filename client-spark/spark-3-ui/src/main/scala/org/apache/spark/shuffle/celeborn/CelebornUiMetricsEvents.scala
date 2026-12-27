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

package org.apache.spark.shuffle.celeborn

import org.apache.spark.scheduler.SparkListenerEvent

/** Cumulative write/compression metrics of one physical Celeborn shuffle. */
private[celeborn] case class ShuffleWriteStatItem(
    shuffleId: Int,
    appShuffleId: Int,
    uncompressedBytes: Long,
    compressedBytes: Long,
    reportedMappers: Long)

/**
 * Throttled batch of cumulative per-shuffle write metrics. Posted as a single batch event so
 * that a flush cycle produces at most one event-log entry instead of one per mapper task.
 */
private[celeborn] case class CelebornShuffleWriteStatsBatchEvent(items: Seq[ShuffleWriteStatItem])
  extends SparkListenerEvent

/** Throttled client heartbeat, quota and worker-health snapshot reported to the UI. */
private[celeborn] case class CelebornHealthSnapshotEvent(
    timestampMs: Long,
    lastSuccessHeartbeatMs: Long,
    heartbeatStatus: String,
    quotaAvailable: Boolean,
    quotaReason: String,
    allocatedWorkerCount: Int,
    excludedWorkerCount: Int,
    shuttingWorkerCount: Int,
    registeredShufflesOnMaster: Int,
    excludedWorkerReasons: Map[String, String],
    excludedWorkerTimestampsMs: Map[String, Long],
    shuttingWorkers: Seq[String],
    fallbackTotals: Map[String, Long],
    heartbeatIntervalMs: Long = 0L) extends SparkListenerEvent

/** Non-default effective Celeborn client configuration snapshot with its default values. */
private[celeborn] case class CelebornEffectiveConfEvent(
    info: Seq[(String, String)],
    defaults: Map[String, String]) extends SparkListenerEvent
