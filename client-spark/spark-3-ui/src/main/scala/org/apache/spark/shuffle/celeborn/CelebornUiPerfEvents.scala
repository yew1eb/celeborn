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

/** Cumulative write-path timing/count totals in nanoseconds (maxPushRttNs is a max, not a sum). */
private[celeborn] case class ShuffleWriteTimingTotals(
    serializeTimeNs: Long = 0L,
    copyTimeNs: Long = 0L,
    queueWaitTimeNs: Long = 0L,
    compressTimeNs: Long = 0L,
    queueStallTimeNs: Long = 0L,
    inflightWaitTimeNs: Long = 0L,
    drainWaitTimeNs: Long = 0L,
    slowPushCount: Long = 0L,
    maxPushRttNs: Long = 0L)

/** Cumulative write-path timings of one physical Celeborn shuffle. */
private[celeborn] case class ShuffleWriteTimingItem(
    shuffleId: Int = 0,
    appShuffleId: Int = Int.MinValue,
    totals: ShuffleWriteTimingTotals = ShuffleWriteTimingTotals())

/** Cumulative push callback stats of one worker, keyed by WorkerInfo.toUniqueId. */
private[celeborn] case class WorkerPushStatItem(
    workerId: String = "",
    pushCount: Long = 0L,
    pushBytes: Long = 0L,
    totalPushRttNs: Long = 0L,
    failureCount: Long = 0L,
    lastFailureReason: String = "",
    primaryCongestedCount: Long = 0L,
    replicaCongestedCount: Long = 0L)

/** Cumulative non-overlapping read-path timing/count totals in nanoseconds. */
private[celeborn] case class ShuffleReadTimingTotals(
    chunkWaitTimeNs: Long = 0L,
    decompressTimeNs: Long = 0L,
    copyTimeNs: Long = 0L,
    retryCount: Long = 0L,
    retryWaitTimeNs: Long = 0L,
    peerSwitchCount: Long = 0L,
    excludeAttemptCount: Long = 0L,
    slowChunkCount: Long = 0L,
    maxChunkRttNs: Long = 0L)

/** Cumulative stream read metrics of one physical Celeborn shuffle. */
private[celeborn] case class ShuffleReadStatItem(
    shuffleId: Int = 0,
    appShuffleId: Int = 0,
    readBytes: Long = 0L,
    chunkCount: Long = 0L,
    chunkWaitTimeNs: Long = 0L,
    decompressTimeNs: Long = 0L,
    copyTimeNs: Long = 0L)

/** Cumulative remote worker fetch stats of one worker, keyed by WorkerInfo.toUniqueId. */
private[celeborn] case class WorkerFetchStatItem(
    workerId: String = "",
    chunkCount: Long = 0L,
    fetchBytes: Long = 0L,
    totalRttNs: Long = 0L,
    maxRttNs: Long = 0L)

/**
 * Throttled (at most once per 30s flush tick) cumulative snapshot of extended write/read performance
 * metrics. All fields have defaults for forward-compatible JSON deserialization. The listener
 * overwrites KVStore entities with each snapshot, making handling idempotent and ensuring History
 * Server replay converges to the final cumulative totals without needing an ApplicationEnd event.
 */
private[celeborn] case class CelebornShufflePerfBatchEvent(
    timestampMs: Long = 0L,
    collectionEnabled: Boolean = true,
    writeTotals: ShuffleWriteTimingTotals = ShuffleWriteTimingTotals(),
    writeItems: Seq[ShuffleWriteTimingItem] = Seq.empty,
    pushWorkers: Seq[WorkerPushStatItem] = Seq.empty,
    readTotals: ShuffleReadTimingTotals = ShuffleReadTimingTotals(),
    readItems: Seq[ShuffleReadStatItem] = Seq.empty,
    fetchWorkers: Seq[WorkerFetchStatItem] = Seq.empty) extends SparkListenerEvent
