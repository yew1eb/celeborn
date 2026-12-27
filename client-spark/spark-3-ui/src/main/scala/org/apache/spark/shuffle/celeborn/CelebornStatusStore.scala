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

import scala.annotation.meta.getter
import scala.collection.JavaConverters._

import com.fasterxml.jackson.annotation.JsonIgnore
import org.apache.spark.status.StageDataWrapper
import org.apache.spark.util.Utils
import org.apache.spark.util.kvstore.{KVIndex, KVStore}

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus

private[celeborn] case class AggregatedTaskInfoUIData(
    shuffleWriteBytes: Long,
    shuffleWriteTimeMs: Long,
    shuffleReadBytes: Long,
    shuffleFetchWaitTimeMs: Long,
    taskDurationMs: Long,
    // Bytes pushed before compression; 0 for records written by older versions.
    uncompressedShuffleBytes: Long = 0L,
    // Bytes pushed after compression, from the same MapperEnd reports; 0 for older records.
    compressedShuffleBytes: Long = 0L,
    // Sum of durations of tasks with non-zero shuffle activity; 0 for older records.
    shuffleTaskDurationMs: Long = 0L,
    // Distinct Spark shuffle IDs observed with Spark fallback (bounded); 0 when none/unreported.
    fallbackShuffleCount: Long = 0L) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[AggregatedTaskInfoUIData].getName
}

private[celeborn] class CelebornPropertiesUIData(
    val info: Seq[(String, String)]) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[CelebornPropertiesUIData].getName
}

private[celeborn] class CelebornBuildInfoUIData(
    val info: Seq[(String, String)]) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[CelebornBuildInfoUIData].getName
}

private[celeborn] case class RegisteredShuffleUIData(
    appShuffleId: Int,
    mappers: Int,
    partitions: Int,
    fallback: Boolean,
    stageRerun: Boolean) {
  @JsonIgnore
  @KVIndex
  def id: Int = appShuffleId
}

private[celeborn] case class ShuffleStageUIData(
    @(KVIndex @getter)("appShuffleId") appShuffleId: Int,
    stageId: Int,
    attempt: Int,
    shuffleId: Option[Int],
    // Legacy field retained only to read event logs written before FetchStatus reporting.
    available: Option[Boolean] = None,
    observedOrder: Long = 0L) {
  @JsonIgnore
  @KVIndex
  def id: Array[Int] = Array(stageId, attempt, appShuffleId, physicalShuffleId)

  @JsonIgnore
  @KVIndex(ShuffleStageUIData.PHYSICAL_SHUFFLE_ID)
  def physicalShuffleId: Int = shuffleId.getOrElse(-1)

  @JsonIgnore
  @KVIndex(ShuffleStageUIData.OBSERVED_ORDER)
  def observedOrderIndex: Long = observedOrder
}

private[celeborn] object ShuffleStageUIData {
  final val PHYSICAL_SHUFFLE_ID = "physicalShuffleId"
  final val OBSERVED_ORDER = "observedOrder"

  // The legacy flag recorded the mapping without checking mapper completion.
  def legacyFetchStatus(available: Boolean): FetchStatus =
    if (available) FetchStatus.PENDING else FetchStatus.UNAVAILABLE
}

private[celeborn] case class ShuffleFetchStatusUIData(
    appShuffleId: Int,
    shuffleId: Int,
    status: FetchStatus,
    fromReducerResponse: Boolean = false,
    reason: String = "",
    retired: Boolean = false) {
  @JsonIgnore
  @KVIndex
  def id: Array[Int] = Array(appShuffleId, shuffleId)
}

private[celeborn] case class RegisteredShuffleRow(
    appShuffleId: Int,
    registration: Option[RegisteredShuffleUIData],
    stage: Option[ShuffleStageUIData],
    assignment: Option[ShuffleAssignmentUIData],
    fetchStatus: Option[FetchStatus] = None,
    statusReason: String = "",
    retired: Boolean = false,
    fromReducerResponse: Boolean = false) {
  def shuffleId: Option[Int] = stage.flatMap(_.shuffleId)
    .orElse(assignment.map(_.shuffleId))
    .orElse(registration.filter(r => !r.fallback && !r.stageRerun).map(_.appShuffleId))
}

private[celeborn] case class ShuffleAssignmentUIData(
    shuffleId: Int,
    @(KVIndex @getter)("appShuffleId") appShuffleId: Int,
    workers: Int,
    slots: Int,
    minWorkerSlots: Int,
    maxWorkerSlots: Int) {

  @JsonIgnore
  @KVIndex
  def id: Int = shuffleId
}

private[celeborn] case class ShuffleCommitUIData(
    shuffleId: Int,
    commitFilesTimeMs: Long,
    dataLost: Boolean,
    files: Option[java.lang.Long] = None,
    bytes: Option[java.lang.Long] = None,
    minEpoch: Option[Int] = None,
    maxEpoch: Option[Int] = None,
    sequence: Long = 0L,
    appShuffleId: Option[Int] = None,
    primaryFiles: Option[java.lang.Long] = None,
    replicaFiles: Option[java.lang.Long] = None,
    failedPrimaryFiles: Option[java.lang.Long] = None,
    failedReplicaFiles: Option[java.lang.Long] = None,
    commitRetryTimes: Option[java.lang.Long] = None,
    failedWorkers: Option[Int] = None,
    partitionSizeThresholdBytes: Option[java.lang.Long] = None,
    storageTypeCounts: Map[String, Long] = Map.empty) {

  @JsonIgnore
  @KVIndex
  def id: Int = shuffleId

  @JsonIgnore
  @KVIndex(ShuffleCommitUIData.COMPLETION_ORDER)
  def order: Long = sequence
}

private[celeborn] object ShuffleCommitUIData {
  final val COMPLETION_ORDER = "completionOrder"
}

private[celeborn] case class ShuffleWriteStatsUIData(
    shuffleId: Int,
    @(KVIndex @getter)("appShuffleId") appShuffleId: Int,
    uncompressedBytes: Long,
    compressedBytes: Long,
    reportedMappers: Long,
    sequence: Long = 0L) {
  @JsonIgnore
  @KVIndex
  def id: Int = shuffleId

  @JsonIgnore
  @KVIndex(ShuffleWriteStatsUIData.UPDATE_ORDER)
  def order: Long = sequence
}

private[celeborn] object ShuffleWriteStatsUIData {
  final val UPDATE_ORDER = "updateOrder"
}

/** Cumulative revive counts of one physical Celeborn shuffle, broken down by worker and cause. */
private[celeborn] case class ShuffleReviveUIData(
    shuffleId: Int,
    @(KVIndex @getter)("appShuffleId") appShuffleId: Int,
    totalRevives: Long,
    softSplits: Long,
    hardSplits: Long,
    otherFailures: Long,
    workerRevives: Map[String, Map[String, Int]],
    sequence: Long = 0L) {
  @JsonIgnore
  @KVIndex
  def id: Int = shuffleId

  @JsonIgnore
  @KVIndex(ShuffleReviveUIData.REVIVE_ORDER)
  def order: Long = sequence
}

private[celeborn] object ShuffleReviveUIData {
  final val REVIVE_ORDER = "reviveOrder"
}

/** Shuffles and slots of each worker, over all shuffles of the application (lifetime cumulative). */
private[celeborn] case class WorkerSlotsUIData(
    shuffles: Long,
    workerShuffles: Map[String, Int],
    workerSlots: Map[String, Int]) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[WorkerSlotsUIData].getName
}

/** Slots reserved by currently non-retired shuffles, keyed by worker unique id. */
private[celeborn] case class ActiveWorkerSlotsUIData(workerSlots: Map[String, Int]) {
  @JsonIgnore
  @KVIndex
  def id: String = classOf[ActiveWorkerSlotsUIData].getName
}

/** Revived partitions of each worker by revive cause, over all shuffles of the application. */
private[celeborn] case class WorkerRevivesUIData(workerRevives: Map[String, Map[String, Int]]) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[WorkerRevivesUIData].getName
}

private[celeborn] case class CelebornHealthUIData(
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
    heartbeatIntervalMs: Long = 0L) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[CelebornHealthUIData].getName
}

private[celeborn] case class CelebornEffectiveConfUIData(
    info: Seq[(String, String)],
    defaults: Map[String, String]) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[CelebornEffectiveConfUIData].getName
}

/**
 * Marker persisted during History Server replay when the application's recorded
 * `spark.plugins` or `spark.plugins.defaultList` contains [[CelebornPlugin]].
 * `setupUI` runs on a fresh plugin
 * instance (FsHistoryProvider loads plugins again after replay), so the opt-in
 * state has to be passed through the KVStore rather than in memory.
 */
private[celeborn] class CelebornExtensionEnabledUIData {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[CelebornExtensionEnabledUIData].getName
}

/** Application-wide cumulative write-path timing totals. Singleton keyed by class name. */
private[celeborn] case class ShuffleWriteTimingTotalsUIData(
    totals: ShuffleWriteTimingTotals = ShuffleWriteTimingTotals()) {
  @JsonIgnore
  @KVIndex
  def id: String = classOf[ShuffleWriteTimingTotalsUIData].getName
}

/** Application-wide cumulative read-path timing totals. Singleton keyed by class name. */
private[celeborn] case class ShuffleReadTimingTotalsUIData(
    totals: ShuffleReadTimingTotals = ShuffleReadTimingTotals()) {
  @JsonIgnore
  @KVIndex
  def id: String = classOf[ShuffleReadTimingTotalsUIData].getName
}

/** Cumulative extended write-path timings of one physical Celeborn shuffle. */
private[celeborn] case class ShufflePerfWriteUIData(
    shuffleId: Int,
    @(KVIndex @getter)("appShuffleId") appShuffleId: Int,
    totals: ShuffleWriteTimingTotals,
    sequence: Long = 0L) {
  @JsonIgnore
  @KVIndex
  def id: Int = shuffleId

  @JsonIgnore
  @KVIndex(ShufflePerfWriteUIData.UPDATE_ORDER)
  def order: Long = sequence
}

private[celeborn] object ShufflePerfWriteUIData {
  final val UPDATE_ORDER = "updateOrder"
}

/** Cumulative stream read metrics of one physical Celeborn shuffle. */
private[celeborn] case class ShufflePerfReadUIData(
    shuffleId: Int,
    @(KVIndex @getter)("appShuffleId") appShuffleId: Int,
    readBytes: Long,
    chunkCount: Long,
    chunkWaitTimeNs: Long,
    decompressTimeNs: Long,
    copyTimeNs: Long,
    sequence: Long = 0L) {
  @JsonIgnore
  @KVIndex
  def id: Int = shuffleId

  @JsonIgnore
  @KVIndex(ShufflePerfReadUIData.UPDATE_ORDER)
  def order: Long = sequence
}

private[celeborn] object ShufflePerfReadUIData {
  final val UPDATE_ORDER = "updateOrder"
}

/** Cumulative push callback costs of one worker, keyed by WorkerInfo.toUniqueId. */
private[celeborn] case class WorkerPushCostUIData(
    workerId: String,
    pushCount: Long,
    pushBytes: Long,
    totalPushRttNs: Long,
    failureCount: Long,
    lastFailureReason: String,
    primaryCongestedCount: Long,
    replicaCongestedCount: Long) {
  @JsonIgnore
  @KVIndex
  def id: String = workerId
}

/** Cumulative remote fetch costs of one worker, keyed by WorkerInfo.toUniqueId. */
private[celeborn] case class WorkerFetchCostUIData(
    workerId: String,
    chunkCount: Long,
    fetchBytes: Long,
    totalRttNs: Long,
    maxRttNs: Long) {
  @JsonIgnore
  @KVIndex
  def id: String = workerId
}

/** Records whether extended performance metric collection was enabled by client config. */
private[celeborn] case class ShufflePerfMetaUIData(collectionEnabled: Boolean = true) {
  @JsonIgnore
  @KVIndex
  def id: String = classOf[ShufflePerfMetaUIData].getName
}

private[celeborn] class CelebornStatusStore(store: KVStore) {

  def aggregatedTaskInfo(): AggregatedTaskInfoUIData = {
    val kClass = classOf[AggregatedTaskInfoUIData]
    try {
      store.read(kClass, kClass.getName)
    } catch {
      case _: NoSuchElementException => AggregatedTaskInfoUIData(0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L)
    }
  }

  def celebornProperties(): CelebornPropertiesUIData = {
    val kClass = classOf[CelebornPropertiesUIData]
    try {
      store.read(kClass, kClass.getName)
    } catch {
      case _: NoSuchElementException => new CelebornPropertiesUIData(Seq.empty)
    }
  }

  def buildInfo(): CelebornBuildInfoUIData = {
    val kClass = classOf[CelebornBuildInfoUIData]
    try {
      store.read(kClass, kClass.getName)
    } catch {
      case _: NoSuchElementException => new CelebornBuildInfoUIData(Seq.empty)
    }
  }

  def hasStageAttempt(stageId: Int, attempt: Int): Boolean = {
    // Spark also retains result stages, so it can evict a producer before Celeborn does.
    try {
      store.read(classOf[StageDataWrapper], Array(stageId, attempt))
      true
    } catch {
      case _: NoSuchElementException => false
    }
  }

  def registeredShuffles(): Seq[RegisteredShuffleRow] = {
    val stages =
      Utils.tryWithResource(store.view(classOf[ShuffleStageUIData]).closeableIterator()) {
        iter => iter.asScala.toList
      }
    val registrations = Utils.tryWithResource(
      store.view(classOf[RegisteredShuffleUIData]).closeableIterator()) { iter =>
      iter.asScala.map(r => r.appShuffleId -> r).toMap
    }
    val assignments = shuffleAssignments()
    val assignmentsById = assignments.map(a => (a.appShuffleId, a.shuffleId) -> a).toMap

    val stageRows = stages.map { stage =>
      val row = RegisteredShuffleRow(
        stage.appShuffleId,
        registrations.get(stage.appShuffleId),
        Some(stage),
        None)
      row.copy(assignment =
        row.shuffleId.flatMap(id => assignmentsById.get((row.appShuffleId, id))))
    }
    val stageAssignments =
      stageRows.flatMap(_.assignment).map(a => (a.appShuffleId, a.shuffleId)).toSet
    val assignmentRows = assignments.collect {
      case a if !stageAssignments.contains((a.appShuffleId, a.shuffleId)) =>
        RegisteredShuffleRow(a.appShuffleId, registrations.get(a.appShuffleId), None, Some(a))
    }
    val represented = (stageRows.iterator ++ assignmentRows.iterator).map(_.appShuffleId).toSet
    val registrationRows =
      registrations.valuesIterator.filterNot(r => represented.contains(r.appShuffleId))
        .map(r => RegisteredShuffleRow(r.appShuffleId, Some(r), None, None)).toList

    val statusesById = Utils.tryWithResource(
      store.view(classOf[ShuffleFetchStatusUIData]).closeableIterator()) { iter =>
      iter.asScala.map(s => (s.appShuffleId, s.shuffleId) -> s).toMap
    }
    (stageRows ++ assignmentRows ++ registrationRows).map { row =>
      val statusRow = row.shuffleId.flatMap(id => statusesById.get((row.appShuffleId, id)))
      row.copy(
        fetchStatus = statusRow.map(_.status).orElse(
          row.stage.flatMap(_.available).map(ShuffleStageUIData.legacyFetchStatus)),
        statusReason = statusRow.map(_.reason).getOrElse(""),
        retired = statusRow.exists(_.retired),
        fromReducerResponse = statusRow.exists(_.fromReducerResponse))
    }.sortBy(row =>
      (row.appShuffleId, row.stage.map(_.stageId), row.stage.map(_.attempt), row.shuffleId)).reverse
  }

  def shuffleAssignments(): Seq[ShuffleAssignmentUIData] = {
    Utils.tryWithResource(store.view(classOf[ShuffleAssignmentUIData]).closeableIterator()) {
      iter => iter.asScala.toList
    }
  }

  def shuffleCommits(): Seq[ShuffleCommitUIData] = {
    Utils.tryWithResource(store.view(classOf[ShuffleCommitUIData])
      .closeableIterator()) { iter =>
      iter.asScala.toList.sortBy(row => (row.sequence, row.shuffleId)).reverse
    }
  }

  def shuffleWriteStats(): Map[Int, ShuffleWriteStatsUIData] = {
    Utils.tryWithResource(store.view(classOf[ShuffleWriteStatsUIData]).closeableIterator()) {
      iter => iter.asScala.map(s => s.shuffleId -> s).toMap
    }
  }

  def shuffleRevives(): Seq[ShuffleReviveUIData] = {
    Utils.tryWithResource(store.view(classOf[ShuffleReviveUIData]).closeableIterator()) { iter =>
      iter.asScala.toList.sortBy(r => (-r.totalRevives, -r.sequence))
    }
  }

  def workerSlots(): WorkerSlotsUIData = {
    val kClass = classOf[WorkerSlotsUIData]
    try {
      store.read(kClass, kClass.getName)
    } catch {
      case _: NoSuchElementException => WorkerSlotsUIData(0L, Map.empty, Map.empty)
    }
  }

  def activeWorkerSlots(): Map[String, Int] = {
    val kClass = classOf[ActiveWorkerSlotsUIData]
    try {
      store.read(kClass, kClass.getName).workerSlots
    } catch {
      case _: NoSuchElementException => Map.empty
    }
  }

  // None means reporting was unavailable; an empty record means no revives occurred.
  def workerRevives(): Option[WorkerRevivesUIData] = {
    val kClass = classOf[WorkerRevivesUIData]
    try {
      Some(store.read(kClass, kClass.getName))
    } catch {
      case _: NoSuchElementException => None
    }
  }

  def health(): Option[CelebornHealthUIData] = {
    val kClass = classOf[CelebornHealthUIData]
    try {
      Some(store.read(kClass, kClass.getName))
    } catch {
      case _: NoSuchElementException => None
    }
  }

  def effectiveConf(): Option[CelebornEffectiveConfUIData] = {
    val kClass = classOf[CelebornEffectiveConfUIData]
    try {
      Some(store.read(kClass, kClass.getName))
    } catch {
      case _: NoSuchElementException => None
    }
  }

  def shuffleWriteTimingTotals(): Option[ShuffleWriteTimingTotals] = {
    val kClass = classOf[ShuffleWriteTimingTotalsUIData]
    try {
      Some(store.read(kClass, kClass.getName).totals)
    } catch {
      case _: NoSuchElementException => None
    }
  }

  def shuffleReadTimingTotals(): Option[ShuffleReadTimingTotals] = {
    val kClass = classOf[ShuffleReadTimingTotalsUIData]
    try {
      Some(store.read(kClass, kClass.getName).totals)
    } catch {
      case _: NoSuchElementException => None
    }
  }

  def shufflePerfMeta(): Option[ShufflePerfMetaUIData] = {
    val kClass = classOf[ShufflePerfMetaUIData]
    try {
      Some(store.read(kClass, kClass.getName))
    } catch {
      case _: NoSuchElementException => None
    }
  }

  def shufflePerfWrites(): Map[Int, ShufflePerfWriteUIData] = {
    Utils.tryWithResource(store.view(classOf[ShufflePerfWriteUIData]).closeableIterator()) {
      iter => iter.asScala.map(s => s.shuffleId -> s).toMap
    }
  }

  def shufflePerfReads(): Map[Int, ShufflePerfReadUIData] = {
    Utils.tryWithResource(store.view(classOf[ShufflePerfReadUIData]).closeableIterator()) {
      iter => iter.asScala.map(s => s.shuffleId -> s).toMap
    }
  }

  def workerPushCosts(): Seq[WorkerPushCostUIData] = {
    Utils.tryWithResource(store.view(classOf[WorkerPushCostUIData]).closeableIterator()) {
      iter => iter.asScala.toList
    }
  }

  def workerFetchCosts(): Seq[WorkerFetchCostUIData] = {
    Utils.tryWithResource(store.view(classOf[WorkerFetchCostUIData]).closeableIterator()) {
      iter => iter.asScala.toList
    }
  }

  def extensionEnabled(): Boolean = {
    val kClass = classOf[CelebornExtensionEnabledUIData]
    try {
      store.read(kClass, kClass.getName)
      true
    } catch {
      case _: NoSuchElementException => false
    }
  }
}
