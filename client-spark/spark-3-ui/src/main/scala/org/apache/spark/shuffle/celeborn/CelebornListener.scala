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

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._
import scala.collection.mutable

import org.apache.spark.SparkConf
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.Status.MAX_RETAINED_STAGES
import org.apache.spark.scheduler._
import org.apache.spark.shuffle.celeborn.ui.SparkUiCompat
import org.apache.spark.util.Utils
import org.apache.spark.util.kvstore.{KVIndex, KVStore}

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus
import org.apache.celeborn.client.listener.ShuffleMappingReason

/**
 * Collects Celeborn shuffle metrics into the Spark KVStore for live UI and
 * HistoryServer replay.
 *
 * When `requirePluginOptIn` is true (History Server replay), collection stays
 * disabled until the application opted in via its recorded `spark.plugins` or
 * `spark.plugins.defaultList`, or until a [[CelebornBuildInfoEvent]] is
 * replayed, and an enable marker is persisted so `setupUI` can decide whether
 * to attach the Celeborn tab.
 */
private[celeborn] class CelebornListener(
    val kvstore: KVStore,
    val conf: SparkConf,
    requirePluginOptIn: Boolean = false)
  extends SparkListener with Logging {

  @volatile private var pluginEnabled = !requirePluginOptIn

  private val totalWriteBytes = new AtomicLong(0L)
  private val totalWriteTimeNs = new AtomicLong(0L)
  private val totalReadBytes = new AtomicLong(0L)
  private val totalFetchWaitTimeMs = new AtomicLong(0L)
  private val totalTaskDurationMs = new AtomicLong(0L)
  private val totalShuffleTaskDurationMs = new AtomicLong(0L)
  // Total bytes pushed before compression, for the compression ratio.
  private val totalUncompressedWriteBytes = new AtomicLong(0L)
  // Total bytes pushed after compression, from the same MapperEnd reports, so the
  // compression ratio uses a single attempt set.
  private val totalCompressedWriteBytes = new AtomicLong(0L)

  private val lastUpdateTimestamp = new AtomicLong(-1L)
  private val updateIntervalMillis = 5000L

  // Bound the retained shuffles like Spark bounds its retained stages.
  private val retainedShuffles = conf.get(MAX_RETAINED_STAGES)
  // Only accessed from the listener bus thread (or after replay finishes).
  private var assignedShuffles = 0L
  private var lastObservedStageOrder = 0L
  private var commitSequence = 0L
  private var writeStatSequence = 0L
  private var reviveSequence = 0L
  private var perfSequence = 0L
  private val workerShuffles = mutable.HashMap[String, Int]()
  private val workerSlots = mutable.HashMap[String, Int]()
  // worker -> revive cause -> revived partitions.
  private val workerRevives = mutable.HashMap[String, mutable.HashMap[String, Int]]()
  private val unreferencedRegistrations = mutable.LinkedHashSet.empty[Int]
  private val unreferencedShuffleStatuses = mutable.LinkedHashSet.empty[(Int, Int)]

  // Distinct Spark shuffle IDs observed falling back to Spark (bounded).
  private val fallbackShuffleIds = mutable.LinkedHashSet.empty[Int]
  private val maxFallbackIdsTracked = math.max(retainedShuffles.toLong * 10L, 10000L).toInt

  // Legacy per-mapper metrics events (event logs written before batched write stats).
  private val legacyShuffleWriteTotals = mutable.HashMap.empty[Int, (Long, Long, Long)]
  private val physicalToAppShuffleCache = mutable.HashMap.empty[Int, Int]
  private val maxPhysicalCacheSize = math.max(retainedShuffles.toLong * 4L, 20000L).toInt

  // Active slot reservations by physical shuffle id, to maintain ActiveWorkerSlotsUIData.
  private val activeShuffleWorkerSlots = mutable.LinkedHashMap.empty[Int, Map[String, Int]]
  private val activeSlotsByWorker = mutable.HashMap.empty[String, Int]

  private val relatedSparkPropertyKeys = Set(
    "spark.shuffle.manager",
    "spark.shuffle.service.enabled",
    "spark.serializer",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.localShuffleReader.enabled",
    "spark.plugins",
    "spark.plugins.defaultList")

  def register(sc: org.apache.spark.SparkContext): Unit = {
    sc.addSparkListener(this)
    logInfo("CelebornListener registered successfully")
  }

  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
    if (!pluginEnabled) {
      return
    }
    Option(taskEnd.taskMetrics).foreach { metrics =>
      // Count every attempt regardless of its end reason, like AppStatusListener.
      val writeBytes = metrics.shuffleWriteMetrics.bytesWritten
      val writeTimeNs = metrics.shuffleWriteMetrics.writeTime
      val readBytes = metrics.shuffleReadMetrics.totalBytesRead
      val fetchWaitMs = metrics.shuffleReadMetrics.fetchWaitTime
      val durationMs = taskEnd.taskInfo.duration
      totalWriteBytes.addAndGet(writeBytes)
      totalWriteTimeNs.addAndGet(writeTimeNs)
      totalReadBytes.addAndGet(readBytes)
      totalFetchWaitTimeMs.addAndGet(fetchWaitMs)
      totalTaskDurationMs.addAndGet(durationMs)
      if (writeBytes != 0L || readBytes != 0L || writeTimeNs != 0L || fetchWaitMs != 0L) {
        totalShuffleTaskDurationMs.addAndGet(durationMs)
      }
    }
    mayUpdate()
  }

  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case e: CelebornBuildInfoEvent =>
      // Receiving the event also proves the application loaded the plugin.
      val baseInfo = Seq(
        "Version" -> e.version,
        "Commit Id" -> e.commitId,
        "Revision" -> e.revision)
      val extraInfo =
        e.builtSparkVersion.toSeq.map(v => "Built Spark Version" -> v) ++
          e.shuffleManagerClass.toSeq.map(c => "Shuffle Manager" -> c)
      kvstore.write(new CelebornBuildInfoUIData(baseInfo ++ extraInfo))
      if (!pluginEnabled) {
        pluginEnabled = true
        kvstore.write(new CelebornExtensionEnabledUIData())
      }
    case e: CelebornMapperMetricsEvent =>
      // Legacy event format retained for replaying logs written by older clients.
      if (pluginEnabled) {
        totalUncompressedWriteBytes.addAndGet(e.getUncompressedBytesWritten)
        totalCompressedWriteBytes.addAndGet(e.getCompressedBytesWritten)
        onLegacyShuffleMapperMetric(
          e.getShuffleId,
          e.getUncompressedBytesWritten,
          e.getCompressedBytesWritten)
        mayUpdate()
      }
    case e: CelebornShuffleWriteStatsBatchEvent if pluginEnabled =>
      e.items.foreach { item =>
        val appId =
          if (item.appShuffleId == Int.MinValue) appShuffleIdForPhysical(item.shuffleId)
          else item.appShuffleId
        upsertWriteStats(
          item.shuffleId,
          appId,
          item.uncompressedBytes,
          item.compressedBytes,
          item.reportedMappers)
      }
      if (e.items.nonEmpty) {
        trimShuffles(
          classOf[ShuffleWriteStatsUIData],
          ShuffleWriteStatsUIData.UPDATE_ORDER)(_.id)
      }
    case e: CelebornRegisteredShuffleEvent if pluginEnabled =>
      writeRegistration(e)
      if (e.fallback) {
        fallbackShuffleIds.synchronized {
          fallbackShuffleIds.add(e.appShuffleId)
          while (fallbackShuffleIds.size > maxFallbackIdsTracked) {
            fallbackShuffleIds.remove(fallbackShuffleIds.head)
          }
        }
        mayUpdate()
      }
      if (!hasRegistrationReference(e.appShuffleId)) {
        unreferencedRegistrations.add(e.appShuffleId)
        if (unreferencedRegistrations.size > retainedShuffles) {
          val oldest = unreferencedRegistrations.head
          unreferencedRegistrations.remove(oldest)
          deleteRegistration(oldest)
        }
      }
    case e: CelebornShuffleStageEvent if pluginEnabled =>
      onShuffleStage(e)
    case e: CelebornShuffleFetchStatusEvent if pluginEnabled =>
      updateShuffleFetchStatus(
        e.appShuffleId,
        e.shuffleId,
        e.status,
        e.fromReducerResponse,
        e.reason)
      if (e.status == FetchStatus.UNAVAILABLE) {
        releaseActiveSlots(e.shuffleId)
      }
    case e: CelebornShuffleInvalidatedEvent if pluginEnabled =>
      updateShuffleFetchStatus(e.appShuffleId, e.shuffleId, FetchStatus.UNAVAILABLE)
      releaseActiveSlots(e.shuffleId)
    case e: CelebornShuffleAssignmentEvent if pluginEnabled => onShuffleAssignment(e)
    case e: CelebornShuffleCommitEvent if pluginEnabled =>
      commitSequence += 1
      kvstore.write(ShuffleCommitUIData(
        e.shuffleId,
        e.commitFilesTimeMs,
        e.dataLost,
        e.files,
        e.bytes,
        e.minEpoch,
        e.maxEpoch,
        commitSequence,
        e.appShuffleId,
        e.primaryFiles,
        e.replicaFiles,
        e.failedPrimaryFiles,
        e.failedReplicaFiles,
        e.commitRetryTimes,
        e.failedWorkers,
        e.partitionSizeThresholdBytes,
        e.storageTypeCounts))
      trimShuffles(classOf[ShuffleCommitUIData], ShuffleCommitUIData.COMPLETION_ORDER)(_.id)
    // Persists an empty record, which tells no revives apart from unreported revives.
    case _: CelebornPartitionReviveReportingEvent if pluginEnabled =>
      onPartitionRevive(Map.empty)
    case e: CelebornPartitionReviveEvent if pluginEnabled =>
      onPartitionRevive(e.workerRevives)
      recordShuffleRevive(e.shuffleId, e.appShuffleId, e.workerRevives)
    case e: CelebornHealthSnapshotEvent if pluginEnabled =>
      kvstore.write(CelebornHealthUIData(
        e.timestampMs,
        e.lastSuccessHeartbeatMs,
        e.heartbeatStatus,
        e.quotaAvailable,
        e.quotaReason,
        e.allocatedWorkerCount,
        e.excludedWorkerCount,
        e.shuttingWorkerCount,
        e.registeredShufflesOnMaster,
        e.excludedWorkerReasons,
        e.excludedWorkerTimestampsMs,
        e.shuttingWorkers,
        e.fallbackTotals,
        e.heartbeatIntervalMs))
    case e: CelebornEffectiveConfEvent if pluginEnabled =>
      kvstore.write(CelebornEffectiveConfUIData(e.info, e.defaults))
    case e: CelebornShufflePerfBatchEvent if pluginEnabled =>
      onShufflePerfBatch(e)
    case _ =>
  }

  override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = {
    // Flush per-job so that tasks finishing within the throttle interval of the
    // previous flush are not lost when the application stays alive but idle.
    mayUpdate(force = true)
  }

  override def onEnvironmentUpdate(environmentUpdate: SparkListenerEnvironmentUpdate): Unit = {
    val sparkProps = environmentUpdate.environmentDetails
      .getOrElse("Spark Properties", Seq.empty)
    if (!pluginEnabled) {
      val pluginClass = classOf[CelebornPlugin].getName
      // Spark loads plugins from both keys: `spark.plugins.defaultList` allows a
      // default plugin list in the config file that `spark.plugins` does not overwrite.
      // Keep in sync with SparkUtils.isCelebornPluginEnabled in the spark-3 module.
      val optedIn = sparkProps.exists { case (k, v) =>
        (k == "spark.plugins" || k == "spark.plugins.defaultList") &&
          v.split(",").exists(_.trim == pluginClass)
      }
      if (optedIn) {
        pluginEnabled = true
        kvstore.write(new CelebornExtensionEnabledUIData())
      } else {
        return
      }
    }
    val celebornProps = SparkUiCompat.redactProperties(
      conf,
      sparkProps.filter { case (k, _) =>
        k.startsWith("spark.celeborn.") || relatedSparkPropertyKeys.contains(k)
      }).sortBy(_._1)
    if (celebornProps.nonEmpty) {
      kvstore.write(new CelebornPropertiesUIData(celebornProps.toList))
    }
  }

  private def onShuffleAssignment(event: CelebornShuffleAssignmentEvent): Unit = {
    val slots = event.workerSlots.values
    val assignmentClass = classOf[ShuffleAssignmentUIData]
    val previous = shuffleAssignment(event.shuffleId)
    kvstore.write(ShuffleAssignmentUIData(
      event.shuffleId,
      event.appShuffleId,
      event.workerSlots.size,
      slots.sum,
      if (slots.isEmpty) 0 else slots.min,
      if (slots.isEmpty) 0 else slots.max))
    unreferencedRegistrations.remove(event.appShuffleId)
    unreferencedShuffleStatuses.remove((event.appShuffleId, event.shuffleId))
    val replaced = previous.filter(_.appShuffleId != event.appShuffleId)
    (replaced.toList ++ trimShuffles(assignmentClass)(_.id)).foreach { a =>
      removeUnreferencedShuffleStatus(a.appShuffleId, a.shuffleId)
      removeUnreferencedRegistration(a.appShuffleId)
    }

    assignedShuffles += 1
    event.workerSlots.foreach { case (worker, numSlots) =>
      workerShuffles(worker) = workerShuffles.getOrElse(worker, 0) + 1
      workerSlots(worker) = workerSlots.getOrElse(worker, 0) + numSlots
    }
    kvstore.write(WorkerSlotsUIData(assignedShuffles, workerShuffles.toMap, workerSlots.toMap))
    updateActiveSlotsOnAssignment(event)
  }

  private def updateActiveSlotsOnAssignment(event: CelebornShuffleAssignmentEvent): Unit = {
    activeShuffleWorkerSlots.remove(event.shuffleId).foreach { oldSlots =>
      adjustActiveSlotsByWorker(oldSlots, -1)
    }
    if (event.workerSlots.nonEmpty) {
      activeShuffleWorkerSlots.put(event.shuffleId, event.workerSlots)
      adjustActiveSlotsByWorker(event.workerSlots, 1)
      while (activeShuffleWorkerSlots.size > maxPhysicalCacheSize) {
        val oldestKey = activeShuffleWorkerSlots.head._1
        activeShuffleWorkerSlots.remove(oldestKey).foreach { oldSlots =>
          adjustActiveSlotsByWorker(oldSlots, -1)
        }
      }
    }
    kvstore.write(ActiveWorkerSlotsUIData(activeSlotsByWorker.toMap))
  }

  private def releaseActiveSlots(physicalShuffleId: Int): Unit = {
    activeShuffleWorkerSlots.remove(physicalShuffleId).foreach { slots =>
      adjustActiveSlotsByWorker(slots, -1)
      kvstore.write(ActiveWorkerSlotsUIData(activeSlotsByWorker.toMap))
    }
  }

  private def adjustActiveSlotsByWorker(slots: Map[String, Int], sign: Int): Unit = {
    slots.foreach { case (worker, numSlots) =>
      val current = activeSlotsByWorker.getOrElse(worker, 0)
      val next = math.max(0, current + sign * numSlots)
      if (next == 0) activeSlotsByWorker.remove(worker)
      else activeSlotsByWorker.put(worker, next)
    }
  }

  // Written right away like shuffle assignments, since a revive can arrive after the last
  // throttled flush of an application that then stays idle.
  private def onPartitionRevive(revives: Map[String, Map[String, Int]]): Unit = {
    revives.foreach { case (worker, causes) =>
      val totals = workerRevives.getOrElseUpdate(worker, mutable.HashMap[String, Int]())
      causes.foreach { case (cause, n) => totals(cause) = totals.getOrElse(cause, 0) + n }
    }
    kvstore.write(WorkerRevivesUIData(workerRevives.map { case (worker, causes) =>
      worker -> causes.toMap
    }.toMap))
  }

  private def recordShuffleRevive(
      shuffleId: Int,
      appShuffleId: Int,
      revives: Map[String, Map[String, Int]]): Unit = {
    val total = revives.values.flatMap(_.values).sum
    if (total <= 0L) return
    val soft = revives.values.map(_.getOrElse("SOFT_SPLIT", 0)).sum
    val hard = revives.values.map(_.getOrElse("HARD_SPLIT", 0)).sum
    val previous = readRowByKey(classOf[ShuffleReviveUIData], shuffleId)
    val mergedWorkers = mergeReviveMaps(
      previous.map(_.workerRevives).getOrElse(Map.empty),
      revives)
    reviveSequence += 1L
    kvstore.write(ShuffleReviveUIData(
      shuffleId,
      appShuffleId,
      previous.map(_.totalRevives).getOrElse(0L) + total.toLong,
      previous.map(_.softSplits).getOrElse(0L) + soft.toLong,
      previous.map(_.hardSplits).getOrElse(0L) + hard.toLong,
      previous.map(_.otherFailures).getOrElse(0L) + (total - soft - hard).toLong,
      mergedWorkers,
      reviveSequence))
    trimShuffles(classOf[ShuffleReviveUIData], ShuffleReviveUIData.REVIVE_ORDER)(_.id)
  }

  private def mergeReviveMaps(
      a: Map[String, Map[String, Int]],
      b: Map[String, Map[String, Int]]): Map[String, Map[String, Int]] = {
    (a.keySet ++ b.keySet).map { worker =>
      val left = a.getOrElse(worker, Map.empty)
      val right = b.getOrElse(worker, Map.empty)
      val mergedCauses = (left.keySet ++ right.keySet).map { cause =>
        cause -> (left.getOrElse(cause, 0) + right.getOrElse(cause, 0))
      }.toMap
      worker -> mergedCauses
    }.toMap
  }

  private def onLegacyShuffleMapperMetric(shuffleId: Int, uBytes: Long, cBytes: Long): Unit = {
    val next = legacyShuffleWriteTotals.get(shuffleId) match {
      case Some((u, c, n)) => (u + uBytes, c + cBytes, n + 1L)
      case None => (uBytes, cBytes, 1L)
    }
    legacyShuffleWriteTotals.put(shuffleId, next)
    upsertWriteStats(shuffleId, appShuffleIdForPhysical(shuffleId), next._1, next._2, next._3)
    trimShuffles(classOf[ShuffleWriteStatsUIData], ShuffleWriteStatsUIData.UPDATE_ORDER)(_.id)
  }

  private def upsertWriteStats(
      shuffleId: Int,
      appShuffleId: Int,
      uBytes: Long,
      cBytes: Long,
      mappers: Long): Unit = {
    writeStatSequence += 1L
    kvstore.write(ShuffleWriteStatsUIData(
      shuffleId,
      appShuffleId,
      uBytes,
      cBytes,
      mappers,
      writeStatSequence))
  }

  private def appShuffleIdForPhysical(physicalShuffleId: Int): Int = {
    if (physicalToAppShuffleCache.size > maxPhysicalCacheSize) {
      physicalToAppShuffleCache.clear()
    }
    physicalToAppShuffleCache.getOrElseUpdate(
      physicalShuffleId, {
        shuffleAssignment(physicalShuffleId).map(_.appShuffleId).getOrElse {
          val rows = kvstore.view(classOf[ShuffleStageUIData])
            .index(ShuffleStageUIData.PHYSICAL_SHUFFLE_ID)
            .first(physicalShuffleId).last(physicalShuffleId).max(1L)
          val found = Utils.tryWithResource(rows.closeableIterator()) { iter =>
            if (iter.hasNext) Some(iter.next().appShuffleId) else None
          }
          found.getOrElse(physicalShuffleId)
        }
      })
  }

  private def writeRegistration(e: CelebornRegisteredShuffleEvent): Unit = {
    kvstore.write(RegisteredShuffleUIData(
      e.appShuffleId,
      e.mappers,
      e.partitions,
      e.fallback,
      e.stageRerun))
    if (!e.fallback && !e.stageRerun) {
      unreferencedShuffleStatuses.remove((e.appShuffleId, e.appShuffleId))
    }
  }

  private def onShuffleStage(event: CelebornShuffleStageEvent): Unit = {
    // A physical mapping may have already created the row before the producer event.
    event.registration.filter(_.appShuffleId == event.appShuffleId).foreach(writeRegistration)
    val row = ShuffleStageUIData(event.appShuffleId, event.stageId, event.attempt, event.shuffleId)
    val rowClass = classOf[ShuffleStageUIData]
    if (row.shuffleId.isDefined || !hasShuffleStage(row)) {
      unreferencedRegistrations.remove(row.appShuffleId)
      lastObservedStageOrder += 1L
      kvstore.write(row.copy(observedOrder = lastObservedStageOrder))
      row.shuffleId.foreach { shuffleId =>
        kvstore.delete(rowClass, row.copy(shuffleId = None).id)
        unreferencedShuffleStatuses.remove((row.appShuffleId, shuffleId))
        event.fetchStatus.orElse(event.available.map(ShuffleStageUIData.legacyFetchStatus))
          .foreach(status => updateShuffleFetchStatus(row.appShuffleId, shuffleId, status))
      }
      trimShuffles(rowClass, ShuffleStageUIData.OBSERVED_ORDER)(_.id).foreach { row =>
        removeUnreferencedRegistration(row.appShuffleId)
        row.shuffleId.foreach(shuffleId =>
          removeUnreferencedShuffleStatus(row.appShuffleId, shuffleId))
      }
    }
  }

  private def hasShuffleStage(row: ShuffleStageUIData): Boolean = {
    val existing = kvstore.view(classOf[ShuffleStageUIData])
      .first(row.id).last(row.copy(shuffleId = Some(Int.MaxValue)).id).max(1L)
    Utils.tryWithResource(existing.closeableIterator())(_.hasNext)
  }

  private def updateShuffleFetchStatus(
      appShuffleId: Int,
      shuffleId: Int,
      status: FetchStatus,
      fromReducerResponse: Boolean = false,
      reason: String = ""): Unit = {
    val previous =
      readRowByKey(classOf[ShuffleFetchStatusUIData], Array(appShuffleId, shuffleId))
    val isNormalRetire = status == FetchStatus.UNAVAILABLE &&
      reason == ShuffleMappingReason.NORMAL_UNREGISTER
    val isRerunReplace = status == FetchStatus.UNAVAILABLE &&
      reason == ShuffleMappingReason.STAGE_RERUN_REPLACE

    val candidate: ShuffleFetchStatusUIData =
      if (isNormalRetire || isRerunReplace) {
        previous match {
          case Some(old) =>
            // Retiring a mapping is a normal lifecycle step: keep failure/data-loss status visible.
            val nextReason =
              if (old.status == FetchStatus.SHUFFLE_DATA_LOST) old.reason
              else if (isRerunReplace && old.status == FetchStatus.UNAVAILABLE &&
                old.reason == ShuffleMappingReason.FETCH_FAILURE) old.reason
              else reason
            old.copy(retired = true, reason = nextReason)
          case None =>
            val baseStatus = if (isRerunReplace) FetchStatus.UNAVAILABLE else FetchStatus.AVAILABLE
            ShuffleFetchStatusUIData(
              appShuffleId,
              shuffleId,
              baseStatus,
              fromReducerResponse,
              reason,
              true)
        }
      } else {
        previous match {
          case Some(old) =>
            val readReportedLoss =
              old.status == FetchStatus.SHUFFLE_DATA_LOST && old.fromReducerResponse
            val advance = status match {
              case FetchStatus.PENDING => false
              case FetchStatus.AVAILABLE =>
                old.status == FetchStatus.PENDING || (readReportedLoss && fromReducerResponse)
              case FetchStatus.SHUFFLE_DATA_LOST =>
                old.status == FetchStatus.PENDING || old.status == FetchStatus.AVAILABLE ||
                  (readReportedLoss && !fromReducerResponse)
              case FetchStatus.UNAVAILABLE => old.status != FetchStatus.UNAVAILABLE
            }
            if (advance) {
              ShuffleFetchStatusUIData(
                appShuffleId,
                shuffleId,
                status,
                fromReducerResponse,
                if (reason.nonEmpty) reason else old.reason,
                old.retired)
            } else {
              old
            }
          case None =>
            ShuffleFetchStatusUIData(
              appShuffleId,
              shuffleId,
              status,
              fromReducerResponse,
              reason,
              false)
        }
      }

    val changed = !previous.contains(candidate)
    if (changed) {
      kvstore.write(candidate)
    }
    // Status events can arrive before their stage or assignment events.
    if (previous.isEmpty && !hasShuffleReference(appShuffleId, shuffleId)) {
      unreferencedShuffleStatuses.add((appShuffleId, shuffleId))
      if (unreferencedShuffleStatuses.size > retainedShuffles) {
        val oldest = unreferencedShuffleStatuses.head
        unreferencedShuffleStatuses.remove(oldest)
        kvstore.delete(classOf[ShuffleFetchStatusUIData], Array(oldest._1, oldest._2))
      }
    }
  }

  private def readRowByKey[T](cls: Class[T], key: Any): Option[T] = {
    try {
      Some(kvstore.read(cls, key))
    } catch {
      case _: NoSuchElementException => None
    }
  }

  private def shuffleAssignment(shuffleId: Int): Option[ShuffleAssignmentUIData] = {
    try {
      Some(kvstore.read(classOf[ShuffleAssignmentUIData], shuffleId))
    } catch {
      case _: NoSuchElementException => None
    }
  }

  private def hasRegistrationReference(appShuffleId: Int): Boolean = {
    def references[T](rowClass: Class[T]): Boolean = {
      val rows = kvstore.view(rowClass).index("appShuffleId")
        .first(appShuffleId).last(appShuffleId).max(1L)
      Utils.tryWithResource(rows.closeableIterator())(_.hasNext)
    }
    references(classOf[ShuffleStageUIData]) || references(classOf[ShuffleAssignmentUIData])
  }

  private def removeUnreferencedRegistration(appShuffleId: Int): Unit = {
    if (!hasRegistrationReference(appShuffleId)) {
      deleteRegistration(appShuffleId)
    }
  }

  private def deleteRegistration(appShuffleId: Int): Unit = {
    val direct = hasDirectRegistration(appShuffleId)
    kvstore.delete(classOf[RegisteredShuffleUIData], appShuffleId)
    if (direct) {
      removeUnreferencedShuffleStatus(appShuffleId, appShuffleId)
    }
  }

  private def hasDirectRegistration(appShuffleId: Int): Boolean = {
    try {
      val registration = kvstore.read(classOf[RegisteredShuffleUIData], appShuffleId)
      !registration.fallback && !registration.stageRerun
    } catch {
      case _: NoSuchElementException => false
    }
  }

  private def hasShuffleReference(appShuffleId: Int, shuffleId: Int): Boolean = {
    (appShuffleId == shuffleId && hasDirectRegistration(appShuffleId)) ||
    shuffleAssignment(shuffleId).exists(_.appShuffleId == appShuffleId) || {
      val stages = kvstore.view(classOf[ShuffleStageUIData])
        .index(ShuffleStageUIData.PHYSICAL_SHUFFLE_ID)
        .first(shuffleId).last(shuffleId)
      Utils.tryWithResource(stages.closeableIterator()) { iter =>
        iter.asScala.exists(_.appShuffleId == appShuffleId)
      }
    }
  }

  private def removeUnreferencedShuffleStatus(appShuffleId: Int, shuffleId: Int): Unit = {
    if (!hasShuffleReference(appShuffleId, shuffleId)) {
      kvstore.delete(classOf[ShuffleFetchStatusUIData], Array(appShuffleId, shuffleId))
    }
  }

  private def onShufflePerfBatch(e: CelebornShufflePerfBatchEvent): Unit = {
    try {
      kvstore.write(ShufflePerfMetaUIData(e.collectionEnabled))
      if (!e.collectionEnabled) return
      // Totals are cumulative snapshots and are never evicted by per-shuffle row retention.
      kvstore.write(ShuffleWriteTimingTotalsUIData(e.writeTotals))
      kvstore.write(ShuffleReadTimingTotalsUIData(e.readTotals))
      e.writeItems.foreach { item =>
        perfSequence += 1L
        val appShuffleId =
          if (item.appShuffleId == Int.MinValue) appShuffleIdForPhysical(item.shuffleId)
          else item.appShuffleId
        kvstore.write(ShufflePerfWriteUIData(
          item.shuffleId,
          appShuffleId,
          item.totals,
          perfSequence))
      }
      e.readItems.foreach { item =>
        perfSequence += 1L
        kvstore.write(ShufflePerfReadUIData(
          item.shuffleId,
          item.appShuffleId,
          item.readBytes,
          item.chunkCount,
          item.chunkWaitTimeNs,
          item.decompressTimeNs,
          item.copyTimeNs,
          perfSequence))
      }
      e.pushWorkers.foreach { w =>
        kvstore.write(WorkerPushCostUIData(
          w.workerId,
          w.pushCount,
          w.pushBytes,
          w.totalPushRttNs,
          w.failureCount,
          w.lastFailureReason,
          w.primaryCongestedCount,
          w.replicaCongestedCount))
      }
      e.fetchWorkers.foreach { w =>
        kvstore.write(WorkerFetchCostUIData(
          w.workerId,
          w.chunkCount,
          w.fetchBytes,
          w.totalRttNs,
          w.maxRttNs))
      }
      if (e.writeItems.nonEmpty) {
        trimShuffles(
          classOf[ShufflePerfWriteUIData],
          ShufflePerfWriteUIData.UPDATE_ORDER)(_.id)
      }
      if (e.readItems.nonEmpty) {
        trimShuffles(
          classOf[ShufflePerfReadUIData],
          ShufflePerfReadUIData.UPDATE_ORDER)(_.id)
      }
    } catch {
      case e: Exception =>
        logWarning("Failed to write Celeborn shuffle perf snapshot to KVStore", e)
    }
  }

  private def trimShuffles[T](
      uiDataClass: Class[T],
      index: String = KVIndex.NATURAL_INDEX_NAME)(key: T => Any): List[T] = {
    val excess = kvstore.count(uiDataClass) - retainedShuffles
    if (excess <= 0) {
      Nil
    } else {
      val dropped = Utils.tryWithResource(
        kvstore.view(uiDataClass).index(index).max(excess).closeableIterator())(_.asScala.toList)
      dropped.foreach(row => kvstore.delete(uiDataClass, key(row)))
      dropped
    }
  }

  override def onApplicationEnd(applicationEnd: SparkListenerApplicationEnd): Unit = {
    mayUpdate(force = true)
    logInfo("CelebornListener: application ended, final flush completed")
  }

  /** Flushes the current aggregations immediately, bypassing the throttle. */
  def flush(): Unit = {
    lastUpdateTimestamp.set(System.currentTimeMillis())
    flushAggregations()
  }

  private def mayUpdate(force: Boolean = false): Unit = {
    val now = System.currentTimeMillis()
    val last = lastUpdateTimestamp.get()
    if (!force && (last != -1L && (now - last) < updateIntervalMillis)) {
      return
    }
    if (lastUpdateTimestamp.compareAndSet(last, now) || force) {
      flushAggregations()
    }
  }

  private def flushAggregations(): Unit = {
    if (!pluginEnabled) {
      return
    }
    try {
      val fallbackCount = fallbackShuffleIds.synchronized(fallbackShuffleIds.size.toLong)
      kvstore.write(AggregatedTaskInfoUIData(
        totalWriteBytes.get(),
        TimeUnit.NANOSECONDS.toMillis(totalWriteTimeNs.get()),
        totalReadBytes.get(),
        totalFetchWaitTimeMs.get(),
        totalTaskDurationMs.get(),
        totalUncompressedWriteBytes.get(),
        totalCompressedWriteBytes.get(),
        totalShuffleTaskDurationMs.get(),
        fallbackCount))
    } catch {
      case e: Exception =>
        logWarning("Failed to flush CelebornListener aggregations", e)
    }
  }
}
