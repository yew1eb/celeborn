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

import java.lang.{Long => JLong}
import java.lang.ref.WeakReference
import java.util
import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}
import java.util.function.Consumer

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

import org.apache.spark.{ShuffleDependency, SparkContext, SparkEnv}
import org.apache.spark.api.plugin.{DriverPlugin, PluginContext, SparkPlugin}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.Status.MAX_RETAINED_STAGES
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobEnd, SparkListenerStageSubmitted}
import org.apache.spark.shuffle.celeborn.ui.CelebornUITab
import org.apache.spark.shuffle.celeborn.ui.SparkUiCompat

import org.apache.celeborn.client.listener.{ApplicationHealthListener, ApplicationHealthSnapshot, MapperEndCallback, ReadMetricsListener, ShuffleCommitDetail, ShuffleCommitListener, ShuffleMappingListener, ShuffleReadMetricsBatch}
import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus
import org.apache.celeborn.common.internal.config.ConfigEntry
import org.apache.celeborn.common.protocol.message.ControlMessages.MapperMetrics

/**
 * SparkPlugin entry point for the Celeborn UI extension.
 *
 * Configure via:
 * {{{
 *   spark.plugins=org.apache.spark.shuffle.celeborn.CelebornPlugin
 * }}}
 */
class CelebornPlugin extends SparkPlugin {

  override def driverPlugin(): DriverPlugin = new CelebornDriverPlugin()

  override def executorPlugin(): org.apache.spark.api.plugin.ExecutorPlugin = null
}

private class ShuffleWriteAccumulator {
  val uncompressedBytes = new AtomicLong(0L)
  val compressedBytes = new AtomicLong(0L)
  val reportedMappers = new AtomicLong(0L)
  val dirty = new AtomicBoolean(false)
  val lastUpdatedMs = new AtomicLong(System.currentTimeMillis())
}

// Mutable accumulators below are guarded by CelebornDriverPlugin.perfLock.
private class WritePerfAccum {
  var serializeTimeNs = 0L
  var copyTimeNs = 0L
  var queueWaitTimeNs = 0L
  var compressTimeNs = 0L
  var queueStallTimeNs = 0L
  var inflightWaitTimeNs = 0L
  var drainWaitTimeNs = 0L
  var slowPushCount = 0L
  var maxPushRttNs = 0L
  var lastUpdatedMs = System.currentTimeMillis()
}

private class ReadTimingPerfAccum {
  var chunkWaitTimeNs = 0L
  var decompressTimeNs = 0L
  var copyTimeNs = 0L
  var retryCount = 0L
  var retryWaitTimeNs = 0L
  var peerSwitchCount = 0L
  var excludeAttemptCount = 0L
  var slowChunkCount = 0L
  var maxChunkRttNs = 0L
}

private class ShuffleReadPerfAccum(var appShuffleId: Int) extends ReadTimingPerfAccum {
  var readBytes = 0L
  var chunkCount = 0L
  var lastUpdatedMs = System.currentTimeMillis()
}

private class WorkerPushPerfAccum {
  var pushCount = 0L
  var pushBytes = 0L
  var totalPushRttNs = 0L
  var failureCount = 0L
  var lastFailureReason = ""
  var primaryCongestedCount = 0L
  var replicaCongestedCount = 0L
}

private class WorkerFetchPerfAccum {
  var chunkCount = 0L
  var fetchBytes = 0L
  var totalRttNs = 0L
  var maxRttNs = 0L
}

private[celeborn] class CelebornDriverPlugin extends DriverPlugin with Logging {

  private val healthReportIntervalMs = 30000L
  private val writeStatsFlushIntervalMs = 30000L

  private var sc: SparkContext = _
  private var listener: CelebornListener = _
  private val commitPostLock = new Object()
  private val writeStatsExecutorLock = new Object()
  private var writeStatsExecutor: ScheduledExecutorService = _
  private val shuffleWriteAccumulators =
    new util.concurrent.ConcurrentHashMap[Int, ShuffleWriteAccumulator]()
  private val effectiveConfReported = new AtomicBoolean(false)
  private val maxWriteAccumulators = 20000

  private var perfMetricsEnabled = true
  private val perfLock = new Object()
  private var perfDirty = false
  private val globalWritePerfTotals = new WritePerfAccum
  private val globalReadPerfTotals = new ReadTimingPerfAccum
  private val shuffleWritePerf = mutable.HashMap.empty[Int, WritePerfAccum]
  private val shuffleReadPerf = mutable.HashMap.empty[Int, ShuffleReadPerfAccum]
  private val workerPushPerf = mutable.HashMap.empty[String, WorkerPushPerfAccum]
  private val workerFetchPerf = mutable.HashMap.empty[String, WorkerFetchPerfAccum]

  private val healthLock = new Object()
  private val fallbackTotals = mutable.HashMap.empty[String, Long]
  private var lastHealthPostMs = 0L
  private var lastHealthFingerprint: String = _

  override def init(
      sc: SparkContext,
      ctx: PluginContext): util.Map[String, String] = {
    logInfo("Initializing CelebornDriverPlugin...")
    this.sc = sc
    perfMetricsEnabled = SparkUiCompat.celebornConf(sc.conf).clientSparkUIEnabled
    val kvStore = sc.statusStore.store
    listener = new CelebornListener(kvStore, sc.conf)
    listener.register(sc)
    // The event is recorded in the event log and the listener persists it into
    // the KVStore, for the live UI and History Server replay alike.
    sc.listenerBus.post(CelebornBuildInfoEvent(
      version = org.apache.celeborn.ProjectConstants.VERSION,
      commitId = org.apache.celeborn.ProjectConstants.getGitCommitId,
      revision = org.apache.celeborn.ProjectConstants.REVISION,
      builtSparkVersion = builtSparkVersionFromManifest))
    java.util.Collections.emptyMap[String, String]()
  }

  override def registerMetrics(
      appId: String,
      ctx: PluginContext): Unit = {
    sc.ui.foreach { ui =>
      new CelebornUITab(new CelebornStatusStore(ui.store.store), ui)
    }
    // Not in init: Spark 4 initializes the shuffle manager after the driver plugins.
    SparkEnv.get.shuffleManager match {
      case manager: SparkShuffleManager =>
        // Refresh build info with the resolved shuffle manager class once available.
        sc.listenerBus.post(CelebornBuildInfoEvent(
          version = org.apache.celeborn.ProjectConstants.VERSION,
          commitId = org.apache.celeborn.ProjectConstants.getGitCommitId,
          revision = org.apache.celeborn.ProjectConstants.REVISION,
          builtSparkVersion = builtSparkVersionFromManifest,
          shuffleManagerClass = Option(manager.getClass.getName)))
        registerShuffleDetails(manager)
        manager.registerShuffleCommitListener(new ShuffleCommitListener {
          override def onShuffleCommitted(
              shuffleId: Int,
              commitFilesTimeMs: Long,
              files: Long,
              bytes: Long,
              minEpoch: Int,
              maxEpoch: Int,
              dataLost: Boolean): Unit = {
            val detail = new ShuffleCommitDetail(
              shuffleId,
              shuffleId,
              commitFilesTimeMs,
              dataLost,
              files,
              bytes,
              0L,
              0L,
              0L,
              0L,
              minEpoch,
              maxEpoch,
              0L,
              0,
              0L,
              util.Collections.emptyMap[String, JLong]())
            recordCommit(detail, legacyOnly = true)
          }

          override def onShuffleCommitDetail(detail: ShuffleCommitDetail): Unit =
            recordCommit(detail, legacyOnly = false)
        })
        manager.registerShuffleAssignmentListener((shuffleId, appShuffleId, workerSlots) =>
          sc.listenerBus.post(CelebornShuffleAssignmentEvent(
            shuffleId,
            appShuffleId,
            workerSlots.asScala.map { case (worker, slots) => worker -> slots.intValue }.toMap)))
        manager.registerPartitionReviveListener((shuffleId, appShuffleId, workerRevives) =>
          sc.listenerBus.post(CelebornPartitionReviveEvent(
            shuffleId,
            appShuffleId,
            workerRevives.asScala.map { case (worker, causes) =>
              worker -> causes.asScala.map { case (cause, n) => cause.name -> n.intValue }.toMap
            }.toMap)))
        sc.listenerBus.post(CelebornPartitionReviveReportingEvent())

        // Accumulate accepted mapper metrics in memory per physical shuffle; emit throttled
        // cumulative snapshots instead of one SparkListenerEvent per map task.
        manager.registerMapperMetricsListener(new MapperEndCallback {
          override def onMapperEnd(
              shuffleId: Int,
              mapId: Int,
              attemptId: Int,
              metrics: MapperMetrics): Unit = {
            if (metrics != null) {
              val acc = shuffleWriteAccumulators.computeIfAbsent(
                Int.box(shuffleId),
                _ => new ShuffleWriteAccumulator())
              acc.uncompressedBytes.addAndGet(metrics.uncompressedBytesWritten)
              acc.compressedBytes.addAndGet(metrics.compressedBytesWritten)
              acc.reportedMappers.incrementAndGet()
              acc.lastUpdatedMs.set(System.currentTimeMillis())
              acc.dirty.set(true)
              if (perfMetricsEnabled) {
                accumulateWritePerf(shuffleId, metrics)
              }
            }
          }
        })
        if (perfMetricsEnabled) {
          manager.registerShuffleReadMetricsListener(new ReadMetricsListener {
            override def onShuffleReadMetrics(batch: ShuffleReadMetricsBatch): Unit = {
              if (batch != null) accumulateReadPerf(batch)
            }
          })
          // Flush latest cumulative perf snapshot at job end so short jobs still persist it before
          // LiveListenerBus rejects posts during SparkContext shutdown. (Safe for History Server:
          // only the event is replayed there, not this driver plugin.)
          sc.addSparkListener(new SparkListener {
            override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = flushPerfStatsSafely()
          })
        } else {
          // Persist the disabled marker so live UI and History Server replay know it was turned off.
          sc.listenerBus.post(CelebornShufflePerfBatchEvent(
            timestampMs = System.currentTimeMillis(),
            collectionEnabled = false))
        }
        startWriteStatsFlushTask()

        manager.registerApplicationHealthListener(new ApplicationHealthListener {
          override def onApplicationHealth(snapshot: ApplicationHealthSnapshot): Unit =
            reportHealthSnapshot(manager, snapshot)
        })
      case other =>
        logInfo("Shuffle assignments and partition revives are not reported by shuffle manager " +
          s"${Option(other).map(_.getClass.getName).orNull}.")
    }
  }

  override def shutdown(): Unit = {
    writeStatsExecutorLock.synchronized {
      if (writeStatsExecutor != null) {
        writeStatsExecutor.shutdownNow()
        writeStatsExecutor = null
      }
    }
    shuffleWriteAccumulators.clear()
    perfLock.synchronized {
      shuffleWritePerf.clear()
      shuffleReadPerf.clear()
      workerPushPerf.clear()
      workerFetchPerf.clear()
    }
  }

  private def startWriteStatsFlushTask(): Unit = {
    writeStatsExecutorLock.synchronized {
      if (writeStatsExecutor == null) {
        val executor = Executors.newSingleThreadScheduledExecutor { r =>
          val t = new Thread(r, "celeborn-ui-write-stats-flush")
          t.setDaemon(true)
          t
        }
        executor.scheduleWithFixedDelay(
          new Runnable {
            override def run(): Unit = {
              try {
                flushDirtyShuffleWriteStats()
                flushPerfStats()
              } catch {
                case NonFatal(e) => logWarning("Failed to flush Celeborn shuffle write stats", e)
              }
            }
          },
          writeStatsFlushIntervalMs,
          writeStatsFlushIntervalMs,
          TimeUnit.MILLISECONDS)
        writeStatsExecutor = executor
      }
    }
  }

  // Visible for testing: emits one batched event for dirty accumulators.
  private[celeborn] def flushDirtyShuffleWriteStats(): Unit = {
    val items = new util.ArrayList[ShuffleWriteStatItem]()
    val iter = shuffleWriteAccumulators.entrySet().iterator()
    while (iter.hasNext) {
      val entry = iter.next()
      val acc = entry.getValue
      if (acc.dirty.getAndSet(false)) {
        items.add(toStatItem(entry.getKey.intValue(), acc))
      }
    }
    // Bound memory for shuffles that never reach commit, flushing evicted snapshots too.
    if (shuffleWriteAccumulators.size() > maxWriteAccumulators) {
      val sorted = new util.ArrayList[util.Map.Entry[Int, ShuffleWriteAccumulator]]()
      sorted.addAll(shuffleWriteAccumulators.entrySet())
      sorted.sort((a, b) =>
        java.lang.Long.compare(a.getValue.lastUpdatedMs.get(), b.getValue.lastUpdatedMs.get()))
      val excess = shuffleWriteAccumulators.size() - maxWriteAccumulators
      (0 until excess).foreach { idx =>
        val e = sorted.get(idx)
        if (shuffleWriteAccumulators.remove(e.getKey, e.getValue)) {
          items.add(toStatItem(e.getKey.intValue(), e.getValue))
        }
      }
    }
    if (!items.isEmpty) {
      postWriteStatsBatch(items.asScala.toList)
    }
  }

  // Visible for testing: emits one cumulative perf snapshot event if perf stats changed.
  private[celeborn] def flushPerfStats(): Unit = {
    if (!perfMetricsEnabled || sc == null) return
    val snapshot = perfLock.synchronized {
      if (!perfDirty) None
      else {
        perfDirty = false
        Some(CelebornShufflePerfBatchEvent(
          timestampMs = System.currentTimeMillis(),
          collectionEnabled = true,
          writeTotals = toWriteTimingTotals(globalWritePerfTotals),
          writeItems = shuffleWritePerf.map { case (id, acc) =>
            ShuffleWriteTimingItem(id, Int.MinValue, toWriteTimingTotals(acc))
          }.toList,
          pushWorkers = workerPushPerf.map { case (worker, acc) =>
            WorkerPushStatItem(
              worker,
              acc.pushCount,
              acc.pushBytes,
              acc.totalPushRttNs,
              acc.failureCount,
              acc.lastFailureReason,
              acc.primaryCongestedCount,
              acc.replicaCongestedCount)
          }.toList,
          readTotals = ShuffleReadTimingTotals(
            globalReadPerfTotals.chunkWaitTimeNs,
            globalReadPerfTotals.decompressTimeNs,
            globalReadPerfTotals.copyTimeNs,
            globalReadPerfTotals.retryCount,
            globalReadPerfTotals.retryWaitTimeNs,
            globalReadPerfTotals.peerSwitchCount,
            globalReadPerfTotals.excludeAttemptCount,
            globalReadPerfTotals.slowChunkCount,
            globalReadPerfTotals.maxChunkRttNs),
          readItems = shuffleReadPerf.map { case (id, acc) =>
            ShuffleReadStatItem(
              id,
              acc.appShuffleId,
              acc.readBytes,
              acc.chunkCount,
              acc.chunkWaitTimeNs,
              acc.decompressTimeNs,
              acc.copyTimeNs)
          }.toList,
          fetchWorkers = workerFetchPerf.map { case (worker, acc) =>
            WorkerFetchStatItem(
              worker,
              acc.chunkCount,
              acc.fetchBytes,
              acc.totalRttNs,
              acc.maxRttNs)
          }.toList))
      }
    }
    snapshot.foreach { ev =>
      try {
        commitPostLock.synchronized {
          sc.listenerBus.post(ev)
        }
      } catch {
        case NonFatal(e) => logWarning("Failed to post Celeborn shuffle perf snapshot", e)
      }
    }
  }

  private[celeborn] def accumulateWritePerf(shuffleId: Int, metrics: MapperMetrics): Unit = {
    perfLock.synchronized {
      addWriteMetrics(globalWritePerfTotals, metrics)
      val acc = shuffleWritePerf.getOrElseUpdate(shuffleId, new WritePerfAccum)
      addWriteMetrics(acc, metrics)
      acc.lastUpdatedMs = System.currentTimeMillis()
      if (metrics.pushWorkerStats != null) {
        metrics.pushWorkerStats.asScala.foreach { p =>
          if (p != null && p.workerUniqueId != null && p.workerUniqueId.nonEmpty) {
            val w = workerPushPerf.getOrElseUpdate(p.workerUniqueId, new WorkerPushPerfAccum)
            w.pushCount += p.pushCount
            w.pushBytes += p.pushBytes
            w.totalPushRttNs += p.totalPushRttNanos
            w.failureCount += p.failureCount
            if (p.lastFailureReason != null && p.lastFailureReason.nonEmpty) {
              w.lastFailureReason = p.lastFailureReason
            }
            w.primaryCongestedCount += p.primaryCongestedCount
            w.replicaCongestedCount += p.replicaCongestedCount
          }
        }
      }
      perfDirty = true
      trimPerfMapIfNeeded(shuffleWritePerf)
    }
  }

  private[celeborn] def accumulateReadPerf(batch: ShuffleReadMetricsBatch): Unit = {
    perfLock.synchronized {
      val t = batch.getTotals
      if (t != null) {
        globalReadPerfTotals.chunkWaitTimeNs += t.chunkWaitTimeNanos
        globalReadPerfTotals.decompressTimeNs += t.decompressTimeNanos
        globalReadPerfTotals.copyTimeNs += t.copyTimeNanos
        globalReadPerfTotals.retryCount += t.retryCount
        globalReadPerfTotals.retryWaitTimeNs += t.retryWaitTimeNanos
        globalReadPerfTotals.peerSwitchCount += t.peerSwitchCount
        globalReadPerfTotals.excludeAttemptCount += t.excludeAttemptCount
        globalReadPerfTotals.slowChunkCount += t.slowChunkCount
        globalReadPerfTotals.maxChunkRttNs =
          math.max(globalReadPerfTotals.maxChunkRttNs, t.maxChunkRttNanos)
      }
      if (batch.getShuffleDeltas != null) {
        batch.getShuffleDeltas.asScala.foreach { d =>
          if (d != null) {
            val acc =
              shuffleReadPerf.getOrElseUpdate(d.shuffleId, new ShuffleReadPerfAccum(d.appShuffleId))
            acc.appShuffleId = d.appShuffleId
            acc.readBytes += d.readBytes
            acc.chunkCount += d.chunkCount
            acc.chunkWaitTimeNs += d.chunkWaitTimeNanos
            acc.decompressTimeNs += d.decompressTimeNanos
            acc.copyTimeNs += d.copyTimeNanos
            acc.lastUpdatedMs = System.currentTimeMillis()
          }
        }
      }
      if (batch.getWorkerFetchDeltas != null) {
        batch.getWorkerFetchDeltas.asScala.foreach { w =>
          if (w != null && w.workerUniqueId != null && w.workerUniqueId.nonEmpty) {
            val acc = workerFetchPerf.getOrElseUpdate(w.workerUniqueId, new WorkerFetchPerfAccum)
            acc.chunkCount += w.chunkCount
            acc.fetchBytes += w.bytes
            acc.totalRttNs += w.totalRttNanos
            acc.maxRttNs = math.max(acc.maxRttNs, w.maxRttNanos)
          }
        }
      }
      perfDirty = true
      trimPerfMapIfNeeded(shuffleReadPerf)
    }
  }

  private def addWriteMetrics(acc: WritePerfAccum, m: MapperMetrics): Unit = {
    acc.serializeTimeNs += m.serializeTimeNanos
    acc.copyTimeNs += m.copyTimeNanos
    acc.queueWaitTimeNs += m.queueWaitTimeNanos
    acc.compressTimeNs += m.compressTimeNanos
    acc.queueStallTimeNs += m.queueStallTimeNanos
    acc.inflightWaitTimeNs += m.inflightWaitTimeNanos
    acc.drainWaitTimeNs += m.drainWaitTimeNanos
    acc.slowPushCount += m.slowPushCount
    acc.maxPushRttNs = math.max(acc.maxPushRttNs, m.maxPushRttNanos)
  }

  private def toWriteTimingTotals(acc: WritePerfAccum): ShuffleWriteTimingTotals =
    ShuffleWriteTimingTotals(
      acc.serializeTimeNs,
      acc.copyTimeNs,
      acc.queueWaitTimeNs,
      acc.compressTimeNs,
      acc.queueStallTimeNs,
      acc.inflightWaitTimeNs,
      acc.drainWaitTimeNs,
      acc.slowPushCount,
      acc.maxPushRttNs)

  private def trimPerfMapIfNeeded[V <: AnyRef](map: mutable.HashMap[Int, V]): Unit = {
    if (map.size > maxWriteAccumulators) {
      def lastUpdated(v: V): Long = v match {
        case a: WritePerfAccum => a.lastUpdatedMs
        case a: ShuffleReadPerfAccum => a.lastUpdatedMs
        case _ => 0L
      }
      val excess = map.size - maxWriteAccumulators
      val oldestKeys = map.toSeq.sortBy(kv => lastUpdated(kv._2)).take(excess).map(_._1)
      oldestKeys.foreach(map.remove)
    }
  }

  // appShuffleId sentinel Int.MinValue is resolved from KVStore mappings by the listener.
  private def toStatItem(
      physicalShuffleId: Int,
      acc: ShuffleWriteAccumulator): ShuffleWriteStatItem = {
    ShuffleWriteStatItem(
      physicalShuffleId,
      Int.MinValue,
      acc.uncompressedBytes.get(),
      acc.compressedBytes.get(),
      acc.reportedMappers.get())
  }

  private def postWriteStatsBatch(items: Seq[ShuffleWriteStatItem]): Unit = {
    if (items.nonEmpty && sc != null) {
      commitPostLock.synchronized {
        sc.listenerBus.post(CelebornShuffleWriteStatsBatchEvent(items))
      }
    }
  }

  private def recordCommit(detail: ShuffleCommitDetail, legacyOnly: Boolean): Unit = {
    commitPostLock.synchronized {
      val item = Option(shuffleWriteAccumulators.remove(Int.box(detail.getShuffleId)))
        .filter(acc => acc.reportedMappers.get() > 0L || acc.uncompressedBytes.get() > 0L)
        .map(acc =>
          ShuffleWriteStatItem(
            detail.getShuffleId,
            detail.getAppShuffleId,
            acc.uncompressedBytes.get(),
            acc.compressedBytes.get(),
            acc.reportedMappers.get()))
      item.foreach(s => sc.listenerBus.post(CelebornShuffleWriteStatsBatchEvent(Seq(s))))
      val event =
        if (legacyOnly) {
          CelebornShuffleCommitEvent(
            detail.getShuffleId,
            detail.getCommitFilesTimeMs,
            detail.isDataLost)
        } else {
          CelebornShuffleCommitEvent(
            detail.getShuffleId,
            detail.getCommitFilesTimeMs,
            detail.isDataLost,
            files = Some(JLong.valueOf(detail.getLargeFileCount)),
            bytes = Some(JLong.valueOf(detail.getLargeFileBytes)),
            minEpoch = Option(detail.getMinEpoch).filter(_ >= 0),
            maxEpoch = Option(detail.getMaxEpoch).filter(_ >= 0),
            appShuffleId = Some(detail.getAppShuffleId),
            primaryFiles = Some(JLong.valueOf(detail.getPrimaryFileCount)),
            replicaFiles = Some(JLong.valueOf(detail.getReplicaFileCount)),
            failedPrimaryFiles = Some(JLong.valueOf(detail.getFailedPrimaryFileCount)),
            failedReplicaFiles = Some(JLong.valueOf(detail.getFailedReplicaFileCount)),
            commitRetryTimes = Some(JLong.valueOf(detail.getCommitRetryTimes)),
            failedWorkers = Some(detail.getFailedWorkerCount),
            partitionSizeThresholdBytes =
              Some(JLong.valueOf(detail.getPartitionSizeThresholdBytes)),
            storageTypeCounts = detail.getStorageTypeCounts.asScala.map { case (k, v) =>
              k -> (if (v != null) v.longValue() else 0L)
            }.toMap)
        }
      sc.listenerBus.post(event)
    }
    // Called outside commitPostLock so lock order is always perfLock -> commitPostLock.
    // Flush dirty write perf as soon as a shuffle commits (no 30s wait), plus any read perf so far.
    if (perfMetricsEnabled) flushPerfStatsSafely()
  }

  private def flushPerfStatsSafely(): Unit = {
    try {
      flushPerfStats()
    } catch {
      case NonFatal(e) => logWarning("Failed to flush Celeborn shuffle perf stats", e)
    }
  }

  private def reportHealthSnapshot(
      manager: SparkShuffleManager,
      snapshot: ApplicationHealthSnapshot): Unit = {
    healthLock.synchronized {
      snapshot.getShuffleFallbackDelta.asScala.foreach { case (policy, delta) =>
        val d = if (delta != null) delta.longValue() else 0L
        fallbackTotals(policy) = fallbackTotals.getOrElse(policy, 0L) + d
      }
      val fingerprint = Seq(
        snapshot.getHeartbeatStatus,
        snapshot.isQuotaAvailable.toString,
        snapshot.getExcludedWorkerCount.toString,
        snapshot.getShuttingWorkerCount.toString).mkString("|")
      val now = System.currentTimeMillis()
      if (lastHealthPostMs == 0L || now - lastHealthPostMs >= healthReportIntervalMs ||
        fingerprint != lastHealthFingerprint) {
        lastHealthPostMs = now
        lastHealthFingerprint = fingerprint
        val intervalMs = Option(manager.getLifecycleManager)
          .map(_.conf.appHeartbeatIntervalMs)
          .getOrElse(0L)
        sc.listenerBus.post(CelebornHealthSnapshotEvent(
          snapshot.getTimestampMs,
          snapshot.getLastSuccessHeartbeatMs,
          snapshot.getHeartbeatStatus,
          snapshot.isQuotaAvailable,
          snapshot.getQuotaReason,
          snapshot.getAllocatedWorkerCount,
          snapshot.getExcludedWorkerCount,
          snapshot.getShuttingWorkerCount,
          snapshot.getRegisteredShufflesOnMaster,
          snapshot.getExcludedWorkerReasons.asScala.map { case (k, v) => k -> v }.toMap,
          snapshot.getExcludedWorkerTimestampsMs.asScala.map { case (k, v) =>
            k -> (if (v != null) v.longValue() else 0L)
          }.toMap,
          snapshot.getShuttingWorkers.asScala.toList,
          fallbackTotals.toMap,
          intervalMs))
      }
    }
  }

  private def reportEffectiveConfOnce(manager: SparkShuffleManager): Unit = {
    if (!effectiveConfReported.compareAndSet(false, true)) return
    try {
      val lm = manager.getLifecycleManager
      if (lm != null && lm.conf != null) {
        val entries = lm.conf.getAll.toSeq.filter { case (k, _) => k.startsWith("celeborn.") }
        val defaultsMap = mutable.HashMap.empty[String, String]
        val nonDefault = entries.flatMap { case (k, value) =>
          val defaultValue = Try(ConfigEntry.findEntry(k)).toOption.filter(_ != null) match {
            case Some(entry) =>
              val ds = Try(entry.defaultValueString).toOption
              ds.filter(s => s != null && s != ConfigEntry.UNDEFINED && !s.startsWith("<value of"))
            case None => None
          }
          defaultValue match {
            case Some(d) =>
              defaultsMap.put(k, d)
              if (d != value) Some((k, value)) else None
            case None =>
              Some((k, value))
          }
        }.sortBy(_._1).toList
        if (nonDefault.nonEmpty) {
          val redacted = SparkUiCompat.redactProperties(sc.conf, nonDefault).toList
          sc.listenerBus.post(CelebornEffectiveConfEvent(redacted, defaultsMap.toMap))
        } else {
          // Still record an empty snapshot so UI knows effective conf was captured.
          sc.listenerBus.post(CelebornEffectiveConfEvent(Seq.empty, Map.empty))
        }
      }
    } catch {
      case NonFatal(e) =>
        logWarning("Failed to snapshot effective Celeborn client configuration", e)
    }
  }

  private def builtSparkVersionFromManifest: Option[String] = {
    Try {
      val codeSource = classOf[CelebornPlugin].getProtectionDomain.getCodeSource
      if (codeSource == null || codeSource.getLocation == null ||
        !codeSource.getLocation.getPath.endsWith(".jar")) {
        None
      } else {
        val jar = new java.util.jar.JarFile(new java.io.File(codeSource.getLocation.toURI))
        try {
          Option(jar.getManifest)
            .flatMap(m => Option(m.getMainAttributes.getValue("Built-With-Spark-Version")))
            .filter(_.nonEmpty)
        } finally {
          jar.close()
        }
      }
    }.toOption.flatten
  }

  private def registerShuffleDetails(manager: SparkShuffleManager): Unit = {
    val timeouts = new ShuffleRegistrationTimeouts()
    manager.registerShuffleRegistrationListener(
      new SparkShuffleManager.ShuffleRegistrationListener {
        override def onShuffleRegistered(
            id: Int,
            dependency: ShuffleDependency[_, _, _],
            fallback: Boolean,
            stageRerun: Boolean): Unit = {
          reportEffectiveConfOnce(manager)
          val mappers = dependency.rdd.getNumPartitions
          val expired = timeouts.register(id, new WeakReference(dependency))
          if (expired.nonEmpty) {
            sc.listenerBus.post(CelebornShuffleRegistrationsRemoved(expired, onlyIfPending = true))
          }
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(
            id,
            mappers,
            dependency.partitioner.numPartitions,
            fallback,
            stageRerun))
          if (!fallback && !stageRerun) {
            val status = if (mappers == 0) FetchStatus.AVAILABLE else FetchStatus.PENDING
            sc.listenerBus.post(CelebornShuffleFetchStatusEvent(id, id, status))
          }
        }

        override def onShuffleUnregistered(id: Int): Unit = {
          timeouts.remove(id)
          sc.listenerBus.post(CelebornShuffleRegistrationsRemoved(List(id), onlyIfPending = false))
        }
      })

    sc.addSparkListener(new CelebornShuffleStageListener(timeouts, listener.onOtherEvent))
    // LiveListenerBus rejects new posts during shutdown. Record the association on the
    // event logger's own queue as it drains the original stage submission.
    sc.eventLogger.foreach(logger =>
      sc.listenerBus.addToEventLogQueue(new CelebornShuffleStageListener(
        timeouts,
        logger.onOtherEvent)))

    val retainedStages = sc.conf.get(MAX_RETAINED_STAGES)
    val mappings = mutable.LinkedHashMap.empty[(Int, Int, Int), (Int, FetchStatus)]
    manager.registerShuffleMappingListener(new ShuffleMappingListener {
      override def onReducerFileGroupResponse(
          appId: Int,
          shuffleId: Int,
          status: FetchStatus): Unit =
        sc.listenerBus.post(CelebornShuffleFetchStatusEvent(
          appId,
          shuffleId,
          status,
          fromReducerResponse = true))

      override def onShuffleMapped(
          appId: Int,
          identifier: String,
          shuffleId: Int,
          status: FetchStatus): Unit =
        handleShuffleMapped(appId, identifier, shuffleId, status, "")

      override def onShuffleMapped(
          appId: Int,
          identifier: String,
          shuffleId: Int,
          status: FetchStatus,
          reason: String): Unit =
        handleShuffleMapped(appId, identifier, shuffleId, status, reason)

      private def handleShuffleMapped(
          appId: Int,
          identifier: String,
          shuffleId: Int,
          status: FetchStatus,
          reason: String): Unit = {
        if (status == FetchStatus.UNAVAILABLE) {
          sc.listenerBus.post(CelebornShuffleFetchStatusEvent(
            appId,
            shuffleId,
            status,
            fromReducerResponse = false,
            reason = reason))
        } else {
          SparkCommonUtils.decodeAppShuffleIdentifier(identifier) match {
            case Array(id, stage, attempt) if id == appId.toString =>
              for {
                stageId <- Try(stage.toInt).toOption
                attemptId <- Try(attempt.toInt).toOption
              } mappings.synchronized {
                val key = (appId, stageId, attemptId)
                val mapping = (shuffleId, status)
                val previous = mappings.get(key)
                if (!previous.contains(mapping)) {
                  if (previous.exists(_._1 == shuffleId)) {
                    sc.listenerBus.post(CelebornShuffleFetchStatusEvent(
                      appId,
                      shuffleId,
                      status,
                      fromReducerResponse = false,
                      reason = reason))
                  } else {
                    sc.listenerBus.post(CelebornShuffleStageEvent(
                      appId,
                      stageId,
                      attemptId,
                      Some(shuffleId),
                      fetchStatus = Some(status)))
                  }
                  mappings.update(key, mapping)
                  if (mappings.size > retainedStages) {
                    mappings.remove(mappings.head._1)
                  }
                }
              }
            case _ =>
              sc.listenerBus.post(CelebornShuffleFetchStatusEvent(
                appId,
                shuffleId,
                status,
                fromReducerResponse = false,
                reason = reason))
          }
        }
      }
    })
  }
}

// Spark can skip unregister for dependencies abandoned before scheduling. Give them a week
// before checking for collection, and recheck live dependencies a week later. Decide once on
// the driver so a slow listener queue cannot observe a later clock or garbage collection.
private[celeborn] class ShuffleRegistrationTimeouts(
    nanoTime: () => Long = () => System.nanoTime()) {
  private val pending = mutable.LinkedHashMap.empty[Int, (Long, WeakReference[AnyRef])]
  private val timeout = TimeUnit.DAYS.toNanos(7)

  def register(id: Int, dependency: WeakReference[AnyRef]): List[Int] = synchronized {
    val now = nanoTime()
    var expired = List.empty[Int]
    while (pending.headOption.exists { case (_, (since, _)) => now - since >= timeout }) {
      val (shuffleId, (_, ref)) = pending.head
      pending.remove(shuffleId)
      if (ref.get() == null) {
        expired = shuffleId :: expired
      } else {
        pending(shuffleId) = (now, ref)
      }
    }
    pending(id) = (now, dependency)
    expired
  }

  def remove(id: Int): Unit = synchronized {
    pending.remove(id)
  }
}

private[celeborn] class CelebornShuffleStageListener(
    timeouts: ShuffleRegistrationTimeouts,
    record: CelebornShuffleStageEvent => Unit) extends SparkListener {

  // A producer submission may be queued ahead of a timeout. Apply both in queue order.
  private val pending = mutable.HashMap.empty[Int, CelebornRegisteredShuffleEvent]
  private val started = mutable.HashMap.empty[Int, CelebornRegisteredShuffleEvent]

  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case e: CelebornRegisteredShuffleEvent => pending(e.appShuffleId) = e
    case CelebornShuffleRegistrationsRemoved(ids, onlyIfPending) =>
      ids.foreach { id =>
        pending.remove(id)
        if (!onlyIfPending) started.remove(id)
      }
    case _ =>
  }

  override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit = {
    val stage = event.stageInfo
    stage.shuffleDepId.foreach { id =>
      record(CelebornShuffleStageEvent(
        id,
        stage.stageId,
        stage.attemptNumber(),
        None,
        registration = startProducer(id)))
    }
  }

  def startProducer(id: Int): Option[CelebornRegisteredShuffleEvent] = {
    pending.remove(id).foreach { registration =>
      timeouts.remove(id)
      started(id) = registration
    }
    started.get(id)
  }
}
