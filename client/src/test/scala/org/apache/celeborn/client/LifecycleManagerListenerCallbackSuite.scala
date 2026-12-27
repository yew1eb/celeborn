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

package org.apache.celeborn.client

import java.util
import java.util.Collections
import java.util.concurrent.{ConcurrentHashMap, CopyOnWriteArraySet}
import java.util.concurrent.atomic.{AtomicInteger, LongAdder}

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

import org.mockito.Mockito.{mock, when}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.client.listener.{ApplicationHealthListener, ApplicationHealthSnapshot, ShuffleCommitDetail, ShuffleCommitListener, ShuffleMappingListener, ShuffleMappingReason}
import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.meta.{ShufflePartitionLocationInfo, WorkerInfo}
import org.apache.celeborn.common.protocol.{PartitionLocation, StorageInfo}
import org.apache.celeborn.common.protocol.message.ControlMessages.{CheckQuotaResponse, HeartbeatFromApplicationResponse}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.JavaUtils

class LifecycleManagerListenerCallbackSuite extends CelebornFunSuite {

  private def setField(target: AnyRef, name: String, value: AnyRef): Unit = {
    val field = classOf[LifecycleManager].getDeclaredFields
      .find(f => f.getName == name || f.getName.endsWith("$$" + name))
      .getOrElse(throw new NoSuchFieldException(name))
    field.setAccessible(true)
    field.set(target, value)
  }

  private def newCommittedInfo(): ShuffleCommittedInfo = {
    ShuffleCommittedInfo(
      JavaUtils.newConcurrentHashMap[Int, util.List[String]](),
      JavaUtils.newConcurrentHashMap[Int, util.List[String]](),
      JavaUtils.newConcurrentHashMap[String, WorkerInfo](),
      JavaUtils.newConcurrentHashMap[String, WorkerInfo](),
      JavaUtils.newConcurrentHashMap[String, StorageInfo](),
      JavaUtils.newConcurrentHashMap[String, StorageInfo](),
      JavaUtils.newConcurrentHashMap[String, org.roaringbitmap.RoaringBitmap](),
      new LongAdder(),
      new util.HashSet[PartitionLocation](),
      new util.HashSet[PartitionLocation](),
      new AtomicInteger(),
      JavaUtils.newConcurrentHashMap[Int, AtomicInteger]())
  }

  private def lmForCommit(shuffleId: Int): LifecycleManager = {
    val manager = mock(classOf[LifecycleManager], org.mockito.Mockito.CALLS_REAL_METHODS)
    setField(manager, "conf", new CelebornConf())
    setField(manager, "shuffleCommitListener", None)
    val idMap = JavaUtils.newConcurrentHashMap[Int, Integer]()
    idMap.put(shuffleId, Int.box(100 + shuffleId))
    setField(manager, "celebornShuffleIdToAppShuffleIdMap", idMap)
    val allocated = new LifecycleManager.ShuffleAllocatedWorkers()
    allocated.put(shuffleId, JavaUtils.newConcurrentHashMap[String, ShufflePartitionLocationInfo]())
    setField(manager, "shuffleAllocatedWorkers", allocated)
    setField(manager, "shuffleMappingListener", null)
    manager
  }

  test("onShuffleCommitted invokes legacy listener once and provides full commit detail") {
    val shuffleId = 7
    val manager = lmForCommit(shuffleId)
    val legacyCalls = ArrayBuffer.empty[(Int, Long, Long, Long, Int, Int, Boolean)]
    manager.registerShuffleCommitListener((id, elapsed, files, bytes, min, max, lost) =>
      legacyCalls += ((id, elapsed, files, bytes, min, max, lost)))

    val committed = newCommittedInfo()
    committed.currentShuffleFileCount.add(2L)
    committed.currentShuffleWritten.add(20L * 1024 * 1024)
    committed.commitRetryTimes.add(3L)
    val worker = new WorkerInfo("host1", 1001, 1002, 1003, 1004)
    // 4 non-empty primary files (3 small ones below the estimation threshold).
    Seq("p0", "p1", "p2", "p3").foreach { id =>
      committed.committedPrimaryStorageInfos.put(
        id,
        new StorageInfo(StorageInfo.Type.SSD, false, s"/disk/$id"))
    }
    committed.failedPrimaryPartitionIds.put("failed0", worker)
    committed.failedReplicaPartitionIds.put("failedR0", worker)
    committed.failedReplicaPartitionIds.put("failedR1", worker)

    val locations = Seq(
      new PartitionLocation(0, 2, "host1", 1001, 1002, 1003, 1004, PartitionLocation.Mode.PRIMARY),
      new PartitionLocation(1, 5, "host1", 1001, 1002, 1003, 1004, PartitionLocation.Mode.PRIMARY))
    manager.onShuffleCommitted(shuffleId, 55L, committed, locations.asJava, dataLost = true, 1)

    assert(legacyCalls.toList == List(
      (shuffleId, 55L, 2L, 20L * 1024 * 1024, 2, 5, true)))

    val details = ArrayBuffer.empty[ShuffleCommitDetail]
    manager.registerShuffleCommitListener(new ShuffleCommitListener {
      override def onShuffleCommitted(
          id: Int,
          t: Long,
          f: Long,
          b: Long,
          min: Int,
          max: Int,
          lost: Boolean): Unit =
        fail("detail override must be used when overridden")

      override def onShuffleCommitDetail(detail: ShuffleCommitDetail): Unit = details += detail
    })
    manager.onShuffleCommitted(shuffleId, 55L, committed, locations.asJava, dataLost = true, 1)
    assert(details.size == 1)
    val d = details.head
    assert(d.getShuffleId == shuffleId)
    assert(d.getAppShuffleId == 107)
    assert(d.getLargeFileCount == 2L)
    assert(d.getPrimaryFileCount == 4L)
    assert(d.getReplicaFileCount == 0L)
    assert(d.getFailedPrimaryFileCount == 1L)
    assert(d.getFailedReplicaFileCount == 2L)
    assert(d.getCommitRetryTimes == 3L)
    assert(d.getFailedWorkerCount == 1)
    assert(d.getMinEpoch == 2 && d.getMaxEpoch == 5)
    assert(d.getPartitionSizeThresholdBytes == 8L * 1024 * 1024)
    assert(d.getStorageTypeCounts.get("SSD") == 4L)
  }

  test("reportShuffleMapping propagates reason to 5-arg listener and once to legacy 4-arg") {
    val manager = mock(classOf[LifecycleManager], org.mockito.Mockito.CALLS_REAL_METHODS)
    val reasons = ArrayBuffer.empty[String]
    manager.registerShuffleMappingListener(new ShuffleMappingListener {
      override def onShuffleMapped(
          appId: Int,
          identifier: String,
          shuffleId: Int,
          status: FetchStatus): Unit =
        fail("5-arg override should handle direct calls without delegating twice")

      override def onShuffleMapped(
          appId: Int,
          identifier: String,
          shuffleId: Int,
          status: FetchStatus,
          reason: String): Unit =
        reasons += reason
    })
    manager.reportShuffleMapping(
      1,
      "",
      5,
      FetchStatus.UNAVAILABLE,
      reason = ShuffleMappingReason.NORMAL_UNREGISTER)
    assert(reasons.toList == List(ShuffleMappingReason.NORMAL_UNREGISTER))

    val legacy = ArrayBuffer.empty[FetchStatus]
    manager.registerShuffleMappingListener(
      (appId: Int, identifier: String, shuffleId: Int, status: FetchStatus) =>
        legacy += status)
    manager.reportShuffleMapping(
      1,
      "",
      5,
      FetchStatus.UNAVAILABLE,
      reason = ShuffleMappingReason.FETCH_FAILURE)
    assert(legacy.toList == List(FetchStatus.UNAVAILABLE))
  }

  test("reportApplicationHealth aggregates worker/quota state and deduplicates same listener") {
    val manager = mock(classOf[LifecycleManager], org.mockito.Mockito.CALLS_REAL_METHODS)
    val conf = new CelebornConf()
    val tracker = new WorkerStatusTracker(conf, null)
    val excludedWorker = new WorkerInfo("excluded-host", 11, 12, 13, 14)
    val shuttingWorker = new WorkerInfo("shutting-host", 21, 22, 23, 24)
    val allocatedWorker = new WorkerInfo("allocated-host", 31, 32, 33, 34)
    tracker.excludedWorkers.put(
      excludedWorker,
      (StatusCode.WORKER_UNRESPONSIVE, Long.box(12345L)))
    tracker.shuttingWorkers.add(shuttingWorker)

    val allocatedMap = new LifecycleManager.ShuffleAllocatedWorkers()
    val workerLocations = JavaUtils.newConcurrentHashMap[String, ShufflePartitionLocationInfo]()
    val locInfo = new ShufflePartitionLocationInfo(allocatedWorker)
    workerLocations.put(allocatedWorker.toUniqueId, locInfo)
    allocatedMap.put(1, workerLocations)
    setField(manager, "shuffleAllocatedWorkers", allocatedMap)
    setField(manager, "workerStatusTracker", tracker)
    val listeners = new CopyOnWriteArraySet[ApplicationHealthListener]()
    setField(manager, "applicationHealthListeners", listeners)

    val snapshots = ArrayBuffer.empty[ApplicationHealthSnapshot]
    val listener = new ApplicationHealthListener {
      override def onApplicationHealth(snapshot: ApplicationHealthSnapshot): Unit =
        snapshots.synchronized { snapshots += snapshot }
    }
    manager.registerApplicationHealthListener(listener)
    manager.registerApplicationHealthListener(listener)
    assert(listeners.size() == 1)

    val response = HeartbeatFromApplicationResponse(
      StatusCode.REQUEST_FAILED,
      Collections.emptyList(),
      Collections.emptyList(),
      Collections.emptyList(),
      Collections.singletonList(Int.box(3)),
      CheckQuotaResponse(isAvailable = false, reason = "disk quota exceeded"))
    val delta = Map[String, java.lang.Long]("com.example.ForceFallbackPolicy" -> Long.box(2L))
    manager.reportApplicationHealth(response, 999L, delta)

    assert(snapshots.size == 1)
    val s = snapshots.head
    assert(s.getLastSuccessHeartbeatMs == 999L)
    assert(s.getHeartbeatStatus == StatusCode.REQUEST_FAILED.name())
    assert(!s.isQuotaAvailable)
    assert(s.getQuotaReason == "disk quota exceeded")
    assert(s.getAllocatedWorkerCount == 1)
    assert(s.getExcludedWorkerCount == 1)
    assert(s.getShuttingWorkerCount == 1)
    assert(s.getRegisteredShufflesOnMaster == 1)
    assert(s.getExcludedWorkerReasons.get(excludedWorker.toUniqueId) == "WORKER_UNRESPONSIVE")
    assert(s.getExcludedWorkerTimestampsMs.get(excludedWorker.toUniqueId) == 12345L)
    assert(s.getShuttingWorkers.contains(shuttingWorker.toUniqueId))
    assert(s.getShuffleFallbackDelta.get("com.example.ForceFallbackPolicy") == 2L)
  }
}
