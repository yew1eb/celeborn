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

package org.apache.celeborn.client.listener

import java.util
import java.util.Collections

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus

class ShuffleListenerCompatibilitySuite extends CelebornFunSuite {

  private def sampleDetail(): ShuffleCommitDetail = {
    val storage = new util.HashMap[String, java.lang.Long]()
    storage.put("SSD", Long.box(12L))
    new ShuffleCommitDetail(
      7,
      3,
      42L,
      false,
      2L,
      32L,
      40L,
      38L,
      1L,
      2L,
      0,
      5,
      3L,
      1,
      8L * 1024 * 1024,
      storage)
  }

  test("ShuffleCommitListener default detail callback delegates to legacy 7-arg method once") {
    val calls = ArrayBuffer.empty[(Int, Long, Long, Long, Int, Int, Boolean)]
    val listener: ShuffleCommitListener =
      (id, elapsed, files, bytes, min, max, lost) =>
        calls += ((id, elapsed, files, bytes, min, max, lost))

    listener.onShuffleCommitDetail(sampleDetail())
    assert(calls.toList == List((7, 42L, 2L, 32L, 0, 5, false)))

    val emptyEpochs = new ShuffleCommitDetail(
      1,
      1,
      5L,
      true,
      0L,
      0L,
      0L,
      0L,
      0L,
      0L,
      -1,
      -1,
      0L,
      0,
      1L,
      Collections.emptyMap())
    listener.onShuffleCommitDetail(emptyEpochs)
    assert(calls.last == (1, 5L, 0L, 0L, -1, -1, true))
  }

  test("ShuffleCommitListener detail override is not called twice by interface default") {
    val legacyCalls = ArrayBuffer.empty[Int]
    val detailCalls = ArrayBuffer.empty[ShuffleCommitDetail]
    val listener = new ShuffleCommitListener {
      override def onShuffleCommitted(
          id: Int,
          t: Long,
          f: Long,
          b: Long,
          min: Int,
          max: Int,
          lost: Boolean): Unit =
        legacyCalls += id

      override def onShuffleCommitDetail(detail: ShuffleCommitDetail): Unit =
        detailCalls += detail
    }
    listener.onShuffleCommitDetail(sampleDetail())
    assert(detailCalls.size == 1)
    assert(legacyCalls.isEmpty)
  }

  test("ShuffleMappingListener default 5-arg callback delegates to legacy 4-arg method once") {
    val calls = ArrayBuffer.empty[(Int, String, Int, FetchStatus)]
    val listener: ShuffleMappingListener =
      (appId, identifier, shuffleId, status) =>
        calls += ((appId, identifier, shuffleId, status))

    listener.onShuffleMapped(2, "2-0-0", 9, FetchStatus.UNAVAILABLE, "FETCH_FAILURE")
    assert(calls.toList == List((2, "2-0-0", 9, FetchStatus.UNAVAILABLE)))

    listener.onReducerFileGroupResponse(2, 9, FetchStatus.SHUFFLE_DATA_LOST)
    assert(calls.size == 2)
    assert(calls.last == (2, "", 9, FetchStatus.SHUFFLE_DATA_LOST))
  }

  test("ShuffleMappingListener 5-arg override is not called twice by interface default") {
    val fourArgCalls = ArrayBuffer.empty[Int]
    val reasons = ArrayBuffer.empty[String]
    val listener = new ShuffleMappingListener {
      override def onShuffleMapped(
          appId: Int,
          identifier: String,
          shuffleId: Int,
          status: FetchStatus): Unit =
        fourArgCalls += appId

      override def onShuffleMapped(
          appId: Int,
          identifier: String,
          shuffleId: Int,
          status: FetchStatus,
          reason: String): Unit =
        reasons += reason
    }
    listener.onShuffleMapped(
      2,
      "id",
      9,
      FetchStatus.UNAVAILABLE,
      ShuffleMappingReason.NORMAL_UNREGISTER)
    assert(reasons.toList == List(ShuffleMappingReason.NORMAL_UNREGISTER))
    assert(fourArgCalls.isEmpty)
  }

  test("Immutable snapshots defensively copy input collections") {
    val detail = sampleDetail()
    val storage = new util.HashMap[String, java.lang.Long]()
    storage.put("HDD", Long.box(5L))
    val snap = new ApplicationHealthSnapshot(
      10L,
      9L,
      "SUCCESS",
      false,
      "quota",
      3,
      1,
      2,
      4,
      Collections.singletonMap("w1", "WORKER_UNRESPONSIVE"),
      Collections.singletonMap("w1", Long.box(8L)),
      Collections.singletonList("w2"),
      storage)
    storage.put("SSD", Long.box(99L))
    assert(!snap.getShuffleFallbackDelta.containsKey("SSD"))
    assert(snap.getShuffleFallbackDelta.get("HDD") == 5L)
    assert(snap.getExcludedWorkerReasons.get("w1") == "WORKER_UNRESPONSIVE")
    assert(snap.getExcludedWorkerTimestampsMs.get("w1") == 8L)
    assert(snap.getShuttingWorkers.asScala.toList == List("w2"))
    assert(snap.getQuotaReason == "quota")
    assert(!snap.isQuotaAvailable)
    assert(detail.getStorageTypeCounts.get("SSD") == 12L)
  }
}
