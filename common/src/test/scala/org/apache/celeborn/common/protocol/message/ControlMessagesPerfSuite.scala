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

package org.apache.celeborn.common.protocol.message

import java.util
import java.util.Collections

import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.network.protocol.{SerdeVersion, TransportMessage}
import org.apache.celeborn.common.protocol.MessageType
import org.apache.celeborn.common.protocol.message.ControlMessages.MapperMetrics
import org.apache.celeborn.common.util.Utils

class ControlMessagesPerfSuite extends AnyFunSuite {

  test("MapperEnd PbMapperMetrics carries extended write fields and worker push stats") {
    val metrics = new ControlMessages.MapperMetrics(123456L, 789L)
      .withSerializeTimeNanos(11L)
      .withCopyTimeNanos(22L)
      .withQueueWaitTimeNanos(33L)
      .withQueueStallTimeNanos(44L)
      .withInflightWaitTimeNanos(55L)
      .withDrainWaitTimeNanos(66L)
      .withCompressTimeNanos(77L)
      .withSlowPushCount(3L)
      .withMaxPushRttNanos(999999999L)
      .withPushWorkerStats(util.Arrays.asList(
        ControlMessages.PushWorkerStats(
          "host1:1:2:3:4",
          10L,
          5000L,
          1234567L,
          2L,
          "timeout <reason> & 中文",
          4L,
          5L),
        ControlMessages.PushWorkerStats("host2:1:2:3:4", 7L, 3000L, 888888L, 0L, "", 0L, 1L)))

    val end = ControlMessages.MapperEnd(
      3,
      9,
      0,
      20,
      1,
      Collections.emptyMap(),
      4,
      Array(1, 2),
      Array(100L, 200L),
      SerdeVersion.V1,
      metrics)
    val tm = Utils.toTransportMessage(end).asInstanceOf[TransportMessage]
    assert(tm.getMessageTypeValue == MessageType.MAPPER_END.getNumber)
    val decoded = Utils.fromTransportMessage(tm).asInstanceOf[ControlMessages.MapperEnd]
    // 2-arg constructor, apply and unapply remain compatible and base fields equal.
    assert(decoded.metrics == MapperMetrics(123456L, 789L))
    val dm = decoded.metrics
    assert(dm.serializeTimeNanos == 11L)
    assert(dm.copyTimeNanos == 22L)
    assert(dm.queueWaitTimeNanos == 33L)
    assert(dm.queueStallTimeNanos == 44L)
    assert(dm.inflightWaitTimeNanos == 55L)
    assert(dm.drainWaitTimeNanos == 66L)
    assert(dm.compressTimeNanos == 77L)
    assert(dm.slowPushCount == 3L)
    assert(dm.maxPushRttNanos == 999999999L)
    val ws = dm.pushWorkerStats
    assert(ws.size() == 2)
    assert(ws.get(0).workerUniqueId == "host1:1:2:3:4")
    assert(ws.get(0).totalPushRttNanos == 1234567L)
    assert(ws.get(0).lastFailureReason == "timeout <reason> & 中文")
    assert(ws.get(0).primaryCongestedCount == 4L)
    assert(ws.get(0).replicaCongestedCount == 5L)
    assert(ws.get(1).pushCount == 7L)
  }

  test("All-zero timing fields never drop pushWorkerStats on decode") {
    val metrics = new ControlMessages.MapperMetrics(10L, 5L)
      .withPushWorkerStats(Collections.singletonList(
        ControlMessages.PushWorkerStats("host9:1:2:3:4", 2L, 128L, 1000L, 1L, "boom", 0L, 0L)))
    val end = ControlMessages.MapperEnd(
      1,
      0,
      0,
      1,
      0,
      Collections.emptyMap(),
      1,
      Array.emptyIntArray,
      Array.emptyLongArray,
      SerdeVersion.V1,
      metrics)
    val decoded = Utils.fromTransportMessage(Utils.toTransportMessage(end))
      .asInstanceOf[ControlMessages.MapperEnd]
    assert(decoded.metrics.pushWorkerStats.size() == 1)
    assert(decoded.metrics.pushWorkerStats.get(0).failureCount == 1L)
  }

  test("ReportShuffleReadMetrics and response round-trip with MessageType 99 and 100") {
    val batch = ControlMessages.ReportShuffleReadMetrics(
      "sender-a",
      42L,
      ControlMessages.ReadTotalsDelta(100L, 200L, 300L, 2L, 500L, 1L, 3L, 4L, 9000L),
      util.Arrays.asList(ControlMessages.ShuffleReadDelta(7, 2, 1048576L, 12L, 1000L, 2000L, 300L)),
      util.Arrays.asList(ControlMessages.WorkerFetchDelta(
        "host1:1:2:3:4",
        12L,
        100000L,
        500000L,
        70000L)),
      SerdeVersion.V1)
    val tm = Utils.toTransportMessage(batch).asInstanceOf[TransportMessage]
    assert(tm.getMessageTypeValue == MessageType.REPORT_SHUFFLE_READ_METRICS.getNumber)
    assert(tm.getMessageTypeValue == 99)
    val decoded =
      Utils.fromTransportMessage(tm).asInstanceOf[ControlMessages.ReportShuffleReadMetrics]
    assert(decoded == batch)
    assert(decoded.shuffleDeltas.get(0).appShuffleId == 2)
    assert(decoded.workerFetchDeltas.get(0).maxRttNanos == 70000L)

    val resp = ControlMessages.ReportShuffleReadMetricsResponse(
      StatusCode.SUCCESS,
      true,
      SerdeVersion.V1)
    val rtm = Utils.toTransportMessage(resp).asInstanceOf[TransportMessage]
    assert(rtm.getMessageTypeValue == 100)
    val rdecoded = Utils.fromTransportMessage(rtm)
      .asInstanceOf[ControlMessages.ReportShuffleReadMetricsResponse]
    assert(rdecoded == resp)
    assert(rdecoded.metricsEnabled)
  }
}
