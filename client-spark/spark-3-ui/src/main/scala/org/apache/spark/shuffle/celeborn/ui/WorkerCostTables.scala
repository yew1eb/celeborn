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

package org.apache.spark.shuffle.celeborn.ui

import java.util.concurrent.TimeUnit

import scala.xml.Node

import org.apache.spark.shuffle.celeborn.{WorkerFetchCostUIData, WorkerPushCostUIData}
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.util.Utils

private[ui] class PushCostByWorkerTable(
    parent: CelebornUITab,
    request: HttpServletRequest,
    otherTableParameters: Seq[(String, String)],
    sharedFilterParameters: Seq[(String, String)],
    allRows: Seq[WorkerPushCostUIData])
  extends CelebornPagedTable[WorkerPushCostUIData](
    parent,
    request,
    "pushCost",
    CelebornShufflePage.WorkerCostSectionId,
    otherTableParameters,
    defaultSortColumn = Some("Push Bytes"),
    defaultDescending = true,
    defaultOpen = true) {

  override protected val filterParameters: Seq[(String, String)] = sharedFilterParameters
  override protected val visibleRows: Seq[WorkerPushCostUIData] = allRows

  override protected val columns: Seq[(String, Ordering[WorkerPushCostUIData], Boolean)] = Seq(
    column("Worker")(_.workerId),
    column("Push Bytes", defaultDesc = true)(_.pushBytes),
    column("Push Count", defaultDesc = true)(_.pushCount),
    column("Total Push RTT", defaultDesc = true)(_.totalPushRttNs),
    optColumn("Avg Push RTT", defaultDesc = true) { w =>
      if (w.pushCount > 0L) Some(w.totalPushRttNs.toDouble / w.pushCount.toDouble) else None
    },
    column("Primary Congested", defaultDesc = true)(_.primaryCongestedCount),
    column("Replica Congested", defaultDesc = true)(_.replicaCongestedCount),
    column("Push Failures", defaultDesc = true)(_.failureCount))

  def renderRowsOnly(): Seq[Node] = tableWithWrapper()

  override def row(w: WorkerPushCostUIData): Seq[Node] = {
    val (workerText, workerTip) = ShuffleStatusFormatter.workerDisplay(w.workerId)
    val avgRtt =
      if (w.pushCount > 0L) f"${w.totalPushRttNs.toDouble / w.pushCount.toDouble / 1e6}%.2f ms"
      else "N/A"
    <tr>
      <td title={workerTip}>{workerText}</td>
      <td>{Utils.bytesToString(w.pushBytes)}</td>
      <td>{w.pushCount}</td>
      <td>{Utils.msDurationToString(TimeUnit.NANOSECONDS.toMillis(w.totalPushRttNs))}</td>
      <td>{avgRtt}</td>
      <td>{w.primaryCongestedCount}</td>
      <td>{w.replicaCongestedCount}</td>
      {
      if (w.failureCount > 0L && w.lastFailureReason.nonEmpty)
        <td class="text-danger" title={w.lastFailureReason}>{w.failureCount}</td>
      else if (w.failureCount > 0L)
        <td class="text-warning">{w.failureCount}</td>
      else <td>{w.failureCount}</td>
    }
    </tr>
  }
}

private[ui] object PushCostByWorkerTable {
  val SortColumnNames: Seq[String] = Seq(
    "Worker",
    "Push Bytes",
    "Push Count",
    "Total Push RTT",
    "Avg Push RTT",
    "Primary Congested",
    "Replica Congested",
    "Push Failures")
}

private[ui] class FetchCostByWorkerTable(
    parent: CelebornUITab,
    request: HttpServletRequest,
    otherTableParameters: Seq[(String, String)],
    sharedFilterParameters: Seq[(String, String)],
    allRows: Seq[WorkerFetchCostUIData])
  extends CelebornPagedTable[WorkerFetchCostUIData](
    parent,
    request,
    "fetchCost",
    CelebornShufflePage.WorkerCostSectionId,
    otherTableParameters,
    defaultSortColumn = Some("Fetch Bytes"),
    defaultDescending = true,
    defaultOpen = true) {

  override protected val filterParameters: Seq[(String, String)] = sharedFilterParameters
  override protected val visibleRows: Seq[WorkerFetchCostUIData] = allRows

  override protected val columns: Seq[(String, Ordering[WorkerFetchCostUIData], Boolean)] = Seq(
    column("Worker")(_.workerId),
    column("Chunk Count", defaultDesc = true)(_.chunkCount),
    column("Fetch Bytes", defaultDesc = true)(_.fetchBytes),
    column("Total RTT", defaultDesc = true)(_.totalRttNs),
    optColumn("Avg RTT", defaultDesc = true) { w =>
      if (w.chunkCount > 0L) Some(w.totalRttNs.toDouble / w.chunkCount.toDouble) else None
    },
    column("Max RTT", defaultDesc = true)(_.maxRttNs))

  def renderRowsOnly(): Seq[Node] = tableWithWrapper()

  override def row(w: WorkerFetchCostUIData): Seq[Node] = {
    val (workerText, workerTip) = ShuffleStatusFormatter.fetchWorkerDisplay(w.workerId)
    val avgRtt =
      if (w.chunkCount > 0L) f"${w.totalRttNs.toDouble / w.chunkCount.toDouble / 1e6}%.2f ms"
      else "N/A"
    <tr>
      <td title={workerTip}>{workerText}</td>
      <td>{w.chunkCount}</td>
      <td>{Utils.bytesToString(w.fetchBytes)}</td>
      <td>{Utils.msDurationToString(TimeUnit.NANOSECONDS.toMillis(w.totalRttNs))}</td>
      <td>{avgRtt}</td>
      <td>{Utils.msDurationToString(TimeUnit.NANOSECONDS.toMillis(w.maxRttNs))}</td>
    </tr>
  }
}

private[ui] object FetchCostByWorkerTable {
  val SortColumnNames: Seq[String] = Seq(
    "Worker",
    "Chunk Count",
    "Fetch Bytes",
    "Total RTT",
    "Avg RTT",
    "Max RTT")
}
