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

import scala.xml.{Node, Text}

import org.apache.spark.shuffle.celeborn.{ShufflePerfReadUIData, ShuffleWriteTimingTotals}
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.util.Utils

private[ui] case class ShufflePerfRow(
    shuffleId: Int,
    appShuffleId: Int,
    writeTotals: Option[ShuffleWriteTimingTotals],
    readStat: Option[ShufflePerfReadUIData]) {

  def readActiveTimeNs: Option[Long] =
    readStat.map(r => r.chunkWaitTimeNs + r.decompressTimeNs + r.copyTimeNs)

  def readSpeedMiBps: Option[Double] =
    for {
      r <- readStat
      activeNs <- readActiveTimeNs if activeNs > 0L
    } yield r.readBytes.toDouble / (1024.0 * 1024.0) / (activeNs.toDouble / 1e9)
}

private[ui] class ShufflePerformanceTable(
    parent: CelebornUITab,
    request: HttpServletRequest,
    otherTableParameters: Seq[(String, String)],
    sharedFilterParameters: Seq[(String, String)],
    allRows: Seq[ShufflePerfRow],
    sparkShuffleIdFilter: Option[Int],
    invalidShuffleIdFilter: Boolean)
  extends CelebornPagedTable[ShufflePerfRow](
    parent,
    request,
    "perf",
    CelebornShufflePage.ShufflePerfSectionId,
    otherTableParameters,
    defaultSortColumn = Some("Spark Shuffle ID"),
    defaultDescending = true,
    defaultOpen = true) {

  override protected val filterParameters: Seq[(String, String)] = sharedFilterParameters

  override protected val columns: Seq[(String, Ordering[ShufflePerfRow], Boolean)] = Seq(
    column("App Shuffle ID", defaultDesc = true)(_.appShuffleId),
    column("Celeborn Shuffle ID", defaultDesc = true)(_.shuffleId),
    optColumn("Serialize Time", defaultDesc = true)(_.writeTotals.map(_.serializeTimeNs)),
    optColumn("Copy Time", defaultDesc = true)(_.writeTotals.map(_.copyTimeNs)),
    optColumn("Write Queue Wait", defaultDesc = true)(_.writeTotals.map(_.queueWaitTimeNs)),
    optColumn("Background Compress", defaultDesc = true)(_.writeTotals.map(_.compressTimeNs)),
    optColumn("Max Push RTT", defaultDesc = true)(_.writeTotals.map(_.maxPushRttNs)),
    optColumn("Slow Pushes", defaultDesc = true)(_.writeTotals.map(_.slowPushCount)),
    optColumn("Read Bytes", defaultDesc = true)(_.readStat.map(_.readBytes)),
    optColumn("Read Active Time", defaultDesc = true)(_.readActiveTimeNs),
    optColumn("Read Speed", defaultDesc = true)(_.readSpeedMiBps))

  override protected val visibleRows: Seq[ShufflePerfRow] =
    if (invalidShuffleIdFilter) Seq.empty
    else allRows.filter(row => sparkShuffleIdFilter.forall(_ == row.appShuffleId))

  private val isFiltered =
    sparkShuffleIdFilter.isDefined || invalidShuffleIdFilter

  def renderRowsOnly(): Seq[Node] =
    if (visibleRows.isEmpty) {
      Seq(<p class="text-muted">{
        if (isFiltered) "No per-shuffle performance rows match the current Spark Shuffle ID filter."
        else
          "No per-shuffle performance metrics reported yet. Metrics are flushed periodically (every 30s)."
      }</p>)
    } else {
      Seq(<p>{
        countSummary(allRows.size, visibleRows.size, isFiltered) +
          (if (isFiltered) " Click Filter in Registered Shuffles with empty fields to clear."
           else "")
      }</p>) ++ tableWithWrapper()
    }

  override def row(r: ShufflePerfRow): Seq[Node] = {
    val base =
      SparkUiCompat.safeBaseUri(request, parent.basePath, s"/${parent.prefix}/")
    val href = s"$base?sparkShuffleId=${r.appShuffleId}#${CelebornShufflePage.RegisteredSectionId}"
    val wt = r.writeTotals
    val slowPushesCell = wt match {
      case Some(t) if t.slowPushCount > 0L =>
        <td class="text-warning" title="Pushes exceeding the configured slowPush threshold">{
          t.slowPushCount
        }</td>
      case Some(t) => <td>{t.slowPushCount}</td>
      case None => <td>-</td>
    }
    val readSpeedNode: Node = r.readStat match {
      case None => <td>-</td>
      case Some(_) =>
        r.readSpeedMiBps match {
          case Some(v) => <td>{f"$v%.2f MiB/s"}</td>
          case None => <td>N/A</td>
        }
    }
    val readTip = "Celeborn input stream bytes (covers remote, local and DFS reads)"
    val readActiveTip =
      "Sum of non-overlapping Chunk Wait + Decompress + Copy times (excludes overlapping deserialize timing)"

    <tr>
      <td><a href={href} title="Filter Registered Shuffles by this Spark Shuffle ID">{
      r.appShuffleId
    }</a></td>
      <td>{r.shuffleId}</td>
      <td>{optDuration(wt.map(_.serializeTimeNs))}</td>
      <td>{optDuration(wt.map(_.copyTimeNs))}</td>
      <td>{optDuration(wt.map(_.queueWaitTimeNs))}</td>
      <td>{optDuration(wt.map(_.compressTimeNs))}</td>
      <td>{optDuration(wt.map(_.maxPushRttNs))}</td>
      {slowPushesCell}
      <td title={readTip}>{r.readStat.map(s => Utils.bytesToString(s.readBytes)).getOrElse("-")}</td>
      <td title={readActiveTip}>{r.readActiveTimeNs.map(nsDuration).getOrElse("-")}</td>
      {readSpeedNode}
    </tr>
  }

  private def nsDuration(ns: Long): String =
    Utils.msDurationToString(TimeUnit.NANOSECONDS.toMillis(math.max(0L, ns)))

  private def optDuration(ns: Option[Long]): Text =
    Text(ns.map(nsDuration).getOrElse("-"))
}

private[ui] object ShufflePerformanceTable {
  val SortColumnNames: Seq[String] = Seq(
    "App Shuffle ID",
    "Celeborn Shuffle ID",
    "Serialize Time",
    "Copy Time",
    "Write Queue Wait",
    "Background Compress",
    "Max Push RTT",
    "Slow Pushes",
    "Read Bytes",
    "Read Active Time",
    "Read Speed")
}
