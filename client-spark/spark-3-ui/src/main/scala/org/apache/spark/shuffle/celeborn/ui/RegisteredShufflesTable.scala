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

import scala.xml.{Node, Text}

import org.apache.spark.shuffle.celeborn.{RegisteredShuffleRow, ShuffleReviveUIData, ShuffleWriteStatsUIData}
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.ui.UIUtils
import org.apache.spark.util.Utils

private[ui] class RegisteredShufflesTable(
    parent: CelebornUITab,
    request: HttpServletRequest,
    otherTableParameters: Seq[(String, String)],
    sharedFilterParameters: Seq[(String, String)],
    sparkShuffleIdFilter: Option[Int],
    invalidShuffleIdFilter: Boolean,
    statusFilter: Option[String],
    allRows: Seq[RegisteredShuffleRow],
    writeStats: Map[Int, ShuffleWriteStatsUIData],
    revivesByShuffle: Map[Int, ShuffleReviveUIData])
  extends CelebornPagedTable[RegisteredShuffleRow](
    parent,
    request,
    "registered",
    "aggregated-celebornRegisteredShuffles",
    otherTableParameters,
    defaultSortColumn = Some("Spark Shuffle ID"),
    defaultDescending = true,
    defaultOpen = true) {

  override protected val filterParameters: Seq[(String, String)] = sharedFilterParameters

  private val stagePath =
    SparkUiCompat.safeBaseUri(request, parent.basePath, "/stages/stage/")
  private val revivesAnchor = "#aggregated-celebornRevives"

  override protected val columns: Seq[(String, Ordering[RegisteredShuffleRow], Boolean)] = Seq(
    optColumn(RegisteredShufflesTable.StageColumnName)(_.stage.map(s => (s.stageId, s.attempt))),
    column("Spark Shuffle ID", defaultDesc = true)(_.appShuffleId),
    column("Mode") { row => row.registration.exists(_.fallback) },
    optColumn("Celeborn Shuffle ID", defaultDesc = true)(_.shuffleId),
    optColumn("Mappers", defaultDesc = true)(_.registration.map(_.mappers)),
    optColumn("Partitions", defaultDesc = true)(_.registration.map(_.partitions)),
    optColumn("Workers", defaultDesc = true)(_.assignment.map(_.workers)),
    optColumn("Reserved Slots", defaultDesc = true)(_.assignment.map(_.slots)),
    optColumn("Write / Ratio", defaultDesc = true) { row =>
      writeStatForRow(row).map(_.compressedBytes)
    },
    optColumn("Revives", defaultDesc = true) { row =>
      row.shuffleId.map(id => revivesByShuffle.get(id).map(_.totalRevives).getOrElse(0L))
    },
    column("Fetch Status") { row => ShuffleStatusFormatter.fetchStatusView(row).sortRank })

  private val afterFilterRows =
    if (invalidShuffleIdFilter) Seq.empty
    else allRows.filter { row =>
      sparkShuffleIdFilter.forall(_ == row.appShuffleId) &&
      statusFilter.forall { label =>
        ShuffleStatusFormatter.fetchStatusView(row).label == label
      }
    }

  override protected val visibleRows: Seq[RegisteredShuffleRow] = afterFilterRows

  private val isFiltered =
    sparkShuffleIdFilter.isDefined || statusFilter.isDefined || invalidShuffleIdFilter

  def render(): Seq[Node] = {
    val formContent = filterForm
    val banner =
      if (invalidShuffleIdFilter) {
        <p class="text-warning">Enter a non-negative Spark shuffle ID.</p>
      } else if (isFiltered) {
        <p class="text-info">Filtered shuffles. Click Filter with empty fields to clear.</p>
      } else {
        Seq.empty
      }
    val body =
      if (invalidShuffleIdFilter) {
        <div>{formContent}{banner}<p class="text-muted">No matching shuffles.</p></div>
      } else if (visibleRows.isEmpty) {
        <div>{formContent}
          <p>{countSummary(allRows.size, 0, isFiltered)}</p>
          {banner}
          <p class="text-muted">{
          if (isFiltered) "No matching shuffles."
          else "No registered shuffle details recorded."
        }</p>
        </div>
      } else {
        <div>{formContent}
          <p>{countSummary(allRows.size, visibleRows.size, isFiltered)}</p>
          {banner}
          {tableWithWrapper()}
        </div>
      }
    renderSection(
      "Registered Shuffles",
      forceOpen = isFiltered,
      note =
        Seq("Mappers/partitions, slot reservations (primary + replica), compressed write / ratio, revive count and fetch status per shuffle/stage. Default sort is Spark Shuffle ID descending.")) {
      body
    }
  }

  private def filterForm: Node = {
    val hiddenFields = (otherTableParameters ++ sortParameters).map { case (name, value) =>
      <input type="hidden" name={name} value={value}/>
    }
    val statusOptions =
      <option value="">All</option> +: ShuffleStatusFormatter.FilterableStatusLabels.map { label =>
        if (statusFilter.contains(label)) <option value={label} selected="selected">{label}</option>
        else <option value={label}>{label}</option>
      }
    <form action={s"$base#$section"} method="get">
      {hiddenFields}
      <input type="hidden" name="registered.page" value="1"/>
      <div>
        <label for="registered-spark-shuffle-id" style="margin-right: 6px;">Spark Shuffle ID</label>
        <input id="registered-spark-shuffle-id" type="number" min="0" name="sparkShuffleId"
               class="form-control form-control-sm"
               style="display:inline-block;width:120px;margin-right:10px;"
               value={sparkShuffleIdFilter.map(_.toString).getOrElse("")}/>
        <label for="registered-fetch-status" style="margin-right: 6px;">Fetch Status</label>
        <select id="registered-fetch-status" name="fetchStatus"
                class="form-control form-select form-control-sm"
                style="display:inline-block;width:auto;margin-right:10px;">
          {statusOptions}
        </select>
        <button type="submit" class="btn btn-outline-secondary btn-sm">Filter</button>
      </div>
    </form>
  }

  private def writeStatForRow(row: RegisteredShuffleRow): Option[ShuffleWriteStatsUIData] =
    row.shuffleId.flatMap(id => writeStats.get(id))

  override def row(value: RegisteredShuffleRow): Seq[Node] = {
    val stageNode = value.stage.map { s =>
      val label = Text(s"${s.stageId}-${s.attempt}")
      if (parent.store.hasStageAttempt(s.stageId, s.attempt)) {
        <a href={s"$stagePath?id=${s.stageId}&attempt=${s.attempt}"}>{label}</a>
      } else {
        label
      }
    }.getOrElse[Node](Text("-"))
    val registration = value.registration
    val fallback = registration.exists(_.fallback)
    val rerun = registration.exists(_.stageRerun)
    val modeText = if (fallback) "Spark Fallback" else "Celeborn"
    val modeClass = if (fallback) "text-warning" else ""
    val slotsNode = value.assignment.filter(_.workers > 0) match {
      case Some(a) =>
        val avg = a.slots.toDouble / a.workers
        val avgText = f"$avg%.1f"
        val tip = s"Total primary+replica slots; per-worker min / avg / max = " +
          s"${a.minWorkerSlots} / $avgText / ${a.maxWorkerSlots}"
        <td title={tip}>
          <div>{a.slots}</div>
          <div class="text-muted"><small>{a.minWorkerSlots} / {avgText} / {a.maxWorkerSlots}</small></div>
        </td>
      case None =>
        <td>-</td>
    }
    val writeNode =
      writeStatForRow(value).filter(w => w.compressedBytes > 0L || w.uncompressedBytes > 0L) match {
        case Some(w) =>
          val ratio =
            ShuffleStatusFormatter.compressionRatioString(w.uncompressedBytes, w.compressedBytes)
          val tip = s"Compressed: ${Utils.bytesToString(w.compressedBytes)}, " +
            s"uncompressed: ${Utils.bytesToString(w.uncompressedBytes)}, " +
            s"accepted mappers reported: ${w.reportedMappers}"
          <td title={tip}>{s"${Utils.bytesToString(w.compressedBytes)} ($ratio)"}</td>
        case None => <td>-</td>
      }
    val reviveCount =
      value.shuffleId.flatMap(id => revivesByShuffle.get(id)).map(_.totalRevives).getOrElse(0L)
    val reviveNode =
      if (value.shuffleId.isEmpty) <td>-</td>
      else if (reviveCount > 0L) {
        <td class="text-warning" title="Click to view revives details">
          <a href={revivesAnchor}><strong>{reviveCount}</strong></a>
        </td>
      } else <td class="text-muted">0</td>
    val statusView = ShuffleStatusFormatter.fetchStatusView(value)
    val statusNode =
      if (statusView.tooltip.nonEmpty) {
        <td class={statusView.cssClass} title={statusView.tooltip}>{statusView.label}</td>
      } else {
        <td class={statusView.cssClass}>{statusView.label}</td>
      }

    <tr>
      <td>{stageNode}</td>
      <td>{value.appShuffleId}</td>
      {
      if (rerun && !fallback)
        <td class={modeClass} title="Stage Rerun supported for this shuffle">{modeText}</td>
      else <td class={modeClass}>{modeText}</td>
    }
      <td>{value.shuffleId.map(_.toString).getOrElse("-")}</td>
      <td>{registration.map(_.mappers.toString).getOrElse("-")}</td>
      <td>{registration.map(_.partitions.toString).getOrElse("-")}</td>
      <td>{value.assignment.map(_.workers.toString).getOrElse("-")}</td>
      {slotsNode}
      {writeNode}
      {reviveNode}
      {statusNode}
    </tr>
  }
}

private[ui] object RegisteredShufflesTable {
  final val StageColumnName = "Stage Id - Attempt"
  val SortColumnNames: Seq[String] = Seq(
    StageColumnName,
    "Spark Shuffle ID",
    "Mode",
    "Celeborn Shuffle ID",
    "Mappers",
    "Partitions",
    "Workers",
    "Reserved Slots",
    "Write / Ratio",
    "Revives",
    "Fetch Status")
}
