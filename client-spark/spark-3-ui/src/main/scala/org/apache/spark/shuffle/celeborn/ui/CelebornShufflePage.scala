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

import java.text.SimpleDateFormat
import java.util.Date

import scala.util.Try
import scala.util.control.NonFatal
import scala.xml.{Node, Text}

import org.apache.spark.internal.Logging
import org.apache.spark.shuffle.celeborn.{CelebornHealthUIData, CelebornStatusStore, RegisteredShuffleRow, ShuffleCommitUIData, ShuffleReviveUIData}
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.ui.{UIUtils, WebUIPage}
import org.apache.spark.util.Utils

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus

private case class WorkerReviveRow(
    worker: String,
    softSplits: Int,
    hardSplits: Int,
    failureCauses: Seq[(String, Int)]) {
  def pushFailures: Int = failureCauses.map(_._2).sum
  def total: Int = softSplits + hardSplits + pushFailures
}

private[celeborn] class CelebornShufflePage(parent: CelebornUITab)
  extends WebUIPage("") with Logging {

  import CelebornShufflePage._

  private val store: CelebornStatusStore = parent.store

  override def render(request: HttpServletRequest): Seq[Node] = {
    try {
      renderBody(request)
    } catch {
      case NonFatal(e) => renderErrorPage(request, e)
      case e: LinkageError => renderErrorPage(request, e)
    }
  }

  private def renderHeaderSafely(request: HttpServletRequest, content: Seq[Node]): Seq[Node] =
    Try(SparkUiCompat.headerSparkPage(request, "Celeborn Shuffle", content, parent))
      .getOrElse(content)

  private def renderErrorPage(request: HttpServletRequest, e: Throwable): Seq[Node] = {
    logWarning("Failed to render Celeborn Shuffle page", e)
    val content =
      <div class="row">
        <div class="col-12">
          <h4><strong>Celeborn Shuffle</strong></h4>
          <div class="alert alert-danger">
            <pre>Failed to render the Celeborn page: {String.valueOf(e.getMessage)}</pre>
          </div>
        </div>
      </div>
    renderHeaderSafely(request, Seq(content))
  }

  private def renderBody(request: HttpServletRequest): Seq[Node] = {
    val taskInfo = store.aggregatedTaskInfo()
    val allRows = store.registeredShuffles()
    val writeStats = store.shuffleWriteStats()
    val shuffleRevives = store.shuffleRevives()
    val commits = store.shuffleCommits()
    val properties = store.celebornProperties()
    val buildInfo = store.buildInfo()
    val workerSlots = store.workerSlots()
    val activeWorkerSlots = store.activeWorkerSlots()
    val workerRevivesOpt = store.workerRevives()
    val healthOpt = store.health()
    val effectiveConfOpt = store.effectiveConf()
    val writeTimingTotalsOpt = store.shuffleWriteTimingTotals()
    val readTimingTotalsOpt = store.shuffleReadTimingTotals()
    val shufflePerfWrites = store.shufflePerfWrites()
    val shufflePerfReads = store.shufflePerfReads()
    val workerPushCosts = store.workerPushCosts()
    val workerFetchCosts = store.workerFetchCosts()
    val perfMetaOpt = store.shufflePerfMeta()

    val hasShuffleParam = CelebornPagedTable.hasShuffleIdFilterParam(request)
    val sparkShuffleIdFilter = CelebornPagedTable.normalizedShuffleIdParam(request)
    val invalidShuffleId = hasShuffleParam && sparkShuffleIdFilter.isEmpty
    val rawStatusFilter = Option(request.getParameter("fetchStatus")).map(_.trim).filter(_.nonEmpty)
    val statusFilter =
      rawStatusFilter.filter(ShuffleStatusFormatter.FilterableStatusLabels.contains)

    val sharedFilterParameters =
      sparkShuffleIdFilter.map(id => Seq("sparkShuffleId" -> id.toString)).getOrElse(Seq.empty) ++
        statusFilter.map(s => Seq("fetchStatus" -> s)).getOrElse(Seq.empty)

    // Normalized cross-table pagination/sort parameters so links never propagate invalid values.
    def othersFor(prefix: String): Seq[(String, String)] = {
      val all = Seq(
        "registered" -> RegisteredShufflesTable.SortColumnNames,
        "commits" -> CommitInfosTable.SortColumnNames,
        "revivesShuffle" -> ShuffleRevivesTable.SortColumnNames,
        "perf" -> ShufflePerformanceTable.SortColumnNames,
        "pushCost" -> PushCostByWorkerTable.SortColumnNames,
        "fetchCost" -> FetchCostByWorkerTable.SortColumnNames).flatMap { case (p, cols) =>
        CelebornPagedTable.normalizedTableParameters(request, p, cols)
      }
      all.filter { case (k, _) => !k.startsWith(s"$prefix.") }
    }

    val revivesByShuffle = shuffleRevives.map(r => r.shuffleId -> r).toMap
    val sections = Seq(
      overviewSection(taskInfo, healthOpt, workerSlots, activeWorkerSlots, writeStats),
      new RegisteredShufflesTable(
        parent,
        request,
        othersFor("registered"),
        sharedFilterParameters,
        sparkShuffleIdFilter,
        invalidShuffleId,
        statusFilter,
        allRows,
        writeStats,
        revivesByShuffle).render(),
      shufflePerformanceSection(
        request,
        writeTimingTotalsOpt,
        readTimingTotalsOpt,
        shufflePerfWrites,
        shufflePerfReads,
        perfMetaOpt,
        sparkShuffleIdFilter,
        invalidShuffleId,
        othersFor("perf"),
        sharedFilterParameters),
      workerCostSection(
        request,
        workerPushCosts,
        workerFetchCosts,
        othersFor("pushCost"),
        othersFor("fetchCost"),
        sharedFilterParameters),
      revivesSection(
        request,
        workerRevivesOpt,
        shuffleRevives,
        sparkShuffleIdFilter,
        invalidShuffleId,
        othersFor("revivesShuffle"),
        sharedFilterParameters),
      new CommitInfosTable(
        parent,
        request,
        othersFor("commits"),
        sharedFilterParameters,
        sparkShuffleIdFilter,
        commits).render(),
      workersSection(workerSlots, activeWorkerSlots, healthOpt),
      configSection(properties.info, buildInfo.info, effectiveConfOpt))

    val navAndAlerts = Seq(anchorNav(), alertBanners(healthOpt, allRows))
    val content =
      Seq(<div id="celeborn-page-root">{navAndAlerts}{sections}{
        CelebornUiCollapsible.script()
      }</div>)
    SparkUiCompat.headerSparkPage(request, "Celeborn Shuffle", content, parent)
  }

  private def anchorNav(): Node = {
    val links = Seq(
      "Overview" -> s"#$OverviewSectionId",
      "Registered Shuffles" -> s"#$RegisteredSectionId",
      "Shuffle Performance" -> s"#$ShufflePerfSectionId",
      "Push & Fetch Cost" -> s"#$WorkerCostSectionId",
      "Revives & Push Health" -> s"#$RevivesSectionId",
      "Commit Infos" -> s"#$CommitSectionId",
      "Workers & Slots" -> s"#$WorkersSectionId",
      "Config & Build" -> s"#$ConfigSectionId")
    <div class="celeborn-anchor-nav" style="margin-bottom: 12px;">
      {
      links.map { case (label, href) =>
        <span style="margin-right: 10px;"><a href={href}>{label}</a></span>
      }
    }
      <span style="float: right;">
        <a href="#" id="celeborn-expand-all" class="btn btn-outline-secondary btn-sm">Expand all</a>
        <a href="#" id="celeborn-collapse-all" class="btn btn-outline-secondary btn-sm"
           style="margin-left: 6px;">Collapse all</a>
      </span>
      <div style="clear: both;"></div>
    </div>
  }

  private def alertBanners(
      healthOpt: Option[CelebornHealthUIData],
      allRows: Seq[RegisteredShuffleRow]): Seq[Node] = {
    val alerts = Seq.newBuilder[Node]
    healthOpt.foreach { h =>
      if (!h.quotaAvailable) {
        alerts += <div class="alert alert-danger"><strong>Storage quota exceeded:</strong>{" "}{
          h.quotaReason
        }{" "}(<a href={s"#$OverviewSectionId"}>Overview</a>)</div>
      }
      if (h.heartbeatStatus != "SUCCESS") {
        val sinceSuccess =
          if (h.lastSuccessHeartbeatMs > 0L)
            UIUtils.formatDuration(math.max(0L, h.timestampMs - h.lastSuccessHeartbeatMs))
          else "N/A"
        alerts += <div class="alert alert-warning"><strong>Application heartbeat status: {
          h.heartbeatStatus
        }</strong> - time since last successful heartbeat: {sinceSuccess}.</div>
      }
      if (h.excludedWorkerCount > 0) {
        alerts += <div class="alert alert-warning"><strong>{
          h.excludedWorkerCount
        } Celeborn worker(s) excluded by client</strong> - <a href={
          s"#$WorkersSectionId"
        }>Workers &amp; Slots</a></div>
      }
    }
    val lostCount = allRows.count(_.fetchStatus.contains(FetchStatus.SHUFFLE_DATA_LOST))
    if (lostCount > 0) {
      alerts += <div class="alert alert-danger"><strong>{
        lostCount
      } shuffle row(s) report Shuffle data lost</strong> - filter Fetch Status in <a href={
        s"#$RegisteredSectionId"
      }>Registered Shuffles</a>.</div>
    }
    alerts.result()
  }

  private def overviewSection(
      taskInfo: org.apache.spark.shuffle.celeborn.AggregatedTaskInfoUIData,
      healthOpt: Option[CelebornHealthUIData],
      workerSlots: org.apache.spark.shuffle.celeborn.WorkerSlotsUIData,
      activeWorkerSlots: Map[String, Int],
      writeStats: Map[Int, org.apache.spark.shuffle.celeborn.ShuffleWriteStatsUIData])
      : Seq[Node] = {
    def mibps(bytes: Long, ms: Long): String =
      if (ms <= 0L) "N/A" else f"${bytes.toDouble / (1024.0 * 1024.0) / (ms.toDouble / 1000.0)}%.2f"
    def pct(part: Long, total: Long): String =
      if (total <= 0L) "N/A" else f"${part.toDouble * 100.0 / total.toDouble}%.1f%%"

    val writeBytes = taskInfo.shuffleWriteBytes
    val readBytes = taskInfo.shuffleReadBytes
    val writeMs = taskInfo.shuffleWriteTimeMs
    val readMs = taskInfo.shuffleFetchWaitTimeMs
    val shuffleTaskMs =
      if (taskInfo.shuffleTaskDurationMs > 0L) taskInfo.shuffleTaskDurationMs
      else taskInfo.taskDurationMs
    val useLegacyGlobalTotals =
      taskInfo.uncompressedShuffleBytes > 0L || taskInfo.compressedShuffleBytes > 0L
    val pushCompressed =
      if (useLegacyGlobalTotals) taskInfo.compressedShuffleBytes
      else writeStats.values.map(_.compressedBytes).sum
    val pushUncompressed =
      if (useLegacyGlobalTotals) taskInfo.uncompressedShuffleBytes
      else writeStats.values.map(_.uncompressedBytes).sum
    val ratio = ShuffleStatusFormatter.compressionRatioString(pushUncompressed, pushCompressed)
    val ratioDetail =
      if (pushUncompressed > 0L && pushCompressed > 0L) {
        s"${Utils.bytesToString(pushUncompressed)} / ${Utils.bytesToString(pushCompressed)} = $ratio"
      } else "N/A"

    val assignmentSummary =
      if (workerSlots.shuffles == 0L) "N/A"
      else {
        s"Shuffles: ${workerSlots.shuffles} | Workers: ${workerSlots.workerShuffles.size} | " +
          s"Lifetime Slots: ${workerSlots.workerSlots.values.map(_.toLong).sum}"
      }

    def kvCell(label: String, valueNode: Node): Seq[Node] =
      Seq(
        <th scope="row" style="width: 18%;">{label}</th>,
        <td style="width: 32%;">{valueNode}</td>)

    val healthRows: Seq[Node] = healthOpt match {
      case Some(h) =>
        val heartbeatNode =
          if (h.heartbeatStatus == "SUCCESS") <span class="text-success">{h.heartbeatStatus}</span>
          else <span class="text-danger">{h.heartbeatStatus}</span>
        val ageText =
          if (h.lastSuccessHeartbeatMs > 0L)
            UIUtils.formatDuration(math.max(0L, h.timestampMs - h.lastSuccessHeartbeatMs))
          else "N/A"
        val stale = h.heartbeatStatus != "SUCCESS" ||
          (h.heartbeatIntervalMs > 0L &&
            h.timestampMs - h.lastSuccessHeartbeatMs > 3L * h.heartbeatIntervalMs)
        val lastSuccessTime =
          if (h.lastSuccessHeartbeatMs > 0L) formatTs(h.lastSuccessHeartbeatMs) else "N/A"
        val lastSuccessNode =
          <span class={if (stale) "text-danger" else ""} title={
            s"Last successful heartbeat at $lastSuccessTime"
          }>{ageText} ago ({lastSuccessTime})</span>
        val quotaNode =
          if (h.quotaAvailable) <span class="text-success">Available</span>
          else <span class="text-danger">Exceeded: {h.quotaReason}</span>
        val excludedReasonsText = h.excludedWorkerReasons.values
          .groupBy(identity).map { case (k, v) => s"$k: ${v.size}" }.toSeq.sorted.mkString(", ")
        val workersNode =
          if (h.excludedWorkerCount > 0) <span class="text-warning" title={excludedReasonsText}>{
            s"${h.allocatedWorkerCount} / ${h.excludedWorkerCount} / ${h.shuttingWorkerCount}"
          } ({h.excludedWorkerCount} excluded)</span>
          else <span>{
            s"${h.allocatedWorkerCount} / ${h.excludedWorkerCount} / ${h.shuttingWorkerCount}"
          }</span>
        val fallbackReasonsTable =
          if (h.fallbackTotals.nonEmpty) {
            val sorted = h.fallbackTotals.toSeq.sortBy { case (k, v) => (-v, k) }
            Seq(
              <h5 style="margin-top: 10px;">Fallback by Policy Reason</h5>,
              <table class="table table-bordered table-sm" style="max-width: 720px;">
                <thead><tr><th>Policy</th><th>Count</th></tr></thead>
                <tbody>{
                sorted.map { case (policy, count) =>
                  val (label, tip) = ShuffleStatusFormatter.fallbackPolicyLabel(policy)
                  <tr><td title={tip}>{label}</td><td>{count}</td></tr>
                }
              }</tbody>
              </table>)
          } else Seq.empty[Node]
        Seq(
          <tr><th colspan="4" style="background-color: rgba(0,0,0,0.03);">Cluster &amp; Client Health</th></tr>,
          <tr>{kvCell("Last Heartbeat Status", heartbeatNode)}{
            kvCell("Time Since Last Success", lastSuccessNode)
          }</tr>,
          <tr>{kvCell("Storage Quota", quotaNode)}{
            kvCell("Workers (allocated / excluded / shutting)", workersNode)
          }</tr>,
          <tr>
            {
            kvCell(
              "Registered Shuffles on Master",
              if (h.registeredShufflesOnMaster >= 0)
                <span>{h.registeredShufflesOnMaster}</span>
              else <span>N/A</span>)
          }
            {
            kvCell(
              "Fallback Shuffles (tracked Spark IDs)",
              fallbackCountNode(taskInfo.fallbackShuffleCount))
          }
          </tr>) ++ Seq(<tr><td colspan="4" style="border: none; padding: 0;">{
          fallbackReasonsTable
        }</td></tr>)
      case None =>
        Seq(
          <tr><th colspan="4" style="background-color: rgba(0,0,0,0.03);">Cluster &amp; Client Health</th></tr>,
          <tr>{
            kvCell(
              "Health / Quota / Workers",
              <span class="text-muted">N/A (not reported in this event log, or application heartbeat has not run yet)</span>)
          }{
            kvCell(
              "Fallback Shuffles (tracked Spark IDs)",
              fallbackCountNode(taskInfo.fallbackShuffleCount))
          }</tr>)
    }

    val metricTable =
      <table class="table table-bordered table-sm">
        <tbody>
          <tr>
            {
        kvCell(
          "Celeborn Push (compressed)",
          <span>{Utils.bytesToString(pushCompressed)}</span>)
      }
            {kvCell("Compression Ratio (uncompressed / compressed)", <span>{ratioDetail}</span>)}
          </tr>
          <tr>
            {
        kvCell("Task Shuffle Write (all attempts)", <span>{Utils.bytesToString(writeBytes)}</span>)
      }
            {
        kvCell(
          "Shuffle Write Time (task blocking)",
          <span>{
            s"${UIUtils.formatDuration(writeMs)} | ${mibps(writeBytes, writeMs)} MiB/s"
          }</span>)
      }
          </tr>
          <tr>
            {kvCell("Shuffle Read (wire bytes)", <span>{Utils.bytesToString(readBytes)}</span>)}
            {
        kvCell(
          "Fetch Wait Time (incl. stage-end/open-stream wait)",
          <span>{s"${UIUtils.formatDuration(readMs)} | ${mibps(readBytes, readMs)} MiB/s"}</span>)
      }
          </tr>
          <tr>
            {
        kvCell(
          "Shuffle Time Share (of shuffle-active task time)",
          <span>{
            s"${pct(writeMs + readMs, shuffleTaskMs)} (Write ${pct(writeMs, shuffleTaskMs)}, Read ${pct(readMs, shuffleTaskMs)})"
          }</span>)
      }
            {
        kvCell(
          "All Tasks Duration Sum",
          <span>{UIUtils.formatDuration(taskInfo.taskDurationMs)}</span>)
      }
          </tr>
          <tr>
            {kvCell("Shuffle Assignments (lifetime cumulative)", <span>{assignmentSummary}</span>)}
            {
        kvCell(
          "Active Reserved Slots (non-retired shuffles)",
          <span>{activeWorkerSlots.values.map(_.toLong).sum}</span>)
      }
          </tr>
          {healthRows}
        </tbody>
      </table>

    CelebornUiCollapsible.render(
      sectionId = OverviewSectionId,
      title = "Overview",
      open = true,
      forceOpen = false,
      note =
        Seq("Celeborn Push and Compression Ratio come from accepted MapperEnd write summaries (summed over retained per-shuffle summaries, or lifetime totals on legacy logs); Task Shuffle/Read metrics come from Spark task attempts. Speeds use binary MiB/s.")) {
      Seq(
        metricTable,
        <p class="text-muted">Slots include primary and replica locations. Lifetime counts accumulate over the application lifetime; Active Slots count non-retired shuffles (lifecycle data refreshed periodically).</p>)
    }
  }

  private def fallbackCountNode(count: Long): Node =
    if (count > 0L) <span class="text-warning">{count}</span> else <span>{count}</span>

  private def shufflePerformanceSection(
      request: HttpServletRequest,
      writeTimingTotalsOpt: Option[org.apache.spark.shuffle.celeborn.ShuffleWriteTimingTotals],
      readTimingTotalsOpt: Option[org.apache.spark.shuffle.celeborn.ShuffleReadTimingTotals],
      shufflePerfWrites: Map[Int, org.apache.spark.shuffle.celeborn.ShufflePerfWriteUIData],
      shufflePerfReads: Map[Int, org.apache.spark.shuffle.celeborn.ShufflePerfReadUIData],
      perfMetaOpt: Option[org.apache.spark.shuffle.celeborn.ShufflePerfMetaUIData],
      sparkShuffleIdFilter: Option[Int],
      invalidShuffleId: Boolean,
      othersForPerf: Seq[(String, String)],
      sharedFilterParameters: Seq[(String, String)]): Seq[Node] = {
    import org.apache.spark.shuffle.celeborn.ShuffleWriteTimingTotals

    val shuffleIds = (shufflePerfWrites.keySet ++ shufflePerfReads.keySet).toSeq.sorted
    val allPerfRows = shuffleIds.map { shuffleId =>
      val w = shufflePerfWrites.get(shuffleId)
      val r = shufflePerfReads.get(shuffleId)
      val appShuffleId = w.map(_.appShuffleId).orElse(r.map(_.appShuffleId)).getOrElse(shuffleId)
      ShufflePerfRow(shuffleId, appShuffleId, w.map(_.totals), r)
    }

    val perfExplicitParams =
      CelebornPagedTable.normalizedTableParameters(
        request,
        "perf",
        ShufflePerformanceTable.SortColumnNames).nonEmpty
    val forceOpen = perfExplicitParams || sparkShuffleIdFilter.isDefined || invalidShuffleId

    val disabledNotice: Seq[Node] =
      if (perfMetaOpt.exists(m => !m.collectionEnabled)) {
        Seq(<div class="alert alert-info">Extended performance metrics collection is disabled by <code>celeborn.client.spark.ui.enabled=false</code>. Core shuffle sections remain available.</div>)
      } else Seq.empty

    val writeTimesRows: Seq[(String, String, String, String)] = {
      val wt = writeTimingTotalsOpt.getOrElse(ShuffleWriteTimingTotals())
      val hasData = writeTimingTotalsOpt.isDefined
      def dur(ns: Long): String = if (hasData) formatNsDuration(ns) else "–"
      def cnt(n: Long): String = if (hasData) n.toString else "–"
      Seq(
        (
          "Serialize",
          dur(wt.serializeTimeNs),
          "–",
          "Time spent serializing records in writer.write0"),
        ("Copy", dur(wt.copyTimeNs), "–", "Time spent in direct writer buffer copy paths"),
        (
          "Queue Wait",
          dur(wt.queueWaitTimeNs),
          "–",
          "Time in DataPusher.addTask waiting for idle push buffers and queue space (excludes batch CRC computation)"),
        (
          "Background Compress",
          dur(wt.compressTimeNs),
          "–",
          "Time spent compressing push batches in pushOrMergeData"),
        (
          "Background Queue Stall",
          dur(wt.queueStallTimeNs),
          "–",
          "Measured sleep time when push tasks are queued but worker push allowance is throttled"),
        (
          "Background Inflight Wait",
          dur(wt.inflightWaitTimeNs),
          "–",
          "Measured sleep time spent waiting for in-flight request limits"),
        (
          "Drain Wait",
          dur(wt.drainWaitTimeNs),
          "–",
          "Measured sleep time spent draining in-flight requests at mapper end"),
        ("Max Push RTT", dur(wt.maxPushRttNs), "–", "Maximum successful push round-trip time"),
        (
          "Slow Push",
          "–",
          cnt(wt.slowPushCount),
          "Count of successful pushes exceeding celeborn.client.push.slowPush.threshold"))
    }

    val readTimesRows: Seq[(String, String, String, String)] = {
      val rt = readTimingTotalsOpt.getOrElse(
        org.apache.spark.shuffle.celeborn.ShuffleReadTimingTotals())
      val hasData = readTimingTotalsOpt.isDefined
      def dur(ns: Long): String = if (hasData) formatNsDuration(ns) else "–"
      def cnt(n: Long): String = if (hasData) n.toString else "–"
      Seq(
        (
          "Chunk Wait",
          dur(rt.chunkWaitTimeNs),
          "–",
          "Reducer poll wait time for fetched chunks (non-overlapping with decompress/copy)"),
        (
          "Decompress",
          dur(rt.decompressTimeNs),
          "–",
          "Time spent decompressing batches in CelebornInputStream"),
        (
          "Copy",
          dur(rt.copyTimeNs),
          "–",
          "Time spent copying raw bytes into caller buffers in CelebornInputStream.read"),
        ("Retry", "–", cnt(rt.retryCount), "Count of fetch retry attempts"),
        (
          "Retry Wait",
          dur(rt.retryWaitTimeNs),
          "–",
          "Measured sleep time spent in retry backoff waits"),
        (
          "Peer Switch",
          "–",
          cnt(rt.peerSwitchCount),
          "Count of switches from primary to replica fetch locations"),
        (
          "Exclude Attempts",
          "–",
          cnt(rt.excludeAttemptCount),
          "Count of failed fetch exclusion calls (not distinct excluded workers)"),
        (
          "Max Chunk RTT",
          dur(rt.maxChunkRttNs),
          "–",
          "Maximum remote worker chunk fetch round-trip time"),
        (
          "Slow Chunk",
          "–",
          cnt(rt.slowChunkCount),
          "Count of worker chunks exceeding celeborn.client.fetch.slowChunk.threshold"))
    }

    val perfTableBody = new ShufflePerformanceTable(
      parent,
      request,
      othersForPerf,
      sharedFilterParameters,
      allPerfRows,
      sparkShuffleIdFilter,
      invalidShuffleId).renderRowsOnly()

    val body = <div>
      {disabledNotice}
      <h5>Per-Shuffle Performance</h5>
      {perfTableBody}
      <div class="row" style="margin-top: 10px;">
        <div class="col-md-6">
          <h5>Shuffle Write Times</h5>
          {timesTable("shuffle-write-times-table", writeTimesRows)}
        </div>
        <div class="col-md-6">
          <h5>Shuffle Read Times</h5>
          {timesTable("shuffle-read-times-table", readTimesRows)}
        </div>
      </div>
      <p class="text-muted"><small>Accepted mappers (deduplicated by LifecycleManager) are included in write stats; cumulative write/read perf snapshots flush on shuffle commit, job end and every 30s. Read times cover non-overlapping input-stream points; Deserialize is intentionally not shown because stream deserialization nests chunk wait/decompress/copy and wrapping it breaks columnar serializers. Read stats reflect actual physical IO of closed streams, including partial reads from cancelled/failed attempts. Extended metrics are collected only when CelebornPlugin is enabled and celeborn.client.spark.ui.enabled is true.</small></p>
    </div>

    val titleSuffix =
      if (allPerfRows.isEmpty) Seq.empty[Node]
      else Seq(<small class="text-muted">{s" (${allPerfRows.size})"}</small>)

    CelebornUiCollapsible.render(
      sectionId = ShufflePerfSectionId,
      title = "Shuffle Performance",
      open = true,
      forceOpen = forceOpen,
      titleSuffix = titleSuffix,
      note =
        Seq("Per-shuffle write/read performance metrics, global write and read timing breakdowns. Write rows are keyed by physical Celeborn Shuffle ID with the Spark Shuffle ID resolved; Spark Shuffle ID filter from Registered Shuffles applies here too."))(
      body)
  }

  private def timesTable(id: String, rows: Seq[(String, String, String, String)]): Node = {
    val trs = rows.map { case (metric, duration, count, tip) =>
      <tr>
        <td title={tip}>{metric}</td>
        <td>{duration}</td>
        <td>{count}</td>
      </tr>
    }
    <div class="table-responsive">
      <table id={id} class="table table-bordered table-striped table-sm">
        <thead>
          <tr>
            <th>Metric</th>
            <th>Duration</th>
            <th>Count</th>
          </tr>
        </thead>
        <tbody>{trs}</tbody>
      </table>
    </div>
  }

  private def workerCostSection(
      request: HttpServletRequest,
      workerPushCosts: Seq[org.apache.spark.shuffle.celeborn.WorkerPushCostUIData],
      workerFetchCosts: Seq[org.apache.spark.shuffle.celeborn.WorkerFetchCostUIData],
      othersForPushCost: Seq[(String, String)],
      othersForFetchCost: Seq[(String, String)],
      sharedFilterParameters: Seq[(String, String)]): Seq[Node] = {
    val pushExplicit = CelebornPagedTable.normalizedTableParameters(
      request,
      "pushCost",
      PushCostByWorkerTable.SortColumnNames).nonEmpty
    val fetchExplicit = CelebornPagedTable.normalizedTableParameters(
      request,
      "fetchCost",
      FetchCostByWorkerTable.SortColumnNames).nonEmpty

    val pushBody =
      if (workerPushCosts.isEmpty) {
        <p class="text-muted">No per-worker push cost metrics recorded yet.</p>
      } else {
        new PushCostByWorkerTable(
          parent,
          request,
          othersForPushCost,
          sharedFilterParameters,
          workerPushCosts).renderRowsOnly()
      }

    val fetchBody =
      if (workerFetchCosts.isEmpty) {
        <p class="text-muted">No per-worker fetch cost metrics recorded yet.</p>
      } else {
        new FetchCostByWorkerTable(
          parent,
          request,
          othersForFetchCost,
          sharedFilterParameters,
          workerFetchCosts).renderRowsOnly()
      }

    CelebornUiCollapsible.render(
      sectionId = WorkerCostSectionId,
      title = "Push & Fetch Cost by Worker",
      open = pushExplicit || fetchExplicit,
      forceOpen = pushExplicit || fetchExplicit,
      titleSuffix = Seq(<small class="text-muted">{
        s" (${workerPushCosts.size} push / ${workerFetchCosts.size} fetch workers)"
      }</small>),
      note =
        Seq("Per-worker push/fetch byte volume, request counts and RTT, congestion responses and push failures. Worker cells show host:pushPort (push table) or host:fetchPort (fetch table); hover for rpc/push/fetch/replicate ports.")) {
      <div>
        <h5>Push Cost by Worker</h5>
        {pushBody}
        <p class="text-muted"><small>Push Count and Push Bytes count successful push responses (network attempts; split/congestion responses are not counted as successful bytes, congestion is counted separately). Push Failures count push attempt failure callbacks (including framework retries) with the last failure reason on hover. Unlike Revives &amp; Push Health, these are push event counts, not deduplicated revived partition counts.</small></p>
        <h5>Fetch Cost by Worker</h5>
        {fetchBody}
        <p class="text-muted"><small>Chunk Count and Fetch Bytes cover remote WorkerPartitionReader chunk responses. RTT is measured from fetchChunk submission to response callback arrival (includes client-side queueing and network transit). Local file reads and HDFS/S3/OSS DFS reads do not appear in this per-worker RTT table; their bytes and wait time are included in Shuffle Read Times and Per-Shuffle Read Bytes.</small></p>
      </div>
    }
  }

  private def formatNsDuration(ns: Long): String =
    Utils.msDurationToString(java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(math.max(0L, ns)))

  private def revivesSection(
      request: HttpServletRequest,
      workerRevivesOpt: Option[org.apache.spark.shuffle.celeborn.WorkerRevivesUIData],
      shuffleRevives: Seq[ShuffleReviveUIData],
      sparkShuffleIdFilter: Option[Int],
      invalidShuffleId: Boolean,
      othersForRevivesShuffle: Seq[(String, String)],
      sharedFilterParameters: Seq[(String, String)]): Seq[Node] = {
    val SoftSplit = "SOFT_SPLIT"
    val HardSplit = "HARD_SPLIT"
    val reviveRows =
      workerRevivesOpt.toSeq.flatMap(_.workerRevives.toSeq).map { case (worker, causes) =>
        WorkerReviveRow(
          worker,
          causes.getOrElse(SoftSplit, 0),
          causes.getOrElse(HardSplit, 0),
          (causes - SoftSplit - HardSplit).toSeq.sortBy { case (cause, n) => (-n, cause) })
      }.sortBy(row => (-row.total, row.worker))

    val softTotal = reviveRows.map(_.softSplits.toLong).sum
    val hardTotal = reviveRows.map(_.hardSplits.toLong).sum
    val otherTotal = reviveRows.map(_.pushFailures.toLong).sum
    val grandTotal = softTotal + hardTotal + otherTotal

    val titleSuffix =
      if (workerRevivesOpt.isEmpty) <small class="text-muted">{" (N/A - not reported)"}</small>
      else if (grandTotal > 0L) <small class="text-warning">{s" (Total: $grandTotal)"}</small>
      else <small class="text-muted">{" (0)"}</small>

    val summaryLine =
      if (workerRevivesOpt.isEmpty)
        <p class="text-muted">Revive counts: N/A (not reported by this client or shuffle manager).</p>
      else <p><strong>Summary: </strong>{
        s"Soft Split: $softTotal | Hard Split: $hardTotal | Push / Replica Failures: $otherTotal | Shuffles with Revives: ${shuffleRevives.size}"
      }</p>

    val workerTable =
      if (reviveRows.isEmpty) <p class="text-muted">No per-worker revives recorded.</p>
      else UIUtils.listingTable(
        Seq(
          "Worker",
          "Soft Split (Primary)",
          "Hard Split (Primary)",
          "Push / Replica Failures",
          "Failure Causes"),
        workerReviveRow,
        reviveRows,
        fixedWidth = true,
        headerClasses =
          Seq("sorttable_alpha") ++ Seq.fill(3)("sorttable_numeric") ++ Seq("sorttable_alpha"))

    val filteredShuffleRevives =
      if (invalidShuffleId) Seq.empty
      else shuffleRevives.filter(r =>
        sparkShuffleIdFilter.forall(id =>
          r.appShuffleId == id || (r.appShuffleId == r.shuffleId && r.shuffleId == id)))

    val shuffleTableBody =
      if (filteredShuffleRevives.isEmpty) {
        <p class="text-muted">{
          if (sparkShuffleIdFilter.isDefined || invalidShuffleId) "No matching shuffle revives."
          else "No per-shuffle revives recorded."
        }</p>
      } else {
        Seq(<p>{
          countReviveText(
            shuffleRevives.size,
            filteredShuffleRevives.size,
            sparkShuffleIdFilter.isDefined || invalidShuffleId)
        }</p>) ++
          new ShuffleRevivesTable(
            parent,
            request,
            othersForRevivesShuffle,
            sharedFilterParameters,
            filteredShuffleRevives,
            sparkShuffleIdFilter.isDefined || invalidShuffleId).renderRowsOnly()
      }

    CelebornUiCollapsible.render(
      sectionId = RevivesSectionId,
      title = "Revives & Push Health",
      open = grandTotal > 0L,
      forceOpen = false,
      titleSuffix = titleSuffix,
      note =
        Seq("Counts are revived partitions, not individual pushes; a partition revived again at a higher epoch counts again.")) {
      Seq(<div>{summaryLine}<h5>By Worker</h5>{workerTable}<h5>By Shuffle</h5>{
        shuffleTableBody
      }<p class="text-muted">Splits are counted against the primary worker, even when its replica triggered the split. Replica push failures are counted against the replica worker. Partitions revived again at higher epochs are counted again.</p></div>)
    }
  }

  private def countReviveText(retained: Int, shown: Int, filtered: Boolean): String =
    if (filtered) s"Showing $shown of $retained shuffles with revives (filtered)."
    else s"$retained shuffles with revives retained."

  private def workerReviveRow(row: WorkerReviveRow): Seq[Node] = {
    val (workerText, workerTip) = ShuffleStatusFormatter.workerDisplay(row.worker)
    val causes = row.failureCauses.map { case (cause, n) =>
      <div class="text-nowrap" title={cause}>{
        s"${ShuffleStatusFormatter.causeShortLabel(cause)}: $n"
      }</div>
    }
    <tr>
      <td title={workerTip}>{workerText}</td>
      <td>{row.softSplits}</td>
      <td>{row.hardSplits}</td>
      <td>{row.pushFailures}</td>
      <td>{causes}</td>
    </tr>
  }

  private def workersSection(
      workerSlots: org.apache.spark.shuffle.celeborn.WorkerSlotsUIData,
      activeWorkerSlots: Map[String, Int],
      healthOpt: Option[CelebornHealthUIData]): Seq[Node] = {
    val keys = (workerSlots.workerShuffles.keySet ++ workerSlots.workerSlots.keySet ++
      activeWorkerSlots.keySet ++ healthOpt.toSeq.flatMap(_.excludedWorkerReasons.keySet) ++
      healthOpt.toSeq.flatMap(_.shuttingWorkers.toSet)).toSeq.distinct.sortBy { k =>
      (-workerSlots.workerSlots.getOrElse(k, 0), k)
    }

    val rows = keys
    val header = Seq(
      "Worker",
      "Status",
      "Assigned Shuffles (Lifetime)",
      "Active Slots",
      "Lifetime Slots")
    val tableNode =
      if (rows.isEmpty) <p class="text-muted">No worker slot information recorded.</p>
      else UIUtils.listingTable(
        header,
        workerStatusRow(workerSlots, activeWorkerSlots, healthOpt),
        rows,
        fixedWidth = true,
        headerClasses =
          Seq("sorttable_alpha", "sorttable_alpha") ++ Seq.fill(3)("sorttable_numeric"))

    CelebornUiCollapsible.render(
      sectionId = WorkersSectionId,
      title = "Workers & Slots",
      open = false,
      titleSuffix = <small class="text-muted">{s" (${rows.size} workers)"}</small>,
      note =
        Seq("Worker cell shows host:pushPort (hover for rpc/push/fetch/replicate ports). Lifetime values accumulate primary+replica slots over all assigned shuffles; Active Slots cover non-retired shuffles.")) {
      Seq(<div>{tableNode}</div>)
    }
  }

  private def workerStatusRow(
      workerSlots: org.apache.spark.shuffle.celeborn.WorkerSlotsUIData,
      activeWorkerSlots: Map[String, Int],
      healthOpt: Option[CelebornHealthUIData])(key: String): Seq[Node] = {
    val (text, tip) = ShuffleStatusFormatter.workerDisplay(key)
    val statusNode = healthOpt match {
      case Some(h) if h.excludedWorkerReasons.contains(key) =>
        val reason = h.excludedWorkerReasons(key)
        val ts = h.excludedWorkerTimestampsMs.get(key).map(formatTs).getOrElse("N/A")
        <td class="text-danger" title={s"Excluded at $ts"}>{s"Excluded: $reason"}</td>
      case Some(h) if h.shuttingWorkers.contains(key) =>
        <td class="text-warning">Shutting</td>
      case Some(_) => <td class="text-success">Active</td>
      case None => <td class="text-muted">-</td>
    }
    Seq(
      <tr>
        <td title={tip}>{text}</td>
        {statusNode}
        <td>{workerSlots.workerShuffles.getOrElse(key, 0)}</td>
        <td>{activeWorkerSlots.getOrElse(key, 0)}</td>
        <td>{workerSlots.workerSlots.getOrElse(key, 0)}</td>
      </tr>)
  }

  private def configSection(
      explicitProps: Seq[(String, String)],
      buildInfo: Seq[(String, String)],
      effectiveConfOpt: Option[org.apache.spark.shuffle.celeborn.CelebornEffectiveConfUIData])
      : Seq[Node] = {
    val buildNode =
      if (buildInfo.isEmpty) <p class="text-muted">No build information recorded.</p>
      else UIUtils.listingTable(
        propertyHeader,
        propertyRow,
        buildInfo,
        fixedWidth = true,
        headerClasses = headerClasses)

    val effectiveNode = effectiveConfOpt match {
      case Some(snap) =>
        if (snap.info.isEmpty) {
          Seq(<p class="text-muted">Effective non-default snapshot recorded: all captured Celeborn client settings match their defaults.</p>)
        } else {
          Seq(UIUtils.listingTable(
            Seq("Name", "Value", "Default"),
            (kv: (String, String)) => {
              Seq(<tr><td>{kv._1}</td><td>{kv._2}</td><td>{
                snap.defaults.getOrElse(kv._1, "N/A")
              }</td></tr>)
            },
            snap.info,
            fixedWidth = true,
            headerClasses = Seq("sorttable_alpha", "sorttable_alpha", "sorttable_alpha")))
        }
      case None =>
        Seq(<p class="text-muted">Effective non-default client configuration snapshot not available in this log. Showing explicitly set properties below.</p>)
    }

    val explicitNode =
      if (explicitProps.isEmpty)
        <p class="text-muted">No explicit spark.celeborn.* or related Spark properties recorded.</p>
      else UIUtils.listingTable(
        propertyHeader,
        propertyRow,
        explicitProps,
        fixedWidth = true,
        headerClasses = headerClasses)

    CelebornUiCollapsible.render(
      sectionId = ConfigSectionId,
      title = "Config & Build",
      open = false,
      note =
        Seq("Build details, effective non-default Celeborn client settings (with defaults) and explicit Spark properties. Sensitive values are redacted.")) {
      Seq(<div><h5>Build Information</h5>{
        buildNode
      }<h5>Effective Celeborn Client Conf (Non-default)</h5>{
        effectiveNode
      }<h5>Explicit spark.celeborn.* and Related Spark Properties</h5>{explicitNode}</div>)
    }
  }

  private def propertyHeader: Seq[String] = Seq("Name", "Value")
  private def headerClasses: Seq[String] = Seq("sorttable_alpha", "sorttable_alpha")
  private def propertyRow(kv: (String, String)): Seq[Node] =
    <tr><td>{kv._1}</td><td>{kv._2}</td></tr>

  private def formatTs(ms: Long): String =
    try new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(ms))
    catch { case NonFatal(_) => ms.toString }
}

private[celeborn] object CelebornShufflePage {
  val OverviewSectionId = "celeborn-overview"
  val RegisteredSectionId = "aggregated-celebornRegisteredShuffles"
  val ShufflePerfSectionId = "aggregated-celebornShufflePerf"
  val WorkerCostSectionId = "aggregated-celebornWorkerCost"
  val RevivesSectionId = "aggregated-celebornRevives"
  val CommitSectionId = "aggregated-celebornCommitInfos"
  val WorkersSectionId = "aggregated-celebornWorkers"
  val ConfigSectionId = "celeborn-config"
}

private class CommitInfosTable(
    parent: CelebornUITab,
    request: HttpServletRequest,
    otherTableParameters: Seq[(String, String)],
    sharedFilterParameters: Seq[(String, String)],
    sparkShuffleIdFilter: Option[Int],
    allCommits: Seq[ShuffleCommitUIData])
  extends CelebornPagedTable[ShuffleCommitUIData](
    parent,
    request,
    "commits",
    CelebornShufflePage.CommitSectionId,
    otherTableParameters,
    defaultSortColumn = Some("Celeborn Shuffle ID"),
    defaultDescending = true,
    defaultOpen = true) {

  import CommitInfosTable._

  override protected val filterParameters: Seq[(String, String)] = sharedFilterParameters

  private val thresholdBytes: Long =
    allCommits.flatMap(_.partitionSizeThresholdBytes.map(p => p.longValue())).headOption
      .getOrElse(8L * 1024L * 1024L)
  private val thresholdStr = Utils.bytesToString(thresholdBytes)

  private val filtered = sparkShuffleIdFilter.isDefined

  override protected val visibleRows: Seq[ShuffleCommitUIData] =
    allCommits.filter { commit =>
      sparkShuffleIdFilter.forall { id =>
        commit.appShuffleId.exists(_ == id) ||
        (commit.appShuffleId.isEmpty && commit.shuffleId == id)
      }
    }

  override protected val columns: Seq[(String, Ordering[ShuffleCommitUIData], Boolean)] = Seq(
    column("Celeborn Shuffle ID", defaultDesc = true)(_.shuffleId),
    optColumn("Spark Shuffle ID", defaultDesc = true)(_.appShuffleId),
    column("Commit Time", defaultDesc = true)(_.commitFilesTimeMs),
    optColumn("Non-empty Files (P / R)", defaultDesc = true) { c =>
      c.primaryFiles.map(p => (p.longValue(), c.replicaFiles.map(_.longValue()).getOrElse(0L)))
    },
    optColumn("Files (Total Size)", defaultDesc = true) { c =>
      for { b <- c.bytes; f <- c.files } yield (b.longValue(), f.longValue())
    },
    optColumn("Commit Retries", defaultDesc = true)(_.commitRetryTimes.map(_.longValue())),
    optColumn("Epoch (Min - Max)", defaultDesc = true) { c =>
      for { mn <- c.minEpoch; mx <- c.maxEpoch } yield (mn, mx)
    },
    column("Result")(!_.dataLost))

  def render(): Seq[Node] = {
    val base =
      SparkUiCompat.safeBaseUri(request, parent.basePath, s"/${parent.prefix}/")
    val content =
      if (visibleRows.isEmpty) {
        Seq(
          <p>{countSummary(allCommits.size, 0, filtered)}</p>,
          <p class="text-muted">{
            if (filtered) "No matching commit results for this shuffle filter."
            else "No commit results recorded yet."
          }</p>)
      } else {
        Seq(
          <p>{countSummary(allCommits.size, visibleRows.size, filtered)}</p>) ++ tableWithWrapper()
      }
    val note1 =
      s"Commit Time measures final parallel file commit (including retries), excluding wait for earlier batches. Files (Total Size) counts primary+replica files >= $thresholdStr (celeborn.master.estimatedPartitionSize.minSize); Non-empty Files (P / R) counts all non-empty committed primary/replica files. Epoch range is min-max of highest primary epoch per partition (wide range can indicate skew or write failures). Retains up to spark.ui.retainedStages newest commits."
    renderSection("Celeborn Commit Infos", forceOpen = filtered, note = Seq(note1)) {
      Seq(<div>{
        content
      }<p class="text-muted">Click a Spark Shuffle ID to filter Registered Shuffles by it. Epoch cells show '-' when unavailable in legacy logs.</p></div>)
    }
  }

  override def row(commit: ShuffleCommitUIData): Seq[Node] = {
    val base =
      SparkUiCompat.safeBaseUri(request, parent.basePath, s"/${parent.prefix}/")
    val sparkCell: Node = commit.appShuffleId match {
      case Some(id) =>
        val href = s"$base?sparkShuffleId=$id#${CelebornShufflePage.RegisteredSectionId}"
        <a href={href} title="Filter Registered Shuffles by this Spark Shuffle ID">{id}</a>
      case None => Text("-")
    }
    val nonEmptyCell = commit.primaryFiles match {
      case Some(p) =>
        val r = commit.replicaFiles.map(_.longValue()).getOrElse(0L)
        s"$p / $r"
      case None => "-"
    }
    val filesCell = for {
      count <- commit.files
      bytes <- commit.bytes
    } yield s"$count (${Utils.bytesToString(bytes)})"
    val retryCell: Node = commit.commitRetryTimes match {
      case None => <span class="text-muted">-</span>
      case Some(v) if v.longValue() == 0L => <span class="text-muted">0</span>
      case Some(v) => <span class="text-warning">{v.longValue()}</span>
    }
    val epochCell = (commit.minEpoch, commit.maxEpoch) match {
      case (Some(mn), Some(mx)) => s"$mn - $mx"
      case _ => "-"
    }
    val failureDetails = Seq(
      commit.failedWorkers.filter(_ > 0).map(w => s"failed workers: $w"),
      commit.failedPrimaryFiles.filter(_ > 0).map(f => s"failed primary files: $f"),
      commit.failedReplicaFiles.filter(_ > 0).map(f => s"failed replica files: $f")).flatten
    val detailMarkup: String = if (failureDetails.nonEmpty) failureDetails.mkString(", ") else ""
    <tr>
      <td>{commit.shuffleId}</td>
      <td>{sparkCell}</td>
      <td>{UIUtils.formatDuration(commit.commitFilesTimeMs)}</td>
      <td>{nonEmptyCell}</td>
      <td>{filesCell.getOrElse("-")}</td>
      <td>{retryCell}</td>
      <td>{epochCell}</td>
      <td class={if (commit.dataLost) "text-danger" else "text-success"}>
        {if (commit.dataLost) "Failed" else "Success"}
        {if (detailMarkup.nonEmpty) <div><small>{detailMarkup}</small></div> else ""}
      </td>
    </tr>
  }
}

private object CommitInfosTable {
  val SortColumnNames: Seq[String] = Seq(
    "Celeborn Shuffle ID",
    "Spark Shuffle ID",
    "Commit Time",
    "Non-empty Files (P / R)",
    "Files (Total Size)",
    "Commit Retries",
    "Epoch (Min - Max)",
    "Result")
}

private class ShuffleRevivesTable(
    parent: CelebornUITab,
    request: HttpServletRequest,
    otherTableParameters: Seq[(String, String)],
    sharedFilterParameters: Seq[(String, String)],
    rowsData: Seq[ShuffleReviveUIData],
    isFiltered: Boolean)
  extends CelebornPagedTable[ShuffleReviveUIData](
    parent,
    request,
    "revivesShuffle",
    CelebornShufflePage.RevivesSectionId,
    otherTableParameters,
    defaultSortColumn = Some("Total Revives"),
    defaultDescending = true,
    defaultOpen = true) {

  import ShuffleRevivesTable._

  override protected val filterParameters: Seq[(String, String)] = sharedFilterParameters
  override protected val visibleRows: Seq[ShuffleReviveUIData] = rowsData

  override protected val columns: Seq[(String, Ordering[ShuffleReviveUIData], Boolean)] = Seq(
    column("Spark Shuffle ID", defaultDesc = true)(_.appShuffleId),
    column("Celeborn Shuffle ID", defaultDesc = true)(_.shuffleId),
    column("Total Revives", defaultDesc = true)(_.totalRevives),
    column("Soft Split", defaultDesc = true)(_.softSplits),
    column("Hard Split", defaultDesc = true)(_.hardSplits),
    column("Push / Replica Failures", defaultDesc = true)(_.otherFailures),
    column("Workers Affected", defaultDesc = true)(_.workerRevives.size))

  def renderRowsOnly(): Seq[Node] = tableWithWrapper()

  override def row(r: ShuffleReviveUIData): Seq[Node] = {
    val base =
      SparkUiCompat.safeBaseUri(request, parent.basePath, s"/${parent.prefix}/")
    val href = s"$base?sparkShuffleId=${r.appShuffleId}#${CelebornShufflePage.RegisteredSectionId}"
    val workersTip = r.workerRevives.keys.toSeq.sorted
      .map(w => ShuffleStatusFormatter.workerDisplay(w)._1).mkString(", ")
    <tr>
      <td><a href={href} title="Filter Registered Shuffles by this Spark Shuffle ID">{
      r.appShuffleId
    }</a></td>
      <td>{r.shuffleId}</td>
      <td>{r.totalRevives}</td>
      <td>{r.softSplits}</td>
      <td>{r.hardSplits}</td>
      <td>{r.otherFailures}</td>
      <td title={workersTip}>{r.workerRevives.size}</td>
    </tr>
  }
}

private object ShuffleRevivesTable {
  val SortColumnNames: Seq[String] = Seq(
    "Spark Shuffle ID",
    "Celeborn Shuffle ID",
    "Total Revives",
    "Soft Split",
    "Hard Split",
    "Push / Replica Failures",
    "Workers Affected")
}
