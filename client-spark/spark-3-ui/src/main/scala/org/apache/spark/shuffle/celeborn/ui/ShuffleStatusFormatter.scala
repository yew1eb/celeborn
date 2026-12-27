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

import scala.util.Try

import org.apache.spark.shuffle.celeborn.RegisteredShuffleRow

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus
import org.apache.celeborn.client.listener.ShuffleMappingReason
import org.apache.celeborn.common.meta.WorkerInfo

/** Pure formatting helpers for status badges, worker addresses and revive causes. */
private[celeborn] object ShuffleStatusFormatter {

  case class StatusView(
      label: String,
      cssClass: String,
      tooltip: String,
      sortRank: Int,
      filterKey: String)

  val FilterableStatusLabels: Seq[String] = Seq(
    "Pending",
    "Available",
    "Retired",
    "Superseded",
    "Shuffle data lost",
    "Unavailable")

  def fetchStatusView(row: RegisteredShuffleRow): StatusView = {
    val baseTooltip: String =
      if (row.fetchStatus.contains(FetchStatus.SHUFFLE_DATA_LOST)) {
        val lossDetail =
          if (row.fromReducerResponse)
            "Reported by reducer file-group response; may recover to Available on a later response."
          else "Final commit data loss (or stage data loss reported at commit)."
        if (row.retired) s"$lossDetail Mapping has since been retired." else lossDetail
      } else {
        row.statusReason match {
          case ShuffleMappingReason.FETCH_FAILURE =>
            "Fetch failure invalidated this physical shuffle's mapping."
          case ShuffleMappingReason.INTEGRITY_FAILURE =>
            "Data integrity validation failed for this shuffle."
          case ShuffleMappingReason.NORMAL_UNREGISTER =>
            "Shuffle mapping retired/unregistered after use (normal lifecycle, not an error)."
          case ShuffleMappingReason.STAGE_RERUN_REPLACE =>
            "Replaced by a newer stage retry generation."
          case ShuffleMappingReason.STAGE_END =>
            "Final commit completed; mapping is fetchable."
          case _ => ""
        }
      }

    row.fetchStatus match {
      case Some(FetchStatus.SHUFFLE_DATA_LOST) =>
        StatusView("Shuffle data lost", "text-danger", baseTooltip, 5, "Shuffle data lost")
      case _ if row.statusReason == ShuffleMappingReason.STAGE_RERUN_REPLACE =>
        StatusView("Superseded", "text-muted", baseTooltip, 4, "Superseded")
      case Some(FetchStatus.UNAVAILABLE)
          if row.retired &&
            row.statusReason == ShuffleMappingReason.NORMAL_UNREGISTER =>
        StatusView("Retired", "text-muted", baseTooltip, 3, "Retired")
      case Some(FetchStatus.UNAVAILABLE) =>
        StatusView("Unavailable", "text-danger", baseTooltip, 6, "Unavailable")
      case Some(FetchStatus.PENDING) if row.retired =>
        StatusView("Retired", "text-muted", baseTooltip, 3, "Retired")
      case Some(FetchStatus.PENDING) =>
        StatusView("Pending", "text-warning", baseTooltip, 1, "Pending")
      case Some(FetchStatus.AVAILABLE) if row.retired =>
        StatusView("Retired", "text-muted", baseTooltip, 3, "Retired")
      case Some(FetchStatus.AVAILABLE) =>
        StatusView("Available", "text-success", baseTooltip, 2, "Available")
      case None =>
        StatusView("Unknown", "text-muted", "No fetch status recorded yet.", 7, "")
    }
  }

  def fallbackStatusView(): StatusView =
    StatusView(
      "Spark fallback",
      "",
      "Shuffle delegated to Spark's built-in shuffle manager.",
      0,
      "")

  /** (display text, native tooltip text) for a worker unique id (host:pushPort). */
  def workerDisplay(uniqueId: String): (String, String) = workerPortDisplay(uniqueId, fetch = false)

  /** (display text, native tooltip text) for a worker unique id (host:fetchPort). */
  def fetchWorkerDisplay(uniqueId: String): (String, String) =
    workerPortDisplay(uniqueId, fetch = true)

  private def workerPortDisplay(uniqueId: String, fetch: Boolean): (String, String) = {
    Try(WorkerInfo.fromUniqueId(uniqueId)).toOption match {
      case Some(w) =>
        val host = if (w.host == null) "" else w.host
        val bracketHost = if (host.contains(":")) s"[$host]" else host
        val port = if (fetch) w.fetchPort else w.pushPort
        val text = s"$bracketHost:$port"
        val tip = s"host=$host, rpcPort=${w.rpcPort}, pushPort=${w.pushPort}, " +
          s"fetchPort=${w.fetchPort}, replicatePort=${w.replicatePort}"
        (text, tip)
      case None => (uniqueId, uniqueId)
    }
  }

  def causeShortLabel(cause: String): String = {
    def base(s: String): String =
      s.stripPrefix("PUSH_DATA_").stripSuffix("_PRIMARY").stripSuffix("_REPLICA")
    cause match {
      case "SOFT_SPLIT" => "Soft split"
      case "HARD_SPLIT" => "Hard split"
      case _ if cause.endsWith("_REPLICA") => s"${base(cause)} (replica)"
      case _ if cause.endsWith("_PRIMARY") => s"${base(cause)} (primary)"
      case _ => cause
    }
  }

  def fallbackPolicyLabel(policyClassName: String): (String, String) = {
    val simple =
      policyClassName.split("\\.").lastOption.filter(_.nonEmpty).getOrElse(policyClassName)
    val label = simple match {
      case "ForceFallbackPolicy" => "Force Fallback (ALWAYS policy)"
      case "ShufflePartitionsFallbackPolicy" => "Partition Count Threshold"
      case "QuotaFallbackPolicy" => "Quota Exceeded"
      case "WorkersAvailableFallbackPolicy" => "Insufficient Available Workers"
      case other => other
    }
    (label, policyClassName)
  }

  def compressionRatioString(uncompressed: Long, compressed: Long): String =
    if (uncompressed <= 0L || compressed <= 0L) "N/A"
    else f"${uncompressed.toDouble / compressed.toDouble}%.2f"
}
