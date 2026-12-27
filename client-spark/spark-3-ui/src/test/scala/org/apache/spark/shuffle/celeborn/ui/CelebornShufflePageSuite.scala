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

import java.lang.reflect.{InvocationHandler, Method, Proxy}

import scala.collection.JavaConverters._

import org.apache.spark.{SecurityManager, SparkConf, SparkContext}
import org.apache.spark.shuffle.celeborn.{CelebornListener, CelebornShuffleAssignmentEvent, CelebornShufflePerfBatchEvent, CelebornStatusStore, ShuffleReadStatItem, ShuffleReadTimingTotals, ShuffleWriteTimingItem, ShuffleWriteTimingTotals, WorkerFetchStatItem, WorkerPushStatItem}
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.ui.SparkUI
import org.apache.spark.util.kvstore.InMemoryStore
import org.junit.After
import org.junit.Assert.{assertFalse, assertTrue}
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

@RunWith(classOf[JUnit4])
class CelebornShufflePageSuite {

  private var sc: SparkContext = _
  private var ui: SparkUI = _
  private var store: InMemoryStore = _
  private var statusStore: CelebornStatusStore = _

  @Before
  def setUp(): Unit = {
    val conf = new SparkConf(false)
      .setMaster("local[1]")
      .setAppName("CelebornShufflePageSuite")
      .set("spark.ui.enabled", "false")
    sc = new SparkContext(conf)
    store = new InMemoryStore()
    statusStore = new CelebornStatusStore(store)
    ui = SparkUI.create(
      Some(sc),
      sc.statusStore,
      conf,
      new SecurityManager(conf),
      "CelebornShufflePageSuite",
      "",
      System.currentTimeMillis())
    new CelebornUITab(statusStore, ui)
  }

  @After
  def tearDown(): Unit = {
    if (sc != null) {
      sc.stop()
      sc = null
    }
  }

  private def mockRequest(params: Map[String, String]): HttpServletRequest = {
    Proxy.newProxyInstance(
      getClass.getClassLoader,
      Array(classOf[HttpServletRequest]),
      new InvocationHandler {
        override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef =
          method.getName match {
            case "getParameterMap" => params.map { case (k, v) => k -> Array(v) }.asJava
            case "getParameter" => params.getOrElse(args(0).toString, null)
            case "getParameterValues" => params.get(args(0).toString).map(v => Array(v)).orNull
            case "getHeader" => null
            case _ => null
          }
      }).asInstanceOf[HttpServletRequest]
  }

  private def render(params: Map[String, String] = Map.empty): String =
    ui.getTabs.find(_.prefix == "celeborn").get.pages.head
      .render(mockRequest(params)).mkString

  private def sectionHtml(html: String, sectionId: String): String = {
    val marker = s"""id="$sectionId""""
    val start = html.indexOf(marker)
    if (start < 0) ""
    else {
      val next = html.indexOf("class=\"celeborn-collapsible-section\"", start + marker.length)
      if (next < 0) html.substring(start) else html.substring(start, next)
    }
  }

  private def firstTableHtml(section: String): String = {
    val start = section.indexOf("<table")
    assertTrue("Expected a <table> inside section", start >= 0)
    section.substring(start, section.indexOf("</table>", start))
  }

  private def containsTd(html: String, value: String): Boolean =
    ("<td[^>]*>\\s*" + java.util.regex.Pattern.quote(value) + "\\s*</td>").r
      .findFirstIn(html).isDefined

  private val w1 =
    new org.apache.celeborn.common.meta.WorkerInfo("hostA", 101, 102, 103, 104).toUniqueId
  private val w2 =
    new org.apache.celeborn.common.meta.WorkerInfo("hostB", 201, 202, 203, 204).toUniqueId

  private def populatePerf(): Unit = {
    val listener = new CelebornListener(store, new SparkConf())
    listener.onOtherEvent(CelebornShuffleAssignmentEvent(10, 2, Map(w1 -> 2)))
    val ev1 = CelebornShufflePerfBatchEvent(
      timestampMs = 1L,
      writeTotals = ShuffleWriteTimingTotals(
        serializeTimeNs = 5L * 1000000L,
        copyTimeNs = 2L * 1000000L,
        queueWaitTimeNs = 15L * 1000000L,
        compressTimeNs = 8L * 1000000L,
        slowPushCount = 4L,
        maxPushRttNs = 30L * 1000000L),
      writeItems = Seq(
        ShuffleWriteTimingItem(
          10,
          Int.MinValue,
          ShuffleWriteTimingTotals(
            serializeTimeNs = 5L * 1000000L,
            slowPushCount = 4L)),
        ShuffleWriteTimingItem(20, 3, ShuffleWriteTimingTotals(serializeTimeNs = 1L * 1000000L))),
      pushWorkers = Seq(
        WorkerPushStatItem(w1, 10L, 1024L * 1024L, 100L * 1000000L, 2L, "last failure A", 1L, 3L),
        WorkerPushStatItem(w2, 20L, 4096L * 1024L, 400L * 1000000L, 0L, "", 0L, 0L)),
      readTotals = ShuffleReadTimingTotals(
        chunkWaitTimeNs = 50L * 1000000L,
        decompressTimeNs = 20L * 1000000L,
        copyTimeNs = 5L * 1000000L,
        retryCount = 3L,
        retryWaitTimeNs = 40L * 1000000L,
        peerSwitchCount = 1L,
        excludeAttemptCount = 2L,
        slowChunkCount = 6L,
        maxChunkRttNs = 80L * 1000000L),
      readItems = Seq(
        ShuffleReadStatItem(
          10,
          2,
          1024L * 1024L,
          10L,
          50L * 1000000L,
          20L * 1000000L,
          5L * 1000000L)),
      fetchWorkers = Seq(
        WorkerFetchStatItem(w1, 5L, 1000L, 20L * 1000000L, 8L * 1000000L),
        WorkerFetchStatItem(w2, 3L, 3000L, 15L * 1000000L, 9L * 1000000L)))
    listener.onOtherEvent(ev1)
  }

  @Test
  def rendersAllEightSectionsAndNavigationOnEmptyStore(): Unit = {
    val html = render()
    assertFalse(html.contains("Failed to render the Celeborn page"))
    assertTrue(html.contains("id=\"celeborn-page-root\""))
    val expectedAnchors = Seq(
      ("Overview", "#celeborn-overview"),
      ("Registered Shuffles", "#aggregated-celebornRegisteredShuffles"),
      ("Shuffle Performance", "#aggregated-celebornShufflePerf"),
      ("Push &amp; Fetch Cost", "#aggregated-celebornWorkerCost"),
      ("Revives &amp; Push Health", "#aggregated-celebornRevives"),
      ("Commit Infos", "#aggregated-celebornCommitInfos"),
      ("Workers &amp; Slots", "#aggregated-celebornWorkers"),
      ("Config &amp; Build", "#celeborn-config"))
    expectedAnchors.foreach { case (label, href) =>
      assertTrue(
        s"Missing anchor link $label -> $href",
        html.contains(s"""<a href="$href">$label</a>"""))
    }
    Seq(
      "celeborn-overview",
      "aggregated-celebornRegisteredShuffles",
      "aggregated-celebornShufflePerf",
      "aggregated-celebornWorkerCost",
      "aggregated-celebornRevives",
      "aggregated-celebornCommitInfos",
      "aggregated-celebornWorkers",
      "celeborn-config").foreach { id =>
      assertTrue(s"Missing section $id", html.contains(s"""id="$id""""))
    }
    assertTrue(html.contains("Shuffle Write Times"))
    assertTrue(html.contains("Shuffle Read Times"))
    assertTrue(html.contains("Push &amp; Fetch Cost by Worker"))
    assertTrue(html.contains("Push Cost by Worker"))
    assertTrue(html.contains("Fetch Cost by Worker"))
    assertFalse(html.contains(">null<"))
    assertFalse(html.contains("NaN"))
  }

  @Test
  def rendersPopulatedWriteReadTimesAndWorkerCostTables(): Unit = {
    populatePerf()
    val html = render()

    val perfSection = sectionHtml(html, CelebornShufflePage.ShufflePerfSectionId)
    assertTrue(perfSection.contains("Serialize Time"))
    assertTrue(perfSection.contains("Read Speed"))
    assertTrue(perfSection.contains("13.33 MiB/s"))
    assertTrue(perfSection.contains("text-warning"))

    val wtStart = html.indexOf("id=\"shuffle-write-times-table\"")
    val wtEnd = html.indexOf("id=\"shuffle-read-times-table\"")
    assertTrue(wtStart > 0 && wtEnd > wtStart)
    val wtHtml = html.substring(wtStart, wtEnd)
    assertTrue(wtHtml.contains("Background Queue Stall"))
    assertTrue(wtHtml.contains("Background Inflight Wait"))
    assertTrue(wtHtml.contains("Drain Wait"))
    assertTrue(wtHtml.contains("Slow Push"))
    assertTrue(containsTd(wtHtml, "4"))

    val rtEnd = html.indexOf("</table>", wtEnd)
    val rtHtml = html.substring(wtEnd, rtEnd)
    assertTrue(rtHtml.contains("Exclude Attempts"))
    assertTrue(rtHtml.contains("Peer Switch"))
    assertTrue(containsTd(rtHtml, "3"))
    assertFalse(rtHtml.contains("retries:"))
    assertFalse(html.contains("Deserialize (incl"))

    // Explicit pageSize keeps default sort (Push Bytes desc) active while expanding outer section.
    val costHtml = render(Map("pushCost.pageSize" -> "50"))
    val costSection = sectionHtml(costHtml, CelebornShufflePage.WorkerCostSectionId)
    // First <table> in Push & Fetch Cost section is Push Cost table.
    val pushTableHtml = firstTableHtml(costSection)
    assertTrue(
      pushTableHtml,
      pushTableHtml.indexOf("hostB:202") >= 0 &&
        pushTableHtml.indexOf("hostB:202") < pushTableHtml.indexOf("hostA:102"))
    assertTrue(pushTableHtml.contains("title=\"last failure A\""))
    assertTrue(pushTableHtml.contains("10.00 ms"))

    // Fetch Cost table is the second <table> inside Push & Fetch Cost section.
    val fetchStart = costSection.indexOf("<table", costSection.indexOf("</table>") + 8)
    assertTrue(fetchStart > 0)
    val fetchTableHtml =
      costSection.substring(fetchStart, costSection.indexOf("</table>", fetchStart))
    assertTrue(fetchTableHtml.indexOf("hostB:203") < fetchTableHtml.indexOf("hostA:103"))
    assertTrue(fetchTableHtml.contains("5.00 ms"))
  }

  @Test
  def filtersPerShufflePerformanceBySharedFilterAndKeepsOuterSectionOpen(): Unit = {
    populatePerf()
    val html = render(Map("sparkShuffleId" -> "2", "perf.sort" -> "BogusColumn"))
    val perfSection = sectionHtml(html, CelebornShufflePage.ShufflePerfSectionId)
    assertTrue(html.contains("""data-collapse-target="aggregated-celebornShufflePerf""""))
    assertTrue(perfSection.contains("<tr>"))
    assertFalse(perfSection.contains("No per-shuffle performance rows match"))

    val perfTableHtml = firstTableHtml(perfSection)
    assertTrue(containsTd(perfTableHtml, "10"))
    assertFalse(containsTd(perfTableHtml, "20"))

    // Unfiltered has both physical shuffles 10 and 20.
    val unfiltered = firstTableHtml(sectionHtml(render(), CelebornShufflePage.ShufflePerfSectionId))
    assertTrue(containsTd(unfiltered, "10"))
    assertTrue(containsTd(unfiltered, "20"))
  }

  @Test
  def showsDisabledNoticeWhenSubSwitchDisabled(): Unit = {
    val listener = new CelebornListener(store, new SparkConf())
    listener.onOtherEvent(CelebornShufflePerfBatchEvent(
      timestampMs = 1L,
      collectionEnabled = false))
    val html = render()
    assertTrue(html.contains("Extended performance metrics collection is disabled by"))
    assertTrue(html.contains("celeborn.client.spark.ui.enabled=false"))
    assertTrue(html.contains("Registered Shuffles"))
  }
}
