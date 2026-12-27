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

import java.lang.ref.WeakReference
import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.{CountDownLatch, CyclicBarrier, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.collection.JavaConverters._

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.spark.{HashPartitioner, SecurityManager, ShuffleDependency, SparkConf, SparkContext, SparkEnv}
import org.apache.spark.api.plugin.PluginContext
import org.apache.spark.deploy.history.CelebornHistoryServerTestUtils
import org.apache.spark.internal.config.Status.{ASYNC_TRACKING_ENABLED, MAX_RETAINED_STAGES}
import org.apache.spark.scheduler.{JobSucceeded, ReplayListenerBus, SparkListener, SparkListenerEnvironmentUpdate, SparkListenerEvent, SparkListenerJobEnd, SparkListenerJobStart}
import org.apache.spark.shuffle.celeborn.ui.{CelebornShufflePage, CelebornUiCollapsible, CelebornUITab, ShuffleStatusFormatter, SparkUiCompat}
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.status.ElementTrackingStore
import org.apache.spark.ui.SparkUI
import org.apache.spark.util.Utils
import org.apache.spark.util.kvstore.InMemoryStore
import org.junit.Assert._
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

import org.apache.celeborn.client.listener.{ShuffleCommitDetail, ShuffleMappingReason}
import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus
import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus.{AVAILABLE, PENDING, SHUFFLE_DATA_LOST, UNAVAILABLE}
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.protocol.{PbGetShuffleId, PbGetShuffleIdResponse}
import org.apache.celeborn.common.protocol.message.ControlMessages.{MapperMetrics, StageEnd}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.JavaUtils

@RunWith(classOf[JUnit4])
class CelebornPluginSuite {

  // Render without binding an HTTP server: Spark 3 and 4 use different Jersey versions.
  private def createUI(sc: SparkContext): SparkUI = SparkUI.create(
    Some(sc),
    sc.statusStore,
    sc.conf,
    new SecurityManager(sc.conf),
    sc.appName,
    "",
    System.currentTimeMillis())

  private def mockRequest(
      params: Map[String, String],
      headers: Map[String, String] = Map.empty): HttpServletRequest = {
    Proxy.newProxyInstance(
      getClass.getClassLoader,
      Array(classOf[HttpServletRequest]),
      new InvocationHandler {
        override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef =
          method.getName match {
            case "getParameterMap" => params.map { case (key, value) =>
                key -> Array(value)
              }.asJava
            case "getParameter" => params.getOrElse(args(0).toString, null)
            case "getHeader" => headers.getOrElse(args(0).toString, null)
            case _ => null
          }
      }).asInstanceOf[HttpServletRequest]
  }

  private def page(
      ui: SparkUI,
      params: Map[String, String] = Map.empty,
      headers: Map[String, String] = Map.empty): String = {
    ui.getTabs.find(_.prefix == "celeborn").get.pages.head
      .render(mockRequest(params, headers)).mkString
  }

  private def sectionHtml(html: String, sectionId: String): String = {
    val marker = s"""id="$sectionId""""
    val start = html.indexOf(marker)
    if (start < 0) ""
    else {
      val next = html.indexOf("class=\"celeborn-collapsible-section\"", start + marker.length)
      if (next < 0) html.substring(start) else html.substring(start, next)
    }
  }

  private def hasCell(html: String, cssClass: String, label: String): Boolean =
    ("<td class=\"" + cssClass + "\"[^>]*>\\s*" + label + "\\s*</td>").r
      .findFirstIn(html).isDefined

  private def reviveSummary(html: String): String =
    if (html.contains("Revive counts: N/A")) "N/A"
    else """(?s)<strong>Summary: </strong>\s*([^<]+)""".r
      .findFirstMatchIn(html).map(
        _.group(1).split(" \\| Shuffles with Revives:")(0).trim).getOrElse("")

  private def hasWorkerRevivesTable(html: String): Boolean =
    html.contains("Hard Split (Primary)")

  private def replay(
      listener: SparkListener,
      events: Seq[SparkListenerEvent],
      source: String = "test-events"): Unit = {
    val bus = new ReplayListenerBus()
    bus.addListener(listener)
    val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
    assertTrue(bus.replay(
      events.iterator.map(mapper.writeValueAsString),
      source,
      false,
      _ => true))
  }

  @Test
  def historyReplaysRegisteredShufflesAndPaginatesStageAttempts(): Unit = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("CelebornPluginSuite")
      .set("spark.ui.enabled", "false")
      .set("spark.ui.retainedStages", "3")
    val sc = new SparkContext(conf)
    try {
      val historyPlugin = new CelebornHistoryServerPlugin()
      val listener = historyPlugin.createListeners(
        conf,
        sc.statusStore.store.asInstanceOf[ElementTrackingStore]).head
      listener.onEnvironmentUpdate(SparkListenerEnvironmentUpdate(Map(
        "Spark Properties" -> Seq("spark.plugins" -> classOf[CelebornPlugin].getName))))
      val ui = createUI(sc)
      historyPlugin.setupUI(ui)
      assertTrue(page(ui).contains("No registered shuffle details recorded."))

      val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
      def replayJson(events: Seq[String], source: String): Unit = {
        val bus = new ReplayListenerBus()
        bus.addListener(listener)
        assertTrue(bus.replay(events.iterator, source, false, _ => true))
      }
      def replayEvents(events: Seq[SparkListenerEvent], source: String): Unit =
        replayJson(events.map(mapper.writeValueAsString), source)

      replayEvents(
        Seq(
          CelebornRegisteredShuffleEvent(0, 3, 2, false, false),
          CelebornShuffleStageEvent(0, 0, 0, None),
          CelebornRegisteredShuffleEvent(1, 5, 4, false, true),
          CelebornShuffleStageEvent(1, 6, 0, Some(7), fetchStatus = Some(PENDING)),
          CelebornShuffleStageEvent(1, 6, 0, None),
          CelebornRegisteredShuffleEvent(2, 7, 6, true, true),
          CelebornShuffleStageEvent(2, 8, 0, Some(12), fetchStatus = Some(UNAVAILABLE)),
          CelebornShuffleStageEvent(1, 6, 1, Some(7), fetchStatus = Some(PENDING)),
          CelebornShuffleAssignmentEvent(7, 1, Map("workerA" -> 4)),
          CelebornShuffleAssignmentEvent(11, 9, Map("workerA" -> 3))),
        "shuffle-events")

      val store = new CelebornStatusStore(sc.statusStore.store)
      def rows(appShuffleId: Int): Seq[RegisteredShuffleRow] =
        store.registeredShuffles().filter(_.appShuffleId == appShuffleId)

      val rerun = rows(1)
      assertEquals(Seq(1, 0), rerun.flatMap(_.stage.map(_.attempt)))
      assertEquals(Seq(7, 7), rerun.flatMap(_.shuffleId))
      val fallback = rows(2).head
      assertTrue(fallback.registration.exists(_.fallback))
      assertEquals(Some(UNAVAILABLE), fallback.fetchStatus)
      val fallbackHtml = page(ui, Map("sparkShuffleId" -> "2"))
      assertTrue(sectionHtml(fallbackHtml, CelebornShufflePage.RegisteredSectionId)
        .contains("Spark Fallback"))
      assertTrue(rows(0).isEmpty)

      val params = Map("sparkShuffleId" -> "1", "registered.pageSize" -> "1")
      assertEquals(Seq(PENDING, PENDING), rows(1).flatMap(_.fetchStatus))
      assertTrue(hasCell(page(ui, params), "text-warning", "Pending"))
      replayEvents(Seq(CelebornShuffleFetchStatusEvent(1, 7, AVAILABLE)), "completion-event")
      assertEquals(Seq(AVAILABLE, AVAILABLE), rows(1).flatMap(_.fetchStatus))
      val first = page(ui, params)
      val second = page(ui, params + ("registered.page" -> "2"))
      assertTrue(first.contains("<td>6-1</td>"))
      assertTrue(second.contains("<td>6-0</td>"))
      assertTrue(first.contains("2 Pages. Jump to"))
      assertTrue(first.contains("sparkShuffleId=1"))
      assertTrue(hasCell(first, "text-success", "Available"))
      assertTrue(first.indexOf("Fetch Status") > first.indexOf("Reserved Slots"))
      assertFalse(first.contains("No matching shuffles."))
      assertFalse(page(ui).contains("<a>Shuffle Assignments</a>"))
      assertTrue(page(ui, Map("sparkShuffleId" -> "9")).contains("3 / 3.0 / 3"))
      assertEquals(None, rows(9).head.stage)
      assertTrue(hasCell(page(ui, Map("sparkShuffleId" -> "9")), "text-muted", "Unknown"))
      assertTrue(
        page(ui, Map("sparkShuffleId" -> "-1")).contains("Enter a non-negative Spark shuffle ID."))
      assertTrue(page(ui, Map("sparkShuffleId" -> "99")).contains("No matching shuffles."))

      val sorted = page(ui, params + ("registered.sort" -> "Stage Id - Attempt"))
      assertTrue(sorted.contains("<td>6-0</td>"))
      assertFalse(sorted.contains("<td>6-1</td>"))

      replayEvents(Seq(CelebornShuffleFetchStatusEvent(1, 7, UNAVAILABLE)), "invalidation-event")
      assertEquals(Seq(UNAVAILABLE, UNAVAILABLE), rows(1).flatMap(_.fetchStatus))
      assertTrue(hasCell(page(ui, params), "text-danger", "Unavailable"))
      assertFalse(hasCell(page(ui, Map("sparkShuffleId" -> "9")), "text-danger", "Unavailable"))

      val replacementEvents = Seq(
        CelebornShuffleStageEvent(1, 6, 1, Some(8), fetchStatus = Some(AVAILABLE)),
        CelebornShuffleAssignmentEvent(8, 1, Map("workerB" -> 6)),
        CelebornShuffleStageEvent(1, 6, 1, Some(7), fetchStatus = Some(AVAILABLE)))
      replayEvents(replacementEvents, "replacement-events")
      val sameAttempt = rows(1).filter(_.stage.exists(_.attempt == 1))
      assertEquals(Seq(8, 7), sameAttempt.flatMap(_.shuffleId))
      assertEquals(Seq(AVAILABLE, UNAVAILABLE), sameAttempt.flatMap(_.fetchStatus))
      assertEquals(Seq(6, 4), sameAttempt.flatMap(_.assignment.map(_.slots)))

      val fetchSort = params + ("registered.sort" -> "Fetch Status")
      val ascending = page(ui, fetchSort)
      val descending = page(ui, fetchSort + ("registered.desc" -> "true"))
      assertTrue(hasCell(ascending, "text-success", "Available"))
      assertTrue(hasCell(descending, "text-danger", "Unavailable"))

      val legacyMapping = mapper.valueToTree[ObjectNode](
        CelebornShuffleStageEvent(10, 10, 0, Some(13), available = Some(true)))
      legacyMapping.remove("fetchStatus")
      legacyMapping.remove("registration")
      val bus = new ReplayListenerBus()
      bus.addListener(listener)
      assertTrue(bus.replay(
        Iterator(
          mapper.writeValueAsString(CelebornShuffleInvalidatedEvent(9, 11)),
          legacyMapping.toString),
        "legacy-shuffle-events",
        false,
        _ => true))
      assertEquals(Some(UNAVAILABLE), rows(9).head.fetchStatus)
      assertTrue(hasCell(page(ui, Map("sparkShuffleId" -> "9")), "text-danger", "Unavailable"))
      assertEquals(Some(PENDING), rows(10).head.fetchStatus)
    } finally {
      sc.stop()
    }
  }

  private def localShuffleConf: SparkConf = new SparkConf()
    .setMaster("local")
    .setAppName("CelebornPluginSuite")
    .set("spark.plugins", classOf[CelebornPlugin].getName)
    .set("spark.shuffle.manager", classOf[SparkShuffleManager].getName)
    .set("spark.ui.enabled", "false")
    .set("spark.celeborn.client.application.unregister.enabled", "false")
    .set("spark.celeborn.test.client.application.heartbeat.enabled", "false")
    .set("spark.celeborn.master.endpoints", "127.0.0.1:1")
    .set("spark.celeborn.rpc.lookupTimeout", "100ms")
    .set("spark.celeborn.masterClient.maxRetries", "1")

  @Test
  def directIdRegistrationRetiresStatusWithoutMarkingItUnavailable(): Unit = {
    val conf = localShuffleConf
      .set("spark.celeborn.client.spark.stageRerun.enabled", "false")
      .set("spark.celeborn.client.spark.fetch.cleanFailedShuffle", "false")
      .set("spark.celeborn.quota.enabled", "false")
      .set("spark.celeborn.client.shuffle.checkWorker.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      def register(mappers: Int): Int = {
        val input =
          if (mappers == 0) sc.emptyRDD[(Int, Int)]
          else sc.parallelize(Seq(1 -> 2), mappers)
        val shuffled = input.partitionBy(new HashPartitioner(1))
        shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
      }
      def row(id: Int) = {
        sc.listenerBus.waitUntilEmpty()
        new CelebornStatusStore(sc.statusStore.store).registeredShuffles()
          .find(_.shuffleId.contains(id)).get
      }

      val id = register(2)
      assertEquals(Some(PENDING), row(id).fetchStatus)
      assertEquals(Some(AVAILABLE), row(register(0)).fetchStatus)
      SparkEnv.get.shuffleManager.unregisterShuffle(id)
      // Normal unregister marks mapping retired while preserving the prior data-plane status.
      assertTrue(row(id).retired)
      assertEquals(ShuffleMappingReason.NORMAL_UNREGISTER, row(id).statusReason)
      val ui = createUI(sc)
      new CelebornUITab(new CelebornStatusStore(sc.statusStore.store), ui)
      val html = page(ui, Map("sparkShuffleId" -> id.toString))
      assertTrue(hasCell(html, "text-muted", "Retired"))
      assertFalse(hasCell(html, "text-danger", "Unavailable"))
    } finally {
      sc.stop()
    }
  }

  @Test
  def determinateWriterRetryShowsReusedShuffleWithFinalCommitDataLoss(): Unit = {
    val conf = localShuffleConf
      .set("spark.celeborn.quota.enabled", "false")
      .set("spark.celeborn.client.shuffle.checkWorker.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      val shuffled = sc.parallelize(Seq(1 -> 2), 1).partitionBy(new HashPartitioner(1))
      val appId = shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
      val lifecycle = SparkEnv.get.shuffleManager.asInstanceOf[SparkShuffleManager]
        .getLifecycleManager
      def writerShuffleId(attempt: Int): Int = {
        val response = lifecycle.self.askSync[PbGetShuffleIdResponse](PbGetShuffleId.newBuilder()
          .setAppShuffleId(appId)
          .setAppShuffleIdentifier(s"$appId-7-$attempt")
          .setIsShuffleWriter(true)
          .build())
        assertTrue(response.getSuccess)
        response.getShuffleId
      }
      val store = new CelebornStatusStore(sc.statusStore.store)
      def stageRows = {
        sc.listenerBus.waitUntilEmpty()
        store.registeredShuffles().filter(_.appShuffleId == appId).map { row =>
          (row.stage.map(stage => stage.stageId -> stage.attempt), row.shuffleId, row.fetchStatus)
        }.toSet
      }

      val id = writerShuffleId(0)
      sc.listenerBus.post(CelebornShuffleStageEvent(appId, 7, 1, None))
      lifecycle.registeredShuffle.add(id)
      lifecycle.shuffleAllocatedWorkers.put(
        id,
        org.apache.celeborn.common.util.JavaUtils.newConcurrentHashMap[
          String,
          org.apache.celeborn.common.meta.ShufflePartitionLocationInfo]())
      lifecycle.commitManager.registerShuffle(id, 1, false, 1)
      lifecycle.commitManager.committedPartitionInfo.get(id).failedPrimaryPartitionIds.put(
        "0-0",
        new WorkerInfo("localhost", 1001, 1002, 1003, 1004))
      lifecycle.receive(StageEnd(id))

      val first = (Some(7 -> 0), Some(id), Some(SHUFFLE_DATA_LOST))
      assertEquals(Set(first, (Some(7 -> 1), None, None)), stageRows)
      assertEquals(id, writerShuffleId(1))
      assertEquals(Set(first, (Some(7 -> 1), Some(id), Some(SHUFFLE_DATA_LOST))), stageRows)
    } finally {
      sc.stop()
    }
  }

  @Test
  def olderFetchStatusEventsAndRowsRetainTheirLifecycleStatus(): Unit = {
    val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
    val event = CelebornShuffleFetchStatusEvent(1, 3, UNAVAILABLE)
    val json = mapper.valueToTree[ObjectNode](event)
    json.remove("fromReducerResponse")
    json.remove("reason")
    assertEquals(event, mapper.treeToValue(json, classOf[CelebornShuffleFetchStatusEvent]))
    val oldRow = """{"appShuffleId":1,"shuffleId":3,"status":"AVAILABLE"}"""
    assertEquals(
      ShuffleFetchStatusUIData(1, 3, AVAILABLE),
      mapper.readValue(oldRow, classOf[ShuffleFetchStatusUIData]))
  }

  @Test
  def liveAndHistoryShowReducerDataLossAndRecovery(): Unit = {
    val logs = java.nio.file.Files.createTempDirectory("celeborn-ui-test").toFile()
    try {
      val conf = localShuffleConf
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      try {
        val listener = SparkEnv.get.shuffleManager.asInstanceOf[SparkShuffleManager]
          .getShuffleMappingListener
        (1 to 3).foreach { id =>
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(id, 2, 1, false, false))
          listener.onShuffleMapped(id, "", id, AVAILABLE)
          listener.onReducerFileGroupResponse(id, id, SHUFFLE_DATA_LOST)
        }
        listener.onShuffleMapped(1, "", 1, AVAILABLE)
        listener.onReducerFileGroupResponse(2, 2, AVAILABLE)
        listener.onShuffleMapped(3, "", 3, SHUFFLE_DATA_LOST)
        listener.onReducerFileGroupResponse(3, 3, AVAILABLE)
        sc.listenerBus.waitUntilEmpty()
        val store = new CelebornStatusStore(sc.statusStore.store)
        assertTrue(store.registeredShuffles().forall(_.stage.isEmpty))
        assertEquals(
          Map(1 -> Some(SHUFFLE_DATA_LOST), 2 -> Some(AVAILABLE), 3 -> Some(SHUFFLE_DATA_LOST)),
          store.registeredShuffles().map(row => row.appShuffleId -> row.fetchStatus).toMap)
        listener.onShuffleMapped(3, "", 3, UNAVAILABLE)
        listener.onReducerFileGroupResponse(3, 3, AVAILABLE)
      } finally {
        sc.stop()
      }
      CelebornHistoryServerTestUtils.withAppUI(conf, appId) { ui =>
        assertTrue(hasCell(
          page(ui, Map("sparkShuffleId" -> "1")),
          "text-danger",
          "Shuffle data lost"))
        assertTrue(hasCell(page(ui, Map("sparkShuffleId" -> "2")), "text-success", "Available"))
        assertTrue(hasCell(page(ui, Map("sparkShuffleId" -> "3")), "text-danger", "Unavailable"))
      }
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(logs)
    }
  }

  @Test
  def onlyCollectedDependenciesExpireAfterAWeek(): Unit = {
    var now = 0L
    val timeouts = new ShuffleRegistrationTimeouts(() => now)
    val live = new WeakReference[AnyRef](this)
    val abandoned = new WeakReference[AnyRef](this)
    timeouts.register(1, live)
    timeouts.register(2, abandoned)
    timeouts.register(3, abandoned)
    timeouts.remove(3)
    abandoned.clear()

    now = TimeUnit.DAYS.toNanos(7) - 1
    assertTrue(timeouts.register(4, abandoned).isEmpty)
    now += 1
    assertEquals(List(2), timeouts.register(5, live))
    live.clear()
    now += TimeUnit.DAYS.toNanos(7)
    assertEquals(Set(1, 4, 5), timeouts.register(6, live).toSet)
  }

  @Test
  def queuedProducerKeepsItsSnapshotUntilUnregister(): Unit = {
    val timeouts = new ShuffleRegistrationTimeouts()
    val listener = new CelebornShuffleStageListener(timeouts, _ => ())
    val registration = CelebornRegisteredShuffleEvent(1, 2, 3, true, true)
    listener.onOtherEvent(registration)
    listener.onOtherEvent(registration.copy(appShuffleId = 2))
    assertEquals(Some(registration), listener.startProducer(1))
    listener.onOtherEvent(CelebornShuffleRegistrationsRemoved(List(1, 2), onlyIfPending = true))
    assertEquals(None, listener.startProducer(2))
    assertEquals(Some(registration), listener.startProducer(1))

    listener.onOtherEvent(registration.copy(appShuffleId = 3))
    listener.onOtherEvent(CelebornShuffleRegistrationsRemoved(List(1, 3), onlyIfPending = false))
    assertEquals(None, listener.startProducer(1))
    assertEquals(None, listener.startProducer(3))
  }

  private def fallbackWithEvictedRegistration(sc: SparkContext) = {
    val shuffled = sc.parallelize(Seq(1 -> 2), 2).partitionBy(new HashPartitioner(3))
    val id = shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
    val limit = sc.conf.get(MAX_RETAINED_STAGES)
    (1 to limit).foreach { offset =>
      sc.listenerBus.post(CelebornRegisteredShuffleEvent(id + offset, 1, 1, true, true))
    }
    sc.listenerBus.waitUntilEmpty()
    val store = new CelebornStatusStore(sc.statusStore.store)
    val rows = store.registeredShuffles()
    assertEquals(limit, rows.size)
    assertFalse(rows.exists(_.appShuffleId == id))
    (shuffled, id)
  }

  @Test
  def liveAndHistoryRestoreEvictedRegistrationWhenProducerStarts(): Unit = {
    val logs = java.nio.file.Files.createTempDirectory("celeborn-ui-test").toFile()
    try {
      val conf = localShuffleConf
        .set("spark.celeborn.client.spark.shuffle.fallback.policy", "ALWAYS")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      def checkProducer(ui: SparkUI, id: Int): Unit = {
        val rows = new CelebornStatusStore(ui.store.store).registeredShuffles()
        val producer = rows.find(row => row.appShuffleId == id && row.stage.isDefined)
        assertEquals(
          Some((2, 3)),
          producer.flatMap(_.registration).map(r =>
            (r.mappers, r.partitions)))
        assertTrue(page(ui, Map("sparkShuffleId" -> id.toString)).contains("Spark Fallback"))
      }
      val shuffleId =
        try {
          val (shuffled, id) = fallbackWithEvictedRegistration(sc)
          assertEquals(1L, shuffled.count())
          SparkEnv.get.shuffleManager.unregisterShuffle(id)
          sc.listenerBus.waitUntilEmpty()
          val ui = createUI(sc)
          new CelebornUITab(new CelebornStatusStore(sc.statusStore.store), ui)
          checkProducer(ui, id)
          id
        } finally {
          sc.stop()
        }
      CelebornHistoryServerTestUtils.withAppUI(conf, appId)(checkProducer(_, shuffleId))
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(logs)
    }
  }

  @Test
  def liveAndHistoryKeepTheProducerLabelAfterSparkEvictsTheStage(): Unit = {
    val logs = java.nio.file.Files.createTempDirectory("celeborn-ui-test").toFile()
    try {
      val conf = localShuffleConf
        .set(MAX_RETAINED_STAGES, 2)
        .set(ASYNC_TRACKING_ENABLED, false)
        .set("spark.celeborn.client.spark.shuffle.fallback.policy", "ALWAYS")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      def checkEvicted(ui: SparkUI, stage: ShuffleStageUIData): Unit = {
        // Read StageDataWrapper directly from KVStore to avoid AppStatusStore method signature drift.
        val stillPresent =
          try {
            ui.store.store.read(
              classOf[org.apache.spark.status.StageDataWrapper],
              Array(stage.stageId, stage.attempt))
            true
          } catch {
            case _: NoSuchElementException => false
          }
        assertFalse(stillPresent)
        val html = page(ui)
        assertTrue(html.contains(s"<td>${stage.stageId}-${stage.attempt}</td>"))
        assertTrue(html.contains("Spark Fallback"))
      }

      val producer =
        try {
          val input = sc.parallelize(Seq(1 -> 2), 1)
          input.partitionBy(new HashPartitioner(1)).count()
          sc.listenerBus.waitUntilEmpty()
          val ui = createUI(sc)
          val store = new CelebornStatusStore(sc.statusStore.store)
          new CelebornUITab(store, ui)
          val stage = store.registeredShuffles().head.stage.get
          val retry = stage.attempt + 1
          sc.listenerBus.post(CelebornShuffleStageEvent(
            stage.appShuffleId,
            stage.stageId,
            retry,
            None))
          sc.listenerBus.waitUntilEmpty()
          val html = page(ui)
          assertTrue(
            html.contains(s"/stages/stage/?id=${stage.stageId}&amp;attempt=${stage.attempt}"))
          assertTrue(html.contains(s"<td>${stage.stageId}-$retry</td>"))

          input.count()
          sc.listenerBus.waitUntilEmpty()
          checkEvicted(ui, stage)
          stage
        } finally {
          sc.stop()
        }
      CelebornHistoryServerTestUtils.withAppUI(conf, appId)(checkEvicted(_, producer))
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(logs)
    }
  }

  @Test
  def historyReplaysProducerStageQueuedDuringShutdown(): Unit = {
    val logs = java.nio.file.Files.createTempDirectory("celeborn-ui-test").toFile()
    try {
      val conf = localShuffleConf
        .set("spark.celeborn.client.spark.shuffle.fallback.policy", "ALWAYS")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      val queuesDrainedAfterStop = new CountDownLatch(2)
      try {
        val bus = sc.listenerBus
        val field = bus.getClass.getDeclaredField("stopped")
        field.setAccessible(true)
        val stopped = field.get(bus).asInstanceOf[AtomicBoolean]
        val holdStages = new SparkListener {
          override def onJobStart(event: SparkListenerJobStart): Unit = {
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
            while (!stopped.get() && System.nanoTime() < deadline) {
              Thread.sleep(10)
            }
            if (stopped.get()) queuesDrainedAfterStop.countDown()
          }
        }
        val (shuffled, id) = fallbackWithEvictedRegistration(sc)
        sc.addSparkListener(holdStages)
        bus.addToEventLogQueue(holdStages)
        assertEquals(1L, shuffled.count())
        SparkEnv.get.shuffleManager.unregisterShuffle(id)
      } finally {
        sc.stop()
      }
      assertEquals(0L, queuesDrainedAfterStop.getCount)
      CelebornHistoryServerTestUtils.withAppUI(conf, appId) { ui =>
        val rows = new CelebornStatusStore(ui.store.store).registeredShuffles()
        assertTrue(rows.exists(row => row.registration.exists(_.fallback) && row.stage.isDefined))
      }
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(logs)
    }
  }

  @Test
  def historyServerRetainsLateRetryInDiskStore(): Unit = {
    // Spark 3.0's leveldbjni does not ship macOS arm64 natives; Linux CI always runs disk store.
    val isOldSparkOnArmMac = System.getProperty("os.name").toLowerCase.contains("mac") &&
      !org.apache.spark.SPARK_VERSION.startsWith("3.5") &&
      !org.apache.spark.SPARK_VERSION.startsWith("3.4") &&
      !org.apache.spark.SPARK_VERSION.startsWith("3.3") &&
      !org.apache.spark.SPARK_VERSION.startsWith("4.")
    org.junit.Assume.assumeFalse(
      "leveldbjni lacks mac arm64 native on old Spark",
      isOldSparkOnArmMac)
    val logs = java.nio.file.Files.createTempDirectory("celeborn-ui-test").toFile()
    val diskStore = java.nio.file.Files.createTempDirectory("celeborn-ui-test").toFile()
    try {
      val conf = new SparkConf()
        .setMaster("local")
        .setAppName("CelebornPluginSuite")
        .set("spark.plugins", classOf[CelebornPlugin].getName)
        .set("spark.ui.enabled", "false")
        .set("spark.ui.retainedStages", "2")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
        .set("spark.history.store.path", diskStore.getAbsolutePath)
      val sc = new SparkContext(conf)
      val appId =
        try {
          sc.listenerBus.post(
            CelebornShuffleStageEvent(1, 7, 0, Some(7), fetchStatus = Some(AVAILABLE)))
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(2, 5, 6, true, true))
          sc.listenerBus.post(CelebornShuffleStageEvent(2, 8, 0, None))
          sc.listenerBus.post(
            CelebornShuffleStageEvent(1, 6, 1, Some(9), fetchStatus = Some(PENDING)))
          sc.listenerBus.post(CelebornShuffleAssignmentEvent(9, 1, Map("w1" -> 2)))
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(1, 3, 4, false, true))
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(4, 1, 1, false, true))
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(5, 1, 1, false, true))
          sc.applicationId
        } finally {
          sc.stop()
        }

      CelebornHistoryServerTestUtils.withAppUI(conf, appId) { ui =>
        val rows = new CelebornStatusStore(ui.store.store).registeredShuffles()
        assertEquals(Seq((8, 0), (6, 1)), rows.flatMap(_.stage.map(s => (s.stageId, s.attempt))))
        val fallback = rows.find(_.appShuffleId == 2).get
        assertEquals(Some(RegisteredShuffleUIData(2, 5, 6, true, true)), fallback.registration)
        val retry = rows.find(_.shuffleId.contains(9)).get
        assertEquals(Some(PENDING), retry.fetchStatus)
        assertEquals(Some(2), retry.assignment.map(_.slots))
        assertEquals(Some(RegisteredShuffleUIData(1, 3, 4, false, true)), retry.registration)
        assertTrue(page(ui, Map("sparkShuffleId" -> "1")).contains("<td>6-1</td>"))
      }
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(diskStore)
      org.apache.commons.io.FileUtils.deleteQuietly(logs)
    }
  }

  @Test
  def concurrentStageEndsRetainTheSameCommitsInLiveAndHistory(): Unit = {
    val logs = java.nio.file.Files.createTempDirectory("celeborn-ui-test").toFile()
    try {
      val conf = localShuffleConf
        .set("spark.ui.retainedStages", "2")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
        .set("spark.celeborn.quota.enabled", "false")
        .set("spark.celeborn.client.shuffle.checkWorker.enabled", "false")
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      val live =
        try {
          val shuffled = sc.parallelize(Seq(1 -> 2), 1).partitionBy(new HashPartitioner(1))
          val first = shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
          val lifecycle =
            sc.env.shuffleManager.asInstanceOf[SparkShuffleManager].getLifecycleManager
          val producers = 4
          val rounds = 128
          val ids = first until first + producers * rounds
          ids.foreach { id =>
            lifecycle.registeredShuffle.add(id)
            lifecycle.shuffleAllocatedWorkers.put(
              id,
              org.apache.celeborn.common.util.JavaUtils.newConcurrentHashMap())
            lifecycle.commitManager.registerShuffle(id, 1, false, 1)
          }

          class CommitOrder extends SparkListener {
            val seen = scala.collection.mutable.ArrayBuffer.empty[Int]
            override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
              case e: CelebornShuffleCommitEvent => seen += e.shuffleId
              case _ =>
            }
          }
          val shared = new CommitOrder
          val logged = new CommitOrder
          sc.addSparkListener(shared)
          sc.listenerBus.addToEventLogQueue(logged)
          val start = new CyclicBarrier(producers)
          val pool = Executors.newFixedThreadPool(producers)
          try {
            val tasks = (0 until producers).map { producer =>
              pool.submit(new Runnable {
                override def run(): Unit = {
                  (0 until rounds).foreach { round =>
                    start.await(10, TimeUnit.SECONDS)
                    lifecycle.receive(StageEnd(first + round * producers + producer))
                  }
                }
              })
            }
            tasks.foreach(_.get(30, TimeUnit.SECONDS))
          } finally {
            pool.shutdownNow()
          }
          sc.listenerBus.waitUntilEmpty()
          assertEquals(ids, shared.seen.sorted)
          assertEquals(shared.seen, logged.seen)
          val rows = new CelebornStatusStore(sc.statusStore.store).shuffleCommits()
          assertEquals(shared.seen.takeRight(2).reverse, rows.map(_.shuffleId))
          rows
        } finally {
          sc.stop()
        }
      CelebornHistoryServerTestUtils.withAppUI(conf, appId) { ui =>
        assertEquals(live, new CelebornStatusStore(ui.store.store).shuffleCommits())
      }
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(logs)
    }
  }

  @Test
  def historyPaginatesCommitInfosAlongsideRegisteredShuffles(): Unit = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("CelebornPluginSuite")
      .set("spark.ui.enabled", "false")
      .set("spark.ui.retainedStages", "2")
    val sc = new SparkContext(conf)
    try {
      val plugin = new CelebornHistoryServerPlugin()
      val listener = plugin.createListeners(
        conf,
        sc.statusStore.store.asInstanceOf[ElementTrackingStore]).head
      listener.onEnvironmentUpdate(SparkListenerEnvironmentUpdate(Map(
        "Spark Properties" -> Seq("spark.plugins" -> classOf[CelebornPlugin].getName))))
      val ui = createUI(sc)
      plugin.setupUI(ui)
      assertTrue(page(ui).contains("No commit results recorded yet."))

      val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
      val bus = new ReplayListenerBus()
      bus.addListener(listener)
      val events = Seq(
        CelebornRegisteredShuffleEvent(1, 5, 4, false, true),
        CelebornShuffleStageEvent(1, 6, 0, Some(7), Some(true)),
        CelebornShuffleStageEvent(1, 6, 1, Some(8), Some(true)),
        CelebornShuffleCommitEvent(9, 10L, dataLost = false))
      val eventClass = classOf[CelebornShuffleCommitEvent].getName
      val legacy =
        s"""{"Event":"$eventClass","shuffleId":7,"commitFilesTimeMs":0,"dataLost":false}"""
      val failed = CelebornShuffleCommitEvent(
        8,
        12L,
        dataLost = true,
        files = Some(2L),
        bytes = Some(20L * 1024 * 1024),
        minEpoch = Some(1),
        maxEpoch = Some(3))
      assertTrue(bus.replay(
        events.iterator.map(event => mapper.writeValueAsString(event)) ++
          Iterator(legacy, mapper.writeValueAsString(failed)),
        "commit-events",
        false,
        _ => true))

      val store = new CelebornStatusStore(sc.statusStore.store)
      assertEquals(
        Seq(
          ShuffleCommitUIData(
            8,
            12L,
            dataLost = true,
            files = Some(2L),
            bytes = Some(20L * 1024 * 1024),
            minEpoch = Some(1),
            maxEpoch = Some(3),
            sequence = 3L),
          ShuffleCommitUIData(7, 0L, dataLost = false, sequence = 2L)),
        store.shuffleCommits())

      val params = Map(
        "registered.page" -> "2",
        "registered.pageSize" -> "1",
        "commits.page" -> "2",
        "commits.pageSize" -> "1")
      val second = page(ui, params)
      val lostRowPattern = (
        "(?s)<td>8</td>\\s*<td>-</td>\\s*<td>12 ms</td>\\s*<td>-</td>\\s*<td>2 \\(20.0 MiB\\)</td>" +
          ".*<td>1 - 3</td>\\s*<td class=\"text-danger\"[^>]*>\\s*Failed\\s*</td>").r
      val succeededRowPattern = (
        "(?s)<td>7</td>\\s*<td>-</td>\\s*<td>0 ms</td>\\s*<td>-</td>\\s*<td>-</td>" +
          ".*<td class=\"text-success\"[^>]*>\\s*Success\\s*</td>").r

      assertTrue(second.contains("<td>6-0</td>"))
      assertFalse(second.contains("<td>6-1</td>"))
      assertTrue(second.contains("Celeborn Shuffle ID"))
      assertTrue(second.contains("Non-empty Files (P / R)"))
      assertTrue(second.contains("Files (Total Size)"))
      assertTrue(second.contains("final parallel file commit (including retries)"))
      assertTrue(second.contains("celeborn.master.estimatedPartitionSize.minSize"))
      assertTrue(second.contains("skew or write failures"))
      assertTrue(succeededRowPattern.findFirstIn(sectionHtml(
        second,
        CelebornShufflePage.CommitSectionId)).isDefined)
      assertFalse(lostRowPattern.findFirstIn(sectionHtml(
        second,
        CelebornShufflePage.CommitSectionId)).isDefined)
      assertTrue(second.contains("commits.page=2"))
      assertTrue(second.contains("commits.pageSize=1"))
      assertTrue(second.contains("registered.pageSize=1"))

      val firstCommitPage = page(ui, params + ("commits.page" -> "1"))
      assertTrue(firstCommitPage.contains("<td>6-0</td>"))
      assertTrue(lostRowPattern.findFirstIn(sectionHtml(
        firstCommitPage,
        CelebornShufflePage.CommitSectionId)).isDefined)

      val zero =
        CelebornShuffleCommitEvent(7, 16L, dataLost = false, files = Some(0L), bytes = Some(0L))
      replay(listener, Seq(zero), "commit-update")
      assertEquals(Seq(7, 8), store.shuffleCommits().map(_.shuffleId))
      val secondWithZero = page(ui, params + ("commits.page" -> "2"))
      assertTrue(secondWithZero.contains("<td>0 (0.0 B)</td>"))
      val sorted = page(
        ui,
        params ++ Map(
          "commits.page" -> "1",
          "commits.sort" -> "Files (Total Size)",
          "commits.desc" -> "true"))
      assertTrue(lostRowPattern.findFirstIn(sectionHtml(
        sorted,
        CelebornShufflePage.CommitSectionId)).isDefined)
    } finally {
      sc.stop()
    }
  }

  @Test
  def historyServerDistinguishesUnavailableRevivesFromZero(): Unit = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("CelebornPluginSuite")
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      val historyPlugin = new CelebornHistoryServerPlugin()
      val listener = historyPlugin.createListeners(
        conf,
        sc.statusStore.store.asInstanceOf[ElementTrackingStore]).head
        .asInstanceOf[CelebornListener]
      val replayBus = new ReplayListenerBus()
      replayBus.addListener(listener)
      val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
      def replayOne(event: SparkListenerEvent): Unit = {
        assertTrue(replayBus.replay(
          Iterator(mapper.writeValueAsString(event)),
          "revive-events",
          false,
          _ => true))
        listener.flush()
      }

      listener.onEnvironmentUpdate(SparkListenerEnvironmentUpdate(Map(
        "Spark Properties" -> Seq("spark.plugins" -> classOf[CelebornPlugin].getName))))
      replayOne(CelebornShuffleAssignmentEvent(3, 1, Map("w1" -> 2)))
      val ui = createUI(sc)
      new CelebornHistoryServerPlugin().setupUI(ui)

      def assertRevives(summary: String, tableShown: Boolean): Unit = {
        val html = page(ui)
        assertEquals(summary, reviveSummary(html))
        assertEquals(tableShown, hasWorkerRevivesTable(html))
      }

      assertRevives("N/A", tableShown = false)
      replayOne(CelebornPartitionReviveReportingEvent())
      assertRevives(
        "Soft Split: 0 | Hard Split: 0 | Push / Replica Failures: 0",
        tableShown = false)
      replayOne(CelebornPartitionReviveEvent(3, 1, Map("w1" -> Map("HARD_SPLIT" -> 2))))
      replayOne(CelebornPartitionReviveReportingEvent())
      assertRevives("Soft Split: 0 | Hard Split: 2 | Push / Replica Failures: 0", tableShown = true)
    } finally {
      sc.stop()
    }
  }

  @Test
  def shuffleAssignmentsAndFetchStatusReportedThroughSparkShuffleManager(): Unit = {
    val conf = localShuffleConf
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      val manager = SparkEnv.get.shuffleManager.asInstanceOf[SparkShuffleManager]
      val assignments = manager.getShuffleAssignmentListener
      val mappings = manager.getShuffleMappingListener
      val store = new CelebornStatusStore(sc.statusStore.store)
      def statuses = {
        sc.listenerBus.waitUntilEmpty()
        store.registeredShuffles().map(row => row.stage.map(_.attempt) -> row.fetchStatus)
      }

      assignments.onShuffleAssigned(3, 1, Map[String, Integer]("w1" -> 2, "w2" -> 4).asJava)
      mappings.onShuffleMapped(1, "1-6-0", 3, PENDING)
      mappings.onShuffleMapped(1, "1-6-1", 3, PENDING)
      assertEquals(Seq(Some(1) -> Some(PENDING), Some(0) -> Some(PENDING)), statuses)
      assertEquals(Seq(ShuffleAssignmentUIData(3, 1, 2, 6, 2, 4)), store.shuffleAssignments())

      mappings.onShuffleMapped(1, "1-6-0", 3, AVAILABLE)
      assertEquals(Seq(Some(1) -> Some(AVAILABLE), Some(0) -> Some(AVAILABLE)), statuses)

      mappings.onShuffleMapped(1, "1-6-0", 3, UNAVAILABLE)
      assertEquals(Seq(Some(1) -> Some(UNAVAILABLE), Some(0) -> Some(UNAVAILABLE)), statuses)
    } finally {
      sc.stop()
    }
  }

  @Test
  def partitionRevivesReportedThroughSparkShuffleManager(): Unit = {
    val conf = localShuffleConf
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      sc.listenerBus.waitUntilEmpty()
      assertEquals(
        Some(WorkerRevivesUIData(Map.empty)),
        new CelebornStatusStore(sc.statusStore.store).workerRevives())
      val ui = createUI(sc)
      new CelebornUITab(new CelebornStatusStore(sc.statusStore.store), ui)
      val emptyHtml = page(ui)
      assertEquals(
        "Soft Split: 0 | Hard Split: 0 | Push / Replica Failures: 0",
        reviveSummary(emptyHtml))
      assertFalse(hasWorkerRevivesTable(emptyHtml))

      val listener =
        SparkEnv.get.shuffleManager.asInstanceOf[SparkShuffleManager].getPartitionReviveListener
      val causes = Map[StatusCode, Integer](StatusCode.HARD_SPLIT -> 2).asJava
      listener.onPartitionsRevived(3, 1, Map("w1" -> causes).asJava)
      sc.listenerBus.post(SparkListenerJobEnd(0, System.currentTimeMillis(), JobSucceeded))
      sc.listenerBus.waitUntilEmpty()

      assertEquals(
        Some(WorkerRevivesUIData(Map("w1" -> Map("HARD_SPLIT" -> 2)))),
        new CelebornStatusStore(sc.statusStore.store).workerRevives())
      val html = page(ui)
      assertEquals(
        "Soft Split: 0 | Hard Split: 2 | Push / Replica Failures: 0",
        reviveSummary(html))
      assertTrue(hasWorkerRevivesTable(html))
      assertTrue(html.contains("Hard Split (Primary)"))
      val note = html.replaceAll("\\s+", " ")
      assertTrue(note.contains("Counts are revived partitions, not individual pushes"))
      assertTrue(note.contains(
        "Splits are counted against the primary worker, even when its replica triggered the split."))
    } finally {
      sc.stop()
    }
  }

  @Test
  def unsupportedShuffleManagerDoesNotReportRevives(): Unit = {
    val conf = localShuffleConf
      .set("spark.shuffle.manager", "sort")
    val sc = new SparkContext(conf)
    try {
      sc.listenerBus.waitUntilEmpty()
      assertEquals(None, new CelebornStatusStore(sc.statusStore.store).workerRevives())
    } finally {
      sc.stop()
    }
  }

  @Test
  def runtimeSparkCoreJarMatchesExpectedIfSet(): Unit = {
    val expected = System.getProperty("expected.spark.version")
    if (expected != null && expected.nonEmpty) {
      val loc = classOf[SparkContext].getProtectionDomain.getCodeSource.getLocation.toURI.getPath
      assertTrue(
        s"Expected spark-core jar for version $expected but loaded from $loc",
        loc.contains(s"spark-core_") && loc.contains(s"-$expected.jar"))
    }
  }

  @Test
  def normalUnregisterRetirementVsFailureAndDataLossSemanticsInPage(): Unit = {
    val store = new InMemoryStore()
    val statusStore = new CelebornStatusStore(store)
    val listener = new CelebornListener(store, new SparkConf())

    // Shuffle 1: available then normal unregister -> Retired (gray, not red).
    listener.onOtherEvent(CelebornRegisteredShuffleEvent(1, 4, 4, false, false))
    listener.onOtherEvent(CelebornShuffleFetchStatusEvent(
      1,
      1,
      AVAILABLE,
      reason = ShuffleMappingReason.STAGE_END))
    listener.onOtherEvent(CelebornShuffleFetchStatusEvent(
      1,
      1,
      UNAVAILABLE,
      reason = ShuffleMappingReason.NORMAL_UNREGISTER))
    // Shuffle 2: final commit data loss then normal unregister -> still Shuffle data lost (red).
    listener.onOtherEvent(CelebornRegisteredShuffleEvent(2, 4, 4, false, false))
    listener.onOtherEvent(CelebornShuffleFetchStatusEvent(2, 2, AVAILABLE))
    listener.onOtherEvent(CelebornShuffleFetchStatusEvent(
      2,
      2,
      SHUFFLE_DATA_LOST,
      fromReducerResponse = false))
    listener.onOtherEvent(CelebornShuffleFetchStatusEvent(
      2,
      2,
      UNAVAILABLE,
      reason = ShuffleMappingReason.NORMAL_UNREGISTER))
    // Shuffle 3: fetch failure -> Unavailable (red) with tooltip.
    listener.onOtherEvent(CelebornRegisteredShuffleEvent(3, 4, 4, false, false))
    listener.onOtherEvent(CelebornShuffleFetchStatusEvent(
      3,
      3,
      UNAVAILABLE,
      reason = ShuffleMappingReason.FETCH_FAILURE))
    // Shuffle 4: stage rerun replaced -> Superseded.
    listener.onOtherEvent(CelebornRegisteredShuffleEvent(4, 4, 4, false, true))
    listener.onOtherEvent(CelebornShuffleStageEvent(4, 4, 0, Some(4)))
    listener.onOtherEvent(CelebornShuffleFetchStatusEvent(
      4,
      4,
      UNAVAILABLE,
      reason = ShuffleMappingReason.STAGE_RERUN_REPLACE))
    // Shuffle 5: transient reducer data loss tooltip distinguishes from final commit loss.
    listener.onOtherEvent(CelebornRegisteredShuffleEvent(5, 4, 4, false, false))
    listener.onOtherEvent(CelebornShuffleFetchStatusEvent(
      5,
      5,
      SHUFFLE_DATA_LOST,
      fromReducerResponse = true))

    val html = renderWithStore(statusStore)
    assertTrue(hasCell(
      sectionHtml(html, CelebornShufflePage.RegisteredSectionId),
      "text-muted",
      "Retired"))
    assertTrue(hasCell(
      sectionHtml(html, CelebornShufflePage.RegisteredSectionId),
      "text-danger",
      "Shuffle data lost"))
    assertTrue(hasCell(
      sectionHtml(html, CelebornShufflePage.RegisteredSectionId),
      "text-danger",
      "Unavailable"))
    assertTrue(hasCell(
      sectionHtml(html, CelebornShufflePage.RegisteredSectionId),
      "text-muted",
      "Superseded"))
    assertTrue(html.contains("Final commit data loss"))
    assertTrue(html.contains("Reported by reducer file-group response"))
    assertTrue(html.contains("normal lifecycle, not an error"))
  }

  private def renderWithStore(statusStore: CelebornStatusStore): String = {
    val sc =
      new SparkContext(new SparkConf().setMaster("local[1]").setAppName("CelebornPluginSuite")
        .setAppName("CelebornPluginSuite-render")
        .set("spark.ui.enabled", "false"))
    try {
      val ui = createUI(sc)
      new CelebornUITab(statusStore, ui)
      page(ui, Map.empty)
    } finally {
      sc.stop()
    }
  }

  @Test
  def crossTableShuffleFilterLinksAndNormalizedParams(): Unit = {
    val store = new InMemoryStore()
    val statusStore = new CelebornStatusStore(store)
    val listener = new CelebornListener(store, new SparkConf())
    listener.onEnvironmentUpdate(SparkListenerEnvironmentUpdate(Map(
      "Spark Properties" -> Seq("spark.plugins" -> classOf[CelebornPlugin].getName))))

    Seq(1, 2).foreach { id =>
      listener.onOtherEvent(CelebornRegisteredShuffleEvent(id, 3, 4, false, false))
      listener.onOtherEvent(CelebornShuffleStageEvent(
        id,
        id + 10,
        0,
        Some(id * 10),
        fetchStatus = Some(AVAILABLE)))
      listener.onOtherEvent(CelebornShuffleCommitEvent(
        shuffleId = id * 10,
        commitFilesTimeMs = 10L,
        dataLost = false,
        files = Some(3L),
        bytes = Some(2L * 1024 * 1024),
        appShuffleId = Some(id),
        primaryFiles = Some(20L),
        replicaFiles = Some(20L),
        commitRetryTimes = Some(1L),
        failedWorkers = Some(0),
        partitionSizeThresholdBytes = Some(8L * 1024 * 1024)))
      listener.onOtherEvent(CelebornPartitionReviveEvent(
        id * 10,
        id,
        Map("w1" -> Map("SOFT_SPLIT" -> 2))))
    }

    val conf = new SparkConf().setMaster("local[1]").setAppName("CelebornPluginSuite").set(
      "spark.ui.enabled",
      "false")
    val sc = new SparkContext(conf)
    try {
      val ui = createUI(sc)
      new CelebornUITab(statusStore, ui)
      val allHtml = page(ui)
      // Non-empty files show all non-empty committed files, not just >=8MiB large files.
      val commitSectionAll = sectionHtml(allHtml, CelebornShufflePage.CommitSectionId)
      assertTrue(commitSectionAll.contains("<td>20 / 20</td>"))
      assertTrue(commitSectionAll.contains("<td>3 (2.0 MiB)</td>"))

      val filteredHtml = page(ui, Map("sparkShuffleId" -> "1", "commits.pageSize" -> "99999"))
      val commitSec = sectionHtml(filteredHtml, CelebornShufflePage.CommitSectionId)
      assertTrue(commitSec.contains("Showing 1 of 2 retained records."))
      assertTrue(commitSec.contains("<td>10</td>"))
      assertFalse(commitSec.contains("<td>20</td>"))

      val regSec = sectionHtml(filteredHtml, CelebornShufflePage.RegisteredSectionId)
      assertTrue(regSec.contains("Showing 1 of 2 retained records."))
      assertFalse(regSec.contains("<td>20-0</td>"))

      val revSec = sectionHtml(filteredHtml, CelebornShufflePage.RevivesSectionId)
      assertTrue(revSec.contains("Showing 1 of 2 shuffles with revives (filtered)."))

      // Links carry cross-table filter and normalized pageSize (200 cap, invalid page dropped).
      assertTrue(commitSec.contains("sparkShuffleId=1"))
      assertFalse(commitSec.contains("99999"))

      val badParamHtml = page(ui, Map("commits.sort" -> "bogus-column", "registered.page" -> "-5"))
      val regBad = sectionHtml(badParamHtml, CelebornShufflePage.RegisteredSectionId)
      assertFalse(regBad.contains("commits.sort=bogus-column"))
      assertFalse(regBad.contains("registered.page=-5"))

      // X-Forwarded-Context injection attempt is stripped from generated table hrefs.
      val evilHtml = page(
        ui,
        Map("registered.page" -> "1"),
        Map("X-Forwarded-Context" -> "/bad\"><script>alert(1)</script>"))
      assertFalse(evilHtml.contains("<script>alert(1)</script>"))
    } finally {
      sc.stop()
    }
  }

  @Test
  def commitSortingBySizeBytesAndNoneLastAndDefaultArrows(): Unit = {
    val store = new InMemoryStore()
    val statusStore = new CelebornStatusStore(store)
    val listener = new CelebornListener(store, new SparkConf())
    listener.onOtherEvent(CelebornShuffleCommitEvent(11, 10L, false, Some(2L), Some(100L)))
    listener.onOtherEvent(CelebornShuffleCommitEvent(12, 10L, false, Some(1L), Some(1L << 30)))
    listener.onOtherEvent(CelebornShuffleCommitEvent(13, 10L, false))
    listener.onOtherEvent(CelebornRegisteredShuffleEvent(1, 8, 4, false, false))
    listener.onOtherEvent(CelebornRegisteredShuffleEvent(2, 16, 4, false, false))
    listener.onOtherEvent(CelebornShuffleStageEvent(1, 1, 0, Some(1)))
    listener.onOtherEvent(CelebornShuffleStageEvent(2, 2, 0, Some(2)))

    val sc =
      new SparkContext(new SparkConf().setMaster("local[1]").setAppName("CelebornPluginSuite").set(
        "spark.ui.enabled",
        "false"))
    try {
      val ui = createUI(sc)
      new CelebornUITab(statusStore, ui)

      def commitRowOrder(html: String): Seq[String] = {
        val sec = sectionHtml(html, CelebornShufflePage.CommitSectionId)
        "(?s)<tr>\\s*<td>(1[123])</td>\\s*<td>".r.findAllMatchIn(sec).map(_.group(1)).toList
      }
      // Default order is Celeborn Shuffle ID desc with arrow indicator on header.
      assertEquals(List("13", "12", "11"), commitRowOrder(page(ui)))
      assertTrue(page(ui).contains("Celeborn Shuffle ID ▾"))

      val desc = page(ui, Map("commits.sort" -> "Files (Total Size)", "commits.desc" -> "true"))
      assertEquals(List("12", "11", "13"), commitRowOrder(desc))
      val asc = page(ui, Map("commits.sort" -> "Files (Total Size)", "commits.desc" -> "false"))
      assertEquals(List("11", "12", "13"), commitRowOrder(asc))

      // Default sort on Registered Shuffles shows arrow and descending Spark Shuffle ID.
      assertTrue(page(ui).contains("Spark Shuffle ID ▾"))
      val regHtml = sectionHtml(page(ui), CelebornShufflePage.RegisteredSectionId)
      assertTrue(regHtml.contains("registered.sort=Mappers&amp;registered.desc=true"))
      assertTrue(regHtml.contains("registered.sort=Mode&amp;registered.desc=false"))
    } finally {
      sc.stop()
    }
  }

  @Test
  def overviewCelebornPushAndRatioReflectBatchedPerShuffleSummaries(): Unit = {
    val store = new InMemoryStore()
    val statusStore = new CelebornStatusStore(store)
    val listener = new CelebornListener(store, new SparkConf())
    listener.onOtherEvent(CelebornShuffleWriteStatsBatchEvent(Seq(
      ShuffleWriteStatItem(5, 3, 1000L, 200L, 4L),
      ShuffleWriteStatItem(6, 4, 1000L, 100L, 4L))))
    val html = renderWithStore(statusStore)
    val ov = sectionHtml(html, CelebornShufflePage.OverviewSectionId)
    // Sum of per-shuffle compressed = 300 B; uncompressed = 2000 B; ratio = 2000/300 = 6.67.
    val expectedBytes = org.apache.spark.util.Utils.bytesToString(300L)
    val expectedRatio =
      s"${org.apache.spark.util.Utils.bytesToString(2000L)} / ${expectedBytes} = 6.67"
    assertTrue(ov.contains(s"<span>$expectedBytes</span>"))
    assertTrue(ov.contains(expectedRatio))
  }

  @Test
  def perShuffleWriteStatsIdempotentBatchAndLegacyReplay(): Unit = {
    val store = new InMemoryStore()
    val statusStore = new CelebornStatusStore(store)
    val listener = new CelebornListener(store, new SparkConf())
    listener.onOtherEvent(CelebornRegisteredShuffleEvent(3, 4, 4, false, false))
    listener.onOtherEvent(CelebornShuffleStageEvent(3, 5, 0, Some(5)))

    val batch = CelebornShuffleWriteStatsBatchEvent(
      Seq(ShuffleWriteStatItem(5, 3, 1000L, 200L, 4L)))
    listener.onOtherEvent(batch)
    listener.onOtherEvent(batch)
    val statsAfterBatch = statusStore.shuffleWriteStats()(5)
    assertEquals(1000L, statsAfterBatch.uncompressedBytes)
    assertEquals(200L, statsAfterBatch.compressedBytes)
    assertEquals(4L, statsAfterBatch.reportedMappers)

    listener.onOtherEvent(new CelebornMapperMetricsEvent(5, 500L, 100L))
    listener.onOtherEvent(new CelebornMapperMetricsEvent(5, 500L, 100L))
    // Legacy events accumulate onto legacy totals; test separate physical shuffle for pure legacy sum.
    listener.onOtherEvent(new CelebornMapperMetricsEvent(6, 300L, 60L))
    listener.onOtherEvent(new CelebornMapperMetricsEvent(6, 300L, 60L))
    val legacyRow = statusStore.shuffleWriteStats()(6)
    assertEquals(600L, legacyRow.uncompressedBytes)
    assertEquals(120L, legacyRow.compressedBytes)
    assertEquals(2L, legacyRow.reportedMappers)

    val html = renderWithStore(statusStore)
    assertTrue(sectionHtml(html, CelebornShufflePage.RegisteredSectionId).contains("Write / Ratio"))
    assertTrue(html.contains("(5.00)"))
  }

  @Test
  def healthQuotaAlertsWorkerDisplayAndEffectiveConfRendering(): Unit = {
    val store = new InMemoryStore()
    val statusStore = new CelebornStatusStore(store)
    val listener = new CelebornListener(store, new SparkConf())
    val uid = "1.2.3.4:1001:1002:1003:1004"
    val uid2 = "2001:db8::1:2001:2002:2003:2004"
    listener.onOtherEvent(CelebornShuffleAssignmentEvent(5, 3, Map(uid -> 4, "workerA" -> 2)))
    listener.onOtherEvent(CelebornHealthSnapshotEvent(
      timestampMs = 200000L,
      lastSuccessHeartbeatMs = 180000L,
      heartbeatStatus = "REQUEST_FAILED",
      quotaAvailable = false,
      quotaReason = "disk quota full",
      allocatedWorkerCount = 2,
      excludedWorkerCount = 1,
      shuttingWorkerCount = 1,
      registeredShufflesOnMaster = 3,
      excludedWorkerReasons = Map(uid -> "WORKER_UNRESPONSIVE"),
      excludedWorkerTimestampsMs = Map(uid -> 190000L),
      shuttingWorkers = Seq(uid2),
      fallbackTotals = Map("org.apache.spark.shuffle.celeborn.QuotaFallbackPolicy" -> 4L),
      heartbeatIntervalMs = 10000L))

    val html = renderWithStore(statusStore)
    assertTrue(html.contains("alert alert-danger"))
    assertTrue(html.contains("Storage quota exceeded:"))
    assertTrue(html.contains("disk quota full"))
    assertTrue(html.contains("Application heartbeat status: REQUEST_FAILED"))
    assertTrue(html.contains("Exceeded: disk quota full"))
    assertTrue(html.contains("Quota Exceeded"))
    assertTrue(html.contains("Fallback by Policy Reason"))

    val workersHtml = sectionHtml(html, CelebornShufflePage.WorkersSectionId)
    assertTrue(workersHtml.contains("1.2.3.4:1002"))
    // Each worker must be its own <tr> row (not bare <td> cells).
    assertTrue(workersHtml.split("<tr").length - 1 >= 3)
    assertTrue(workersHtml.contains("<td title=") || workersHtml.contains("<td>"))
    assertTrue(workersHtml.contains("rpcPort=1001"))
    assertTrue(workersHtml.contains("replicatePort=1004"))
    assertTrue(workersHtml.contains("workerA"))
    assertTrue(workersHtml.contains("Excluded: WORKER_UNRESPONSIVE"))
    assertTrue(workersHtml.contains("Shutting"))

    assertTrue(html.contains(
      "Effective non-default client configuration snapshot not available in this log"))
    listener.onOtherEvent(CelebornEffectiveConfEvent(
      Seq("celeborn.client.push.replicate.enabled" -> "false"),
      Map("celeborn.client.push.replicate.enabled" -> "true")))
    val html2 = renderWithStore(statusStore)
    val cfgHtml = sectionHtml(html2, CelebornShufflePage.ConfigSectionId)
    assertTrue(cfgHtml.contains("Effective Celeborn Client Conf (Non-default)"))
    assertTrue(cfgHtml.contains("celeborn.client.push.replicate.enabled"))
    assertTrue(cfgHtml.contains(
      "<tr><td>celeborn.client.push.replicate.enabled</td><td>false</td><td>true</td></tr>"))

    // Redaction helpers cover Spark, Celeborn and underscore/private key variants.
    val redacted = SparkUiCompat.redactProperties(
      new SparkConf(),
      Seq(
        "spark.celeborn.storage.oss.access_key" -> "ak-value",
        "spark.celeborn.auth.privateKey" -> "pem-value",
        "spark.celeborn.db.password" -> "pw-value",
        "spark.celeborn.master.endpoints" -> "host:9097")).toMap
    assertEquals("*********(redacted)", redacted("spark.celeborn.storage.oss.access_key"))
    assertEquals("*********(redacted)", redacted("spark.celeborn.auth.privateKey"))
    assertEquals("*********(redacted)", redacted("spark.celeborn.db.password"))
    assertEquals("host:9097", redacted("spark.celeborn.master.endpoints"))
  }

  @Test
  def unoptedReplayListenerIgnoresAllOptionalEventTypesAndSkipsTab(): Unit = {
    val store = new InMemoryStore()
    val statusStore = new CelebornStatusStore(store)
    val listener = new CelebornListener(store, new SparkConf(), requirePluginOptIn = true)
    listener.onEnvironmentUpdate(SparkListenerEnvironmentUpdate(Map(
      "Spark Properties" -> Seq("spark.celeborn.master.endpoints" -> "host:9097"))))
    listener.onOtherEvent(CelebornShuffleAssignmentEvent(3, 1, Map("w1" -> 2)))
    listener.onOtherEvent(CelebornPartitionReviveEvent(3, 1, Map("w1" -> Map("SOFT_SPLIT" -> 1))))
    listener.onOtherEvent(CelebornPartitionReviveReportingEvent())
    listener.onOtherEvent(CelebornShuffleWriteStatsBatchEvent(Seq(ShuffleWriteStatItem(
      3,
      1,
      10L,
      5L,
      1L))))
    listener.onOtherEvent(CelebornEffectiveConfEvent(Seq("a" -> "b"), Map.empty))
    listener.onOtherEvent(CelebornHealthSnapshotEvent(
      1L,
      1L,
      "SUCCESS",
      true,
      "",
      0,
      0,
      0,
      0,
      Map.empty,
      Map.empty,
      Seq.empty,
      Map.empty))
    listener.onOtherEvent(CelebornShuffleCommitEvent(3, 1L, dataLost = false))

    assertFalse(statusStore.extensionEnabled())
    assertTrue(statusStore.shuffleAssignments().isEmpty)
    assertEquals(0L, store.count(classOf[ShuffleWriteStatsUIData]))
    assertEquals(0L, store.count(classOf[ShuffleReviveUIData]))
    assertEquals(0L, store.count(classOf[ShuffleCommitUIData]))
    assertTrue(statusStore.workerRevives().isEmpty)
    assertTrue(statusStore.health().isEmpty)
    assertTrue(statusStore.effectiveConf().isEmpty)

    val sc =
      new SparkContext(new SparkConf().setMaster("local[1]").setAppName("CelebornPluginSuite").set(
        "spark.ui.enabled",
        "false"))
    try {
      val ui = createUI(sc)
      new CelebornHistoryServerPlugin().setupUI(ui)
      assertFalse(ui.getTabs.exists(_.prefix == "celeborn"))
    } finally {
      sc.stop()
    }
  }

  @Test
  def selfContainedCollapseMarkupBridgeAndParameterBounds(): Unit = {
    val store = new InMemoryStore()
    val statusStore = new CelebornStatusStore(store)
    val listener = new CelebornListener(store, new SparkConf())
    (0 until 30).foreach { i =>
      listener.onOtherEvent(CelebornShuffleCommitEvent(i, 1L, false, Some(1L), Some(100L)))
    }
    val sc =
      new SparkContext(new SparkConf().setMaster("local[1]").setAppName("CelebornPluginSuite").set(
        "spark.ui.enabled",
        "false"))
    try {
      val ui = createUI(sc)
      new CelebornUITab(statusStore, ui)
      val html = page(ui)
      assertFalse(html.contains("onClick="))
      assertFalse(html.contains("collapseTable("))
      val rootStart = html.indexOf("id=\"celeborn-page-root\"")
      val ourBodyHtml = if (rootStart >= 0) html.substring(rootStart) else html
      assertFalse(ourBodyHtml.contains("row-fluid"))
      assertFalse(ourBodyHtml.contains("span12"))
      assertFalse(ourBodyHtml.contains("alert-error"))
      // Filter form itself must not rely on BS4-only form-inline (Spark's own PagedTable nav may use version-specific classes).
      val filterFormTag =
        "<form action=\"[^\"]*#aggregated-celebornRegisteredShuffles\"[^>]*>".r.findFirstIn(
          html).getOrElse("")
      assertFalse(filterFormTag.contains("form-inline"))
      assertTrue(html.contains("celeborn-expand-all"))
      assertTrue(html.contains("celeborn-collapse-all"))
      assertTrue(html.contains("data-collapse-target"))
      assertTrue(html.contains("localStorage"))
      // Single inline script emitted once.
      assertEquals(html.indexOf("(function () {"), html.lastIndexOf("(function () {"))

      val bridged = SparkUiCompat.headerSparkPage(
        mockRequest(Map.empty),
        "Test Title",
        Seq(<p>hello</p>),
        ui.getTabs.head.asInstanceOf[org.apache.spark.ui.SparkUITab])
      assertFalse(bridged.isEmpty)

      // Extreme parameters never throw and are bounded/clamped.
      val extreme = page(
        ui,
        Map(
          "commits.pageSize" -> "99999999",
          "commits.page" -> "999999999999999999999",
          "registered.page" -> "0",
          "registered.sort" -> "unknown-column",
          "registered.desc" -> "maybe",
          "sparkShuffleId" -> ""))
      assertTrue(extreme.contains("Celeborn Shuffle"))
      assertFalse(extreme.contains("Enter a non-negative Spark shuffle ID."))
      assertFalse(extreme.contains("No matching shuffles."))
      assertTrue(page(ui, Map("sparkShuffleId" -> "1.5")).contains(
        "Enter a non-negative Spark shuffle ID."))

      // Safe uiRoot rejects hostile X-Forwarded-Context characters.
      assertEquals(
        "",
        SparkUiCompat.safeUiRoot(mockRequest(
          Map.empty,
          Map("X-Forwarded-Context" -> "/a\" onload=\"x"))))
      assertEquals(
        "/proxy/app_1",
        SparkUiCompat.safeUiRoot(mockRequest(
          Map.empty,
          Map("X-Forwarded-Context" -> "/proxy/app_1"))))
    } finally {
      sc.stop()
    }
  }

  @Test
  def nonFatalRenderFailureUsesCleanAlertAndFatalErrorIsNotSwallowed(): Unit = {
    val store = new InMemoryStore()
    val failingStore = new CelebornStatusStore(store) {
      override def aggregatedTaskInfo(): AggregatedTaskInfoUIData =
        throw new IllegalStateException("simulated store failure <script>")
    }
    val fatalStore = new CelebornStatusStore(store) {
      override def aggregatedTaskInfo(): AggregatedTaskInfoUIData =
        throw new OutOfMemoryError("fatal oom")
    }
    val sc =
      new SparkContext(new SparkConf().setMaster("local[1]").setAppName("CelebornPluginSuite").set(
        "spark.ui.enabled",
        "false"))
    try {
      val ui1 = createUI(sc)
      new CelebornUITab(failingStore, ui1)
      val html = page(ui1)
      assertTrue(html.contains("alert alert-danger"))
      assertTrue(html.contains("Failed to render the Celeborn page"))
      assertFalse(html.contains("simulated store failure <script>"))
      assertTrue(html.contains("simulated store failure &lt;script&gt;"))

      val ui2 = createUI(sc)
      new CelebornUITab(fatalStore, ui2)
      try {
        page(ui2)
        fail("OutOfMemoryError must not be swallowed")
      } catch {
        case e: OutOfMemoryError => assertEquals("fatal oom", e.getMessage)
      }
    } finally {
      sc.stop()
    }
  }

  @Test
  def newEventJsonRoundTripsAndHistoryLinksRespectNonEmptyBasePath(): Unit = {
    val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
    val events: Seq[SparkListenerEvent] = Seq(
      CelebornShuffleFetchStatusEvent(
        1,
        5,
        UNAVAILABLE,
        fromReducerResponse = false,
        reason = "FETCH_FAILURE"),
      CelebornShuffleCommitEvent(
        shuffleId = 5,
        commitFilesTimeMs = 12L,
        dataLost = true,
        appShuffleId = Some(2),
        primaryFiles = Some(30L),
        replicaFiles = Some(28L),
        failedPrimaryFiles = Some(1L),
        failedReplicaFiles = Some(0L),
        commitRetryTimes = Some(2L),
        failedWorkers = Some(1),
        partitionSizeThresholdBytes = Some(8388608L),
        storageTypeCounts = Map("SSD" -> 30L)),
      CelebornShuffleWriteStatsBatchEvent(Seq(ShuffleWriteStatItem(5, 2, 1000L, 300L, 4L))),
      CelebornHealthSnapshotEvent(
        10L,
        9L,
        "SUCCESS",
        true,
        "",
        3,
        1,
        0,
        2,
        Map("w" -> "EXCLUDED"),
        Map("w" -> 8L),
        Seq("w2"),
        Map("p" -> 7L),
        10000L),
      CelebornEffectiveConfEvent(Seq("celeborn.a" -> "1"), Map("celeborn.a" -> "0")),
      CelebornBuildInfoEvent("v1", "c1", "r1", Some("4.2.0"), Some("org.example.Manager")))
    events.foreach { ev =>
      val restored = mapper.readValue(mapper.writeValueAsString(ev), classOf[SparkListenerEvent])
      assertEquals(ev, restored)
    }

    // Legacy JSON missing new optional fields deserializes to default values.
    val commitClass = classOf[CelebornShuffleCommitEvent].getName
    val oldCommitJson =
      s"""{"Event":"$commitClass","shuffleId":3,"commitFilesTimeMs":1,"dataLost":false}"""
    val oldCommit = mapper.readValue(oldCommitJson, classOf[SparkListenerEvent])
      .asInstanceOf[CelebornShuffleCommitEvent]
    assertEquals(None, oldCommit.appShuffleId)
    assertEquals(Map.empty, oldCommit.storageTypeCounts)

    val store = new InMemoryStore()
    val statusStore = new CelebornStatusStore(store)
    val listener = new CelebornListener(store, new SparkConf())
    listener.onOtherEvent(CelebornRegisteredShuffleEvent(1, 3, 4, false, false))
    listener.onOtherEvent(CelebornShuffleStageEvent(1, 2, 0, Some(1)))
    listener.onOtherEvent(CelebornShuffleCommitEvent(1, 5L, false, appShuffleId = Some(1)))

    val conf = new SparkConf()
    val sc =
      new SparkContext(new SparkConf().setMaster("local[1]").setAppName("CelebornPluginSuite").set(
        "spark.ui.enabled",
        "false"))
    try {
      val ui = SparkUI.create(
        Some(sc),
        sc.statusStore,
        conf,
        new SecurityManager(conf),
        "app",
        "/history/app-123/1",
        System.currentTimeMillis())
      new CelebornUITab(statusStore, ui)
      val html = page(ui)
      assertTrue(html.contains("/history/app-123/1/celeborn/"))
      assertTrue(html.contains("/history/app-123/1/celeborn/?sparkShuffleId=1"))
    } finally {
      sc.stop()
    }
  }

  @Test
  def pluginAccumulatedPerfFlushesSingleBatchEventAndReplays(): Unit = {
    val sc = new SparkContext(
      localShuffleConf
        .set("spark.plugins", "") // instantiate our plugin manually to control flush timing
        .set("spark.eventLog.enabled", "false"))
    val plugin = new CelebornDriverPlugin()
    try {
      plugin.init(sc, null)
      plugin.registerMetrics(sc.applicationId, null)

      val captured = new java.util.concurrent.CopyOnWriteArrayList[CelebornShufflePerfBatchEvent]()
      sc.addSparkListener(new SparkListener {
        override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
          case e: CelebornShufflePerfBatchEvent => captured.add(e)
          case _ =>
        }
      })

      val wm =
        new org.apache.celeborn.common.protocol.message.ControlMessages.MapperMetrics(1000L, 500L)
          .withSerializeTimeNanos(3L * 1000000L)
          .withCompressTimeNanos(7L * 1000000L)
          .withSlowPushCount(2L)
          .withMaxPushRttNanos(9L * 1000000L)
      plugin.accumulateWritePerf(6, wm)
      plugin.accumulateReadPerf(new org.apache.celeborn.client.listener.ShuffleReadMetricsBatch(
        org.apache.celeborn.common.protocol.message.ControlMessages.ReadTotalsDelta(
          chunkWaitTimeNanos = 11L * 1000000L,
          decompressTimeNanos = 5L * 1000000L,
          copyTimeNanos = 2L * 1000000L),
        java.util.Collections.singletonList(
          org.apache.celeborn.common.protocol.message.ControlMessages.ShuffleReadDelta(
            6,
            3,
            4096L,
            4L,
            11L * 1000000L,
            5L * 1000000L,
            2L * 1000000L)),
        java.util.Collections.emptyList()))

      // Immediate flush (no 30s wait): posts exactly one cumulative snapshot to the Spark bus.
      plugin.flushPerfStats()
      sc.listenerBus.waitUntilEmpty()
      // Second flush when nothing is dirty emits nothing.
      plugin.flushPerfStats()
      sc.listenerBus.waitUntilEmpty()

      assertEquals(1, captured.size())
      val liveStore = new CelebornStatusStore(sc.statusStore.store)
      assertEquals(3L * 1000000L, liveStore.shuffleWriteTimingTotals().get.serializeTimeNs)
      assertEquals(11L * 1000000L, liveStore.shuffleReadTimingTotals().get.chunkWaitTimeNs)

      // JSON round-trip (same format Spark writes for custom SparkListenerEvents) replays identically.
      val replayStore = new InMemoryStore()
      val replayListener =
        new CelebornListener(replayStore, new SparkConf(), requirePluginOptIn = true)
      val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
      val eventJson = mapper.writeValueAsString(captured.get(0))
      val events = Seq(
        SparkListenerEnvironmentUpdate(Map("Spark Properties" -> Seq(
          "spark.plugins" -> classOf[CelebornPlugin].getName))),
        mapper.readValue(eventJson, classOf[SparkListenerEvent]))
      replay(replayListener, events, "perf-flush-json")
      val replayStatus = new CelebornStatusStore(replayStore)
      assertEquals(liveStore.shuffleWriteTimingTotals(), replayStatus.shuffleWriteTimingTotals())
      assertEquals(liveStore.shuffleReadTimingTotals(), replayStatus.shuffleReadTimingTotals())
      assertEquals(liveStore.shufflePerfReads(), replayStatus.shufflePerfReads())
    } finally {
      plugin.shutdown()
      sc.stop()
    }
  }

  @Test
  def perfBatchJsonRoundTripsAndReplaysFromEventLogJson(): Unit = {
    val w1 =
      new org.apache.celeborn.common.meta.WorkerInfo("w-host-1", 101, 102, 103, 104).toUniqueId
    val w2 =
      new org.apache.celeborn.common.meta.WorkerInfo("w-host-2", 201, 202, 203, 204).toUniqueId
    val ev1 = CelebornShufflePerfBatchEvent(
      timestampMs = 1000L,
      collectionEnabled = true,
      writeTotals = ShuffleWriteTimingTotals(
        serializeTimeNs = 100L,
        copyTimeNs = 50L,
        queueWaitTimeNs = 200L,
        slowPushCount = 3L,
        maxPushRttNs = 900L),
      writeItems = Seq(ShuffleWriteTimingItem(
        5,
        Int.MinValue,
        ShuffleWriteTimingTotals(serializeTimeNs = 100L))),
      pushWorkers = Seq(WorkerPushStatItem(w1, 4L, 10000L, 400L, 1L, "push timeout", 1L, 2L)),
      readTotals = ShuffleReadTimingTotals(
        chunkWaitTimeNs = 600L,
        decompressTimeNs = 70L,
        copyTimeNs = 30L,
        retryCount = 2L,
        maxChunkRttNs = 800L),
      readItems = Seq(ShuffleReadStatItem(5, 2, 4096L, 8L, 600L, 70L, 30L)),
      fetchWorkers = Seq(WorkerFetchStatItem(w2, 8L, 9000L, 800L, 200L)))
    val ev2 =
      ev1.copy(timestampMs = 2000L, writeTotals = ev1.writeTotals.copy(serializeTimeNs = 250L))

    val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
    assertEquals(ev1, mapper.readValue(mapper.writeValueAsString(ev1), classOf[SparkListenerEvent]))

    // Missing optional fields in older/partial JSON fall back to case class defaults.
    val partialJson =
      s"""{"Event":"${classOf[CelebornShufflePerfBatchEvent].getName}","timestampMs":7}"""
    val partial = mapper.readValue(partialJson, classOf[SparkListenerEvent])
      .asInstanceOf[CelebornShufflePerfBatchEvent]
    assertEquals(7L, partial.timestampMs)
    assertEquals(ShuffleWriteTimingTotals(), partial.writeTotals)
    assertTrue(partial.writeItems.isEmpty)

    // Live accumulation on store A via two snapshots vs History Server replay from JSON strings on store B.
    val liveStore = new InMemoryStore()
    val liveListener = new CelebornListener(liveStore, new SparkConf())
    liveListener.onOtherEvent(ev1)
    liveListener.onOtherEvent(ev2)

    val replayStore = new InMemoryStore()
    val replayListener =
      new CelebornListener(replayStore, new SparkConf(), requirePluginOptIn = true)
    replay(
      replayListener,
      Seq(
        SparkListenerEnvironmentUpdate(Map("Spark Properties" -> Seq(
          "spark.plugins" -> classOf[CelebornPlugin].getName))),
        ev1,
        ev2),
      "perf-json-replay")

    val liveStatus = new CelebornStatusStore(liveStore)
    val replayStatus = new CelebornStatusStore(replayStore)
    assertEquals(liveStatus.shuffleWriteTimingTotals(), replayStatus.shuffleWriteTimingTotals())
    assertEquals(250L, replayStatus.shuffleWriteTimingTotals().get.serializeTimeNs)
    assertEquals(liveStatus.shufflePerfWrites(), replayStatus.shufflePerfWrites())
    assertEquals(
      liveStatus.workerPushCosts().map(_.workerId).sorted,
      replayStatus.workerPushCosts().map(_.workerId).sorted)
    assertEquals(
      liveStatus.workerFetchCosts().map(_.fetchBytes).sum,
      replayStatus.workerFetchCosts().map(_.fetchBytes).sum)
  }

  @Test
  def historyServerReplaysPerfBatchIntoNewSectionsAndPageRenders(): Unit = {
    val logs = java.nio.file.Files.createTempDirectory("celeborn-perf-hs").toFile()
    try {
      val conf = localShuffleConf
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      val w1 =
        new org.apache.celeborn.common.meta.WorkerInfo("w-host-1", 101, 102, 103, 104).toUniqueId
      val w2 =
        new org.apache.celeborn.common.meta.WorkerInfo("w-host-2", 201, 202, 203, 204).toUniqueId
      val ev = CelebornShufflePerfBatchEvent(
        timestampMs = System.currentTimeMillis(),
        collectionEnabled = true,
        writeTotals = ShuffleWriteTimingTotals(
          serializeTimeNs = 25L * 1000000L,
          queueWaitTimeNs = 40L * 1000000L,
          slowPushCount = 7L),
        writeItems = Seq(ShuffleWriteTimingItem(
          4,
          Int.MinValue,
          ShuffleWriteTimingTotals(serializeTimeNs = 25L * 1000000L, slowPushCount = 7L))),
        pushWorkers = Seq(WorkerPushStatItem(
          w1,
          10L,
          2048000L,
          50L * 1000000L,
          2L,
          "push timeout <x>",
          1L,
          0L)),
        readTotals = ShuffleReadTimingTotals(
          chunkWaitTimeNs = 120L * 1000000L,
          decompressTimeNs = 30L * 1000000L,
          copyTimeNs = 10L * 1000000L,
          slowChunkCount = 5L),
        readItems = Seq(ShuffleReadStatItem(
          4,
          4,
          1024L * 1024L,
          20L,
          120L * 1000000L,
          30L * 1000000L,
          10L * 1000000L)),
        fetchWorkers = Seq(WorkerFetchStatItem(w2, 20L, 2097152L, 80L * 1000000L, 20L * 1000000L)))
      try {
        sc.listenerBus.post(ev)
        sc.listenerBus.waitUntilEmpty()
        val store = new CelebornStatusStore(sc.statusStore.store)
        assertEquals(Some(ev.writeTotals), store.shuffleWriteTimingTotals())
        assertEquals(1, store.shufflePerfWrites().size)
      } finally {
        sc.stop()
      }

      CelebornHistoryServerTestUtils.withAppUI(conf, appId) { ui =>
        val html = page(ui)
        assertTrue(html.contains("Failed to render the Celeborn page") == false)
        assertTrue(html.contains("id=\"aggregated-celebornShufflePerf\""))
        assertTrue(html.contains("id=\"aggregated-celebornWorkerCost\""))
        assertTrue(html.contains("Shuffle Write Times"))
        assertTrue(html.contains("Shuffle Read Times"))
        assertTrue(html.contains("Push &amp; Fetch Cost by Worker"))
        assertTrue(sectionHtml(html, CelebornShufflePage.ShufflePerfSectionId)
          .contains("Background Compress"))
        // Worker cost section expands when pushCost sort params are in URL.
        val costHtml = page(ui, Map("pushCost.sort" -> "Push Bytes"))
        assertTrue(sectionHtml(costHtml, CelebornShufflePage.WorkerCostSectionId)
          .contains("w-host-1:102"))
      }
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(logs)
    }
  }
}
