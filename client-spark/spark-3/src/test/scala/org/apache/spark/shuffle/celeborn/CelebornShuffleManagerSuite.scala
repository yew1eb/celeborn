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

import org.apache.spark.{SparkConf, SparkContext, SparkVersionUtil}
import org.apache.spark.sql.internal.SQLConf
import org.junit
import org.junit.Assert
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.internal.Logging

@RunWith(classOf[JUnit4])
class SparkShuffleManagerSuite extends Logging {
  @junit.Test
  def testFallBack(): Unit = {
    val conf = new SparkConf().setIfMissing("spark.master", "local")
      .setIfMissing(
        "spark.shuffle.manager",
        "org.apache.spark.shuffle.celeborn.SparkShuffleManager")
      .set(s"spark.${CelebornConf.MASTER_ENDPOINTS.key}", "localhost:9097")
      .set(s"spark.${CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED.key}", "false")
      .set("spark.shuffle.service.enabled", "false")
      .set("spark.shuffle.useOldFetchProtocol", "true")
      .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "true")
      .setAppName("test")
    val sc = new SparkContext(conf)
    // scalastyle:off println
    sc.parallelize(1 to 1000, 2).map { i => (i, Range(1, 100).mkString(",")) }
      .groupByKey(16).count()
    // scalastyle:on println
    sc.stop()
  }

  @junit.Test
  def testClusterNotAvailable(): Unit = {
    val conf = new SparkConf().setIfMissing("spark.master", "local")
      .setIfMissing(
        "spark.shuffle.manager",
        "org.apache.spark.shuffle.celeborn.SparkShuffleManager")
      .set(s"spark.${CelebornConf.MASTER_ENDPOINTS.key}", "localhost:9097")
      .set(s"spark.${CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED.key}", "false")
      .set("spark.shuffle.service.enabled", "false")
      .set("spark.shuffle.useOldFetchProtocol", "true")
      .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
      .setAppName("test")
    val sc = new SparkContext(conf)
    // scalastyle:off println
    sc.parallelize(1 to 1000, 2).map { i => (i, Range(1, 100).mkString(",")) }
      .groupByKey(16).count()
    // scalastyle:on println
    sc.stop()
  }

  @junit.Test
  def testChangeWriteModeByPartitionCount(): Unit = {
    val conf = new SparkConf().setIfMissing("spark.master", "local")
      .setIfMissing(
        "spark.shuffle.manager",
        "org.apache.spark.shuffle.celeborn.SparkShuffleManager")
      .set(s"spark.${CelebornConf.MASTER_ENDPOINTS.key}", "localhost:9097")
      .set(s"spark.${CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED.key}", "false")
      .set("spark.shuffle.service.enabled", "false")
      .set("spark.shuffle.useOldFetchProtocol", "true")
      .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
      .set(s"spark.${CelebornConf.CLIENT_PUSH_DYNAMIC_WRITE_MODE_ENABLED.key}", "true")
      .set(
        s"spark.${CelebornConf.CLIENT_PUSH_DYNAMIC_WRITE_MODE_PARTITION_NUM_THRESHOLD.key}",
        "15")
      .setAppName("test")
    val sc = new SparkContext(conf)
    // scalastyle:off println
    sc.parallelize(1 to 1000, 10).repartition(20).repartition(10).count()
    // scalastyle:on println
    sc.stop()
  }

  @junit.Test
  def testReliableStorageFollowsFallbackPolicy(): Unit = {
    // supportsReliableStorage must be true only for NEVER; AUTO/ALWAYS may fall back to local-disk
    // shuffle, so reporting reliable storage would let DRA reclaim executors holding fallback data.
    def reliable(policy: String): Boolean = {
      val conf = new SparkConf(false)
        .set(s"spark.${CelebornConf.SPARK_SHUFFLE_FALLBACK_POLICY.key}", policy)
      new CelebornShuffleDataIO(conf).driver()
        .asInstanceOf[CelebornShuffleDriverComponents].supportsReliableStorage()
    }
    Assert.assertTrue(reliable("NEVER"))
    Assert.assertFalse(reliable("AUTO"))
    Assert.assertFalse(reliable("ALWAYS"))
    Assert.assertFalse(
      new CelebornShuffleDataIO(new SparkConf(false)).driver()
        .asInstanceOf[CelebornShuffleDriverComponents].supportsReliableStorage())
  }

  @junit.Test
  def testUnsafeDraFallback(): Unit = {
    for {
      dra <- Seq(false, true)
      shuffleService <- Seq(false, true)
      tracking <- Seq(false, true)
      decommission <- Seq(false, true)
      shuffleBlocks <- Seq(false, true)
    } {
      val conf = new SparkConf(false)
        .set("spark.dynamicAllocation.enabled", dra.toString)
        .set("spark.shuffle.service.enabled", shuffleService.toString)
        .set("spark.dynamicAllocation.shuffleTracking.enabled", tracking.toString)
        .set("spark.decommission.enabled", decommission.toString)
        .set("spark.storage.decommission.shuffleBlocks.enabled", shuffleBlocks.toString)
      val decommissionSupported = SparkVersionUtil.isGreaterThan(3, 0)
      val expected = dra && !shuffleService && !tracking &&
        !(decommissionSupported && decommission && shuffleBlocks)
      Assert.assertEquals(
        conf.toDebugString,
        expected,
        SparkShuffleManager.isUnsafeDraFallback(conf))
    }
  }

  @junit.Test
  def testUnsafeDraFallbackUsesSparkDefaults(): Unit = {
    val conf = new SparkConf(false)
      .set("spark.dynamicAllocation.enabled", "true")
      .set("spark.shuffle.service.enabled", "false")
      .set("spark.dynamicAllocation.shuffleTracking.enabled", "false")
    Assert.assertTrue(SparkShuffleManager.isUnsafeDraFallback(conf))

    conf.set("spark.decommission.enabled", "true")
    // Spark 3.4 changed shuffle-block decommissioning's default from false to true.
    Assert.assertEquals(
      !SparkVersionUtil.isGreaterThan(3, 3),
      SparkShuffleManager.isUnsafeDraFallback(conf))

    conf.remove("spark.decommission.enabled")
    conf.set("spark.storage.decommission.shuffleBlocks.enabled", "true")
    Assert.assertTrue(SparkShuffleManager.isUnsafeDraFallback(conf))

    conf.remove("spark.dynamicAllocation.shuffleTracking.enabled")
    Assert.assertEquals(
      !SparkVersionUtil.isGreaterThan(3, 3),
      SparkShuffleManager.isUnsafeDraFallback(conf))
  }

  @junit.Test
  def testWrongSparkConfMaxAttemptLimit(): Unit = {
    val conf = new SparkConf().setIfMissing("spark.master", "local")
      .setIfMissing(
        "spark.shuffle.manager",
        "org.apache.spark.shuffle.celeborn.SparkShuffleManager")
      .set(s"spark.${CelebornConf.MASTER_ENDPOINTS.key}", "localhost:9097")
      .set(s"spark.${CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED.key}", "false")
      .set("spark.shuffle.service.enabled", "false")
      .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "true")

    // default conf, will success
    new SparkShuffleManager(conf, true)

    conf
      .set("spark.stage.maxConsecutiveAttempts", "32768")
      .set("spark.task.maxFailures", "10")
    try {
      new SparkShuffleManager(conf, true)
      Assert.fail()
    } catch {
      case e: IllegalArgumentException =>
        Assert.assertTrue(
          e.getMessage.contains("The spark.stage.maxConsecutiveAttempts should be less than 32768"))
      case _: Throwable =>
        Assert.fail()
    }
  }

  @junit.Test
  def testListenersRegisteredAfterLifecycleManagerCreationAreForwarded(): Unit = {
    val manager = new SparkShuffleManager(new SparkConf(false), true)
    val lm = org.mockito.Mockito.mock(classOf[org.apache.celeborn.client.LifecycleManager])
    val field = classOf[SparkShuffleManager].getDeclaredField("lifecycleManager")
    field.setAccessible(true)
    field.set(manager, lm)

    val assignment = new org.apache.celeborn.client.listener.ShuffleAssignmentListener {
      override def onShuffleAssigned(
          id: Int,
          appId: Int,
          slots: java.util.Map[String, Integer]): Unit = {}
    }
    val revive = new org.apache.celeborn.client.listener.PartitionReviveListener {
      override def onPartitionsRevived(
          id: Int,
          appId: Int,
          revives: java.util.Map[
            String,
            java.util.Map[org.apache.celeborn.common.protocol.message.StatusCode, Integer]])
          : Unit = {}
    }
    val health = new org.apache.celeborn.client.listener.ApplicationHealthListener {
      override def onApplicationHealth(
          snapshot: org.apache.celeborn.client.listener.ApplicationHealthSnapshot): Unit = {}
    }
    manager.registerShuffleAssignmentListener(assignment)
    manager.registerPartitionReviveListener(revive)
    manager.registerApplicationHealthListener(health)

    org.mockito.Mockito.verify(lm).registerShuffleAssignmentListener(assignment)
    org.mockito.Mockito.verify(lm).registerPartitionReviveListener(revive)
    org.mockito.Mockito.verify(lm).registerApplicationHealthListener(health)
  }

  @junit.Test
  def testMapperMetricsMultiplexedToAllListenersWithFaultIsolation(): Unit = {
    val manager = new SparkShuffleManager(new SparkConf(false), true)
    val received = new java.util.ArrayList[String]()
    manager.registerMapperMetricsListener(
      new org.apache.celeborn.client.listener.MapperEndCallback {
        override def onMapperEnd(
            shuffleId: Int,
            mapId: Int,
            attemptId: Int,
            metrics: org.apache.celeborn.common.protocol.message.ControlMessages.MapperMetrics)
            : Unit =
          throw new RuntimeException("boom")
      })
    val good = new org.apache.celeborn.client.listener.MapperEndCallback {
      override def onMapperEnd(
          shuffleId: Int,
          mapId: Int,
          attemptId: Int,
          metrics: org.apache.celeborn.common.protocol.message.ControlMessages.MapperMetrics)
          : Unit = {
        received.synchronized {
          received.add(s"$shuffleId-$mapId-$attemptId-${metrics.uncompressedBytesWritten}-${metrics.compressedBytesWritten}")
        }
      }
    }
    manager.registerMapperMetricsListener(good)
    manager.registerMapperMetricsListener(good) // duplicate registration must be deduplicated
    manager.dispatchMapperEndMetrics(
      5,
      3,
      1,
      new org.apache.celeborn.common.protocol.message.ControlMessages.MapperMetrics(100L, 40L))
    Assert.assertEquals(1, received.size())
    Assert.assertEquals("5-3-1-100-40", received.get(0))
  }

  @junit.Test
  def testReadMetricsListenerRegisteredAndForwarded(): Unit = {
    val manager = new SparkShuffleManager(new SparkConf(false), true)
    val listener = new org.apache.celeborn.client.listener.ReadMetricsListener {
      override def onShuffleReadMetrics(
          batch: org.apache.celeborn.client.listener.ShuffleReadMetricsBatch): Unit = {}
    }
    // LM not yet created: stored in local set without throwing.
    manager.registerShuffleReadMetricsListener(listener)

    val lm = org.mockito.Mockito.mock(classOf[org.apache.celeborn.client.LifecycleManager])
    val field = classOf[SparkShuffleManager].getDeclaredField("lifecycleManager")
    field.setAccessible(true)
    field.set(manager, lm)
    // LM already created: forwarded immediately to LM.
    manager.registerShuffleReadMetricsListener(listener)
    org.mockito.Mockito.verify(lm).registerReadMetricsListener(listener)
  }

  @junit.Test
  def testMapperMetricsExtendedWriteTimingsPreservedThroughMultiplexer(): Unit = {
    val manager = new SparkShuffleManager(new SparkConf(false), true)
    val seen = new java.util.concurrent.atomic.AtomicLong(0L)
    manager.registerMapperMetricsListener(
      new org.apache.celeborn.client.listener.MapperEndCallback {
        override def onMapperEnd(
            shuffleId: Int,
            mapId: Int,
            attemptId: Int,
            metrics: org.apache.celeborn.common.protocol.message.ControlMessages.MapperMetrics)
            : Unit = {
          seen.set(metrics.serializeTimeNanos + metrics.copyTimeNanos + metrics.maxPushRttNanos)
        }
      })
    val m = new org.apache.celeborn.common.protocol.message.ControlMessages.MapperMetrics(10L, 5L)
      .withSerializeTimeNanos(100L)
      .withCopyTimeNanos(20L)
      .withMaxPushRttNanos(3000L)
    manager.dispatchMapperEndMetrics(1, 2, 0, m)
    Assert.assertEquals(3120L, seen.get())
  }
}
