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

import org.apache.spark.scheduler.SparkListenerEvent

private[celeborn] case class CelebornShuffleCommitEvent(
    shuffleId: Int,
    commitFilesTimeMs: Long,
    dataLost: Boolean,
    files: Option[java.lang.Long] = None,
    bytes: Option[java.lang.Long] = None,
    minEpoch: Option[Int] = None,
    maxEpoch: Option[Int] = None,
    appShuffleId: Option[Int] = None,
    primaryFiles: Option[java.lang.Long] = None,
    replicaFiles: Option[java.lang.Long] = None,
    failedPrimaryFiles: Option[java.lang.Long] = None,
    failedReplicaFiles: Option[java.lang.Long] = None,
    commitRetryTimes: Option[java.lang.Long] = None,
    failedWorkers: Option[Int] = None,
    partitionSizeThresholdBytes: Option[java.lang.Long] = None,
    storageTypeCounts: Map[String, Long] = Map.empty) extends SparkListenerEvent
