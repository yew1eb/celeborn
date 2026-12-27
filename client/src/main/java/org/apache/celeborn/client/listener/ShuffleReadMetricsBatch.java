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

package org.apache.celeborn.client.listener;

import java.util.Collections;
import java.util.List;

import org.apache.celeborn.common.protocol.message.ControlMessages.ReadTotalsDelta;
import org.apache.celeborn.common.protocol.message.ControlMessages.ShuffleReadDelta;
import org.apache.celeborn.common.protocol.message.ControlMessages.WorkerFetchDelta;

/** Immutable batch of interval read-metric deltas carried from executor to driver listeners. */
public final class ShuffleReadMetricsBatch {
  private final ReadTotalsDelta totals;
  private final List<ShuffleReadDelta> shuffleDeltas;
  private final List<WorkerFetchDelta> workerFetchDeltas;

  public ShuffleReadMetricsBatch(
      ReadTotalsDelta totals,
      List<ShuffleReadDelta> shuffleDeltas,
      List<WorkerFetchDelta> workerFetchDeltas) {
    this.totals = totals;
    this.shuffleDeltas = shuffleDeltas == null ? Collections.emptyList() : shuffleDeltas;
    this.workerFetchDeltas =
        workerFetchDeltas == null ? Collections.emptyList() : workerFetchDeltas;
  }

  public ReadTotalsDelta getTotals() {
    return totals;
  }

  public List<ShuffleReadDelta> getShuffleDeltas() {
    return shuffleDeltas;
  }

  public List<WorkerFetchDelta> getWorkerFetchDeltas() {
    return workerFetchDeltas;
  }
}
