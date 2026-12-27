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

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Tracks the highest accepted batch sequence per executor senderId so RPC timeout retries of the
 * same batch are deduplicated instead of double-counted on the driver.
 */
public class ReadMetricsSeqTracker {
  private final ConcurrentHashMap<String, Long> lastSeqBySender = new ConcurrentHashMap<>();

  /** Atomically accepts {@code seq} iff it is strictly newer than any previously accepted seq. */
  public boolean accept(String senderId, long seq) {
    if (senderId == null || senderId.isEmpty()) return false;
    AtomicBoolean accepted = new AtomicBoolean(false);
    lastSeqBySender.compute(
        senderId,
        (k, prev) -> {
          if (prev == null || seq > prev) {
            accepted.set(true);
            return seq;
          }
          return prev;
        });
    return accepted.get();
  }

  public void clear() {
    lastSeqBySender.clear();
  }
}
