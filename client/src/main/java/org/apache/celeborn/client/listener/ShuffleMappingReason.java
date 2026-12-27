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

/** Reasons attached to shuffle mapping/fetch status notifications. */
public final class ShuffleMappingReason {
  public static final String STAGE_END = "STAGE_END";
  public static final String MAPPER_MAPPING = "MAPPER_MAPPING";
  public static final String FETCH_FAILURE = "FETCH_FAILURE";
  public static final String INTEGRITY_FAILURE = "INTEGRITY_FAILURE";
  public static final String NORMAL_UNREGISTER = "NORMAL_UNREGISTER";
  public static final String STAGE_RERUN_REPLACE = "STAGE_RERUN_REPLACE";
  public static final String REDUCER_RESPONSE = "REDUCER_RESPONSE";

  private ShuffleMappingReason() {}
}
