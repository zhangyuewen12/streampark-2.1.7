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

package org.apache.streampark.flink.launcher;

import java.util.ArrayList;
import java.util.List;

public class LifecycleTableJob extends AbstractTableJob {

  public static final List<String> EVENTS = new ArrayList<>();

  @Override
  public String flinkJobName() {
    return "tableLifecycle";
  }

  @Override
  public void init(TableJobRuntime runtime) {
    EVENTS.add("init:" + runtime.jobName());
  }

  @Override
  public void handle(TableJobRuntime runtime) {
    EVENTS.add("handle:" + runtime.parameter().get("pipeline.name"));
  }

  @Override
  public void destroy(TableJobRuntime runtime) {
    EVENTS.add("destroy:" + runtime.jobName());
  }
}
