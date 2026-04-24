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
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;

public class JobRegistry {

  /**
   * 注册表里只保留“如何构造作业实现类”，不再额外维护外部别名。
   *
   * <p>真正的匹配逻辑统一由作业实现类自己的 {@link StreamParkJob#flinkJobName()} 决定。
   */
  private final List<Supplier<? extends StreamParkJob>> jobs = new ArrayList<>();

  public JobRegistry registerStreaming(Supplier<? extends StreamingJob> supplier) {
    return register(supplier);
  }

  public JobRegistry registerStreaming(StreamingJob job) {
    return registerStreaming(() -> job);
  }

  public JobRegistry registerTable(Supplier<? extends TableJob> supplier) {
    return register(supplier);
  }

  public JobRegistry registerTable(TableJob job) {
    return registerTable(() -> job);
  }

  public JobRegistry registerStreamTable(Supplier<? extends StreamTableJob> supplier) {
    return register(supplier);
  }

  public JobRegistry registerStreamTable(StreamTableJob job) {
    return registerStreamTable(() -> job);
  }

  /**
   * 根据作业实现类返回的 flinkJobName 做匹配。
   *
   * <p>如果没有匹配到，或者有多个实现类返回了同一个名字，都直接失败。
   */
  public StreamParkJob getRequired(String jobName) {
    StreamParkJob matchedJob = null;
    for (Supplier<? extends StreamParkJob> supplier : jobs) {
      StreamParkJob currentJob = supplier.get();
      if (jobName.equals(currentJob.flinkJobName())) {
        if (matchedJob != null) {
          throw new IllegalArgumentException("Duplicate flink jobName: " + jobName);
        }
        matchedJob = currentJob;
      }
    }
    if (matchedJob == null) {
      throw new IllegalArgumentException(
          "Unknown jobName: " + jobName + ", supported jobs: " + jobNames());
    }
    return matchedJob;
  }

  public boolean isEmpty() {
    return jobs.isEmpty();
  }

  public List<String> jobNames() {
    List<String> names = new ArrayList<>();
    for (Supplier<? extends StreamParkJob> supplier : jobs) {
      names.add(supplier.get().flinkJobName());
    }
    return Collections.unmodifiableList(names);
  }

  private JobRegistry register(Supplier<? extends StreamParkJob> supplier) {
    if (supplier == null) {
      throw new IllegalArgumentException("Job supplier must not be null");
    }
    jobs.add(supplier);
    return this;
  }
}
