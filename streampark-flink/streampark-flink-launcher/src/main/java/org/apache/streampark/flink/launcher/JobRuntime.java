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

import org.apache.flink.api.java.utils.ParameterTool;

import java.util.Objects;

public abstract class JobRuntime<C> {

  private final C context;
  private final ParameterTool parameter;

  protected JobRuntime(C context, ParameterTool parameter) {
    this.context = Objects.requireNonNull(context, "context must not be null");
    this.parameter = Objects.requireNonNull(parameter, "parameter must not be null");
  }

  public C context() {
    return context;
  }

  public ParameterTool parameter() {
    return parameter;
  }

  public String jobName() {
    return parameter.get(UnifiedJobMain.JOB_NAME_OPTION);
  }

  public String get(String key) {
    return parameter.get(key);
  }

  public String get(String key, String defaultValue) {
    return parameter.get(key, defaultValue);
  }

  public String require(String key) {
    String value = parameter.get(key);
    if (value == null || value.trim().isEmpty()) {
      throw new IllegalArgumentException("Missing required argument: " + key);
    }
    return value;
  }

  public boolean has(String key) {
    return parameter.has(key);
  }
}
