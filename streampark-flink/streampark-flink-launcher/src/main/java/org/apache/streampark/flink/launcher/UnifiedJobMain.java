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

import org.apache.streampark.flink.core.StreamEnvConfig;
import org.apache.streampark.flink.core.StreamEnvConfigFunction;
import org.apache.streampark.flink.core.StreamTableContext;
import org.apache.streampark.flink.core.StreamTableEnvConfig;
import org.apache.streampark.flink.core.TableContext;
import org.apache.streampark.flink.core.TableEnvConfig;
import org.apache.streampark.flink.core.TableEnvConfigFunction;
import org.apache.streampark.flink.core.scala.StreamingContext;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;
import java.util.function.Consumer;

public final class UnifiedJobMain {

  public static final String JOB_NAME_OPTION = "jobName";

  private static final String APP_NAME_OPTION = "app.name";
  private static final String PIPELINE_NAME_OPTION = "pipeline.name";

  private UnifiedJobMain() {}

  public static void main(String[] args) throws Exception {
    run(args);
  }

  /**
   * 标准入口：
   *
   * <p>1. 通过 ServiceLoader 加载所有 JobRegistrar
   *
   * <p>2. 从注册表里找到 flinkJobName 和 --jobName 匹配的实现类
   *
   * <p>3. 如果没有匹配到实现类，直接启动失败
   */
  public static void run(String[] args) throws Exception {
    JobRegistry registry = loadRegistry();
    if (registry.isEmpty()) {
      throw new IllegalStateException(
          "No jobs registered. Please register jobs via JobRegistrar "
              + "or call UnifiedJobMain.run(args, registry).");
    }
    run(args, registry);
  }

  public static void run(String[] args, Consumer<JobRegistry> registryConfigurer) throws Exception {
    JobRegistry registry = new JobRegistry();
    registryConfigurer.accept(registry);
    run(args, registry);
  }

  public static void run(String[] args, JobRegistry registry) throws Exception {
    if (registry == null || registry.isEmpty()) {
      throw new IllegalArgumentException("JobRegistry must not be null or empty");
    }

    ParameterTool cli = ParameterTool.fromArgs(args);
    String jobName = getRequiredJobName(cli);
    StreamParkJob job = registry.getRequired(jobName);
    dispatch(job, args, cli, jobName);
  }

  private static void dispatch(StreamParkJob job, String[] args, ParameterTool cli, String jobName)
      throws Exception {
    String[] effectiveArgs = ensurePipelineName(args, cli, jobName);
    switch (job.jobType()) {
      case STREAMING:
        runStreaming((StreamingJob) job, effectiveArgs);
        break;
      case TABLE:
        runTable((TableJob) job, effectiveArgs);
        break;
      case STREAM_TABLE:
        runStreamTable((StreamTableJob) job, effectiveArgs);
        break;
      default:
        throw new IllegalStateException("Unsupported job type: " + job.jobType());
    }
  }

  private static void runStreaming(StreamingJob job, String[] args) throws Exception {
    // Streaming 作业：只初始化 StreamExecutionEnvironment，然后交给业务 handle() 构图。
    StreamEnvConfigFunction configFunction = job.config();
    StreamEnvConfig envConfig =
        new StreamEnvConfig(
            args,
            (env, parameterTool) -> invokeStreamingConfig(configFunction, env, parameterTool));
    StreamingContext context = new StreamingContext(envConfig);
    StreamingJobRuntime runtime = new StreamingJobRuntime(context);
    try {
      job.init(runtime);
      job.handle(runtime);
      context.start();
    } finally {
      job.destroy(runtime);
    }
  }

  private static void runTable(TableJob job, String[] args) throws Exception {
    // Table 作业：初始化 TableEnvironment，适合纯 SQL / Table API 场景。
    TableEnvConfigFunction configFunction = job.config();
    TableEnvConfig envConfig =
        new TableEnvConfig(
            args,
            (tableConfig, parameterTool) ->
                invokeTableConfig(configFunction, tableConfig, parameterTool));
    TableContext context = new TableContext(envConfig);
    TableJobRuntime runtime = new TableJobRuntime(context);
    try {
      job.init(runtime);
      job.handle(runtime);
      context.start();
    } finally {
      job.destroy(runtime);
    }
  }

  private static void runStreamTable(StreamTableJob job, String[] args) throws Exception {
    // StreamTable 作业：同时初始化 DataStream 和 Table 两套上下文，适合流表混合编程。
    StreamEnvConfigFunction streamConfig = job.configStream();
    TableEnvConfigFunction tableConfig = job.configTable();
    StreamTableEnvConfig envConfig =
        new StreamTableEnvConfig(
            args,
            (env, parameterTool) -> invokeStreamingConfig(streamConfig, env, parameterTool),
            (tableEnvConfig, parameterTool) ->
                invokeTableConfig(tableConfig, tableEnvConfig, parameterTool));
    StreamTableContext context = new StreamTableContext(envConfig);
    StreamTableJobRuntime runtime = new StreamTableJobRuntime(context);
    try {
      job.init(runtime);
      job.handle(runtime);
      context.start(null);
    } finally {
      job.destroy(runtime);
    }
  }

  private static void invokeStreamingConfig(
      StreamEnvConfigFunction configFunction,
      StreamExecutionEnvironment env,
      ParameterTool parameterTool) {
    try {
      configFunction.configuration(env, parameterTool);
    } catch (Exception e) {
      throw new IllegalStateException("Failed to configure streaming job", e);
    }
  }

  private static void invokeTableConfig(
      TableEnvConfigFunction configFunction, TableConfig tableConfig, ParameterTool parameterTool) {
    try {
      configFunction.configuration(tableConfig, parameterTool);
    } catch (Exception e) {
      throw new IllegalStateException("Failed to configure table job", e);
    }
  }

  private static String[] ensurePipelineName(String[] args, ParameterTool cli, String jobName) {
    if (cli.has(APP_NAME_OPTION) || cli.has(PIPELINE_NAME_OPTION)) {
      return args;
    }
    List<String> effectiveArgs = new ArrayList<>();
    for (String arg : args) {
      effectiveArgs.add(arg);
    }
    effectiveArgs.add("--" + PIPELINE_NAME_OPTION);
    effectiveArgs.add(jobName);
    return effectiveArgs.toArray(new String[0]);
  }

  private static JobRegistry loadRegistry() {
    JobRegistry registry = new JobRegistry();
    ServiceLoader<JobRegistrar> loader = ServiceLoader.load(JobRegistrar.class);
    for (JobRegistrar registrar : loader) {
      registrar.registerJobs(registry);
    }
    return registry;
  }

  private static String getRequiredJobName(ParameterTool cli) {
    String jobName = cli.get(JOB_NAME_OPTION);
    if (jobName == null || jobName.trim().isEmpty()) {
      throw new IllegalArgumentException("Missing --" + JOB_NAME_OPTION);
    }
    return jobName;
  }
}
