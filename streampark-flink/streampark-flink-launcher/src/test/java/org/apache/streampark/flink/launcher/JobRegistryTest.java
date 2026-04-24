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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobRegistryTest {

  @Test
  void shouldResolveJobByFlinkJobName() {
    JobRegistry registry =
        new JobRegistry()
            .registerStreaming(TestStreamingJob::new)
            .registerTable(TestTableJob::new)
            .registerStreamTable(TestStreamTableJob::new);

    assertThat(registry.jobNames())
        .containsExactly("streaming-job", "table-job", "stream-table-job");
    assertThat(registry.getRequired("streaming-job").jobType()).isEqualTo(JobType.STREAMING);
    assertThat(registry.getRequired("table-job").jobType()).isEqualTo(JobType.TABLE);
    assertThat(registry.getRequired("stream-table-job").jobType()).isEqualTo(JobType.STREAM_TABLE);
  }

  @Test
  void shouldRejectDuplicateJobNames() {
    JobRegistry registry =
        new JobRegistry().registerTable(TestTableJob::new).registerStreaming(DuplicateNameJob::new);

    assertThatThrownBy(() -> registry.getRequired("table-job"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Duplicate flink jobName");
  }

  @Test
  void shouldUseJavaClassNameAsDefaultJobName() {
    JobRegistry registry = new JobRegistry().registerTable(DefaultNameJob::new);

    assertThat(registry.getRequired(DefaultNameJob.class.getName()).jobType())
        .isEqualTo(JobType.TABLE);
  }

  static final class TestStreamingJob extends AbstractStreamingJob {
    @Override
    public String flinkJobName() {
      return "streaming-job";
    }

    @Override
    public void handle(StreamingJobRuntime runtime) {}
  }

  static final class TestTableJob extends AbstractTableJob {
    @Override
    public String flinkJobName() {
      return "table-job";
    }

    @Override
    public void handle(TableJobRuntime runtime) {}
  }

  static final class TestStreamTableJob extends AbstractStreamTableJob {
    @Override
    public String flinkJobName() {
      return "stream-table-job";
    }

    @Override
    public void handle(StreamTableJobRuntime runtime) {}
  }

  static final class DuplicateNameJob extends AbstractStreamingJob {
    @Override
    public String flinkJobName() {
      return "table-job";
    }

    @Override
    public void handle(StreamingJobRuntime runtime) {}
  }

  static final class DefaultNameJob extends AbstractTableJob {
    @Override
    public void handle(TableJobRuntime runtime) {}
  }
}
