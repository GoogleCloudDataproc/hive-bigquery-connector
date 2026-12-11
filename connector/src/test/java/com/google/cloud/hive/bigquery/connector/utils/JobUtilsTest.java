/*
 * Copyright 2022 Google Inc. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.google.cloud.hive.bigquery.connector.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.bigquery.TableId;
import com.google.cloud.hive.bigquery.connector.JobDetails;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.output.WriterRegistry;
import com.google.cloud.hive.bigquery.connector.utils.hive.HiveUtils;
import java.io.File;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.TaskAttemptID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

public class JobUtilsTest {

  @Test
  public void testExtractBucketNameFromGcsUri() {
    String bucket = JobUtils.extractBucketNameFromGcsUri("gs://abcd");
    assertEquals("abcd", bucket);
    bucket = JobUtils.extractBucketNameFromGcsUri("gs://abcd/path/to/file.csv");
    assertEquals("abcd", bucket);
  }

  @Test
  public void testTableIdPrefix() {
    TableId tableId = TableId.of("my:project", "mydataset", "mytable");
    String prefix = JobUtils.getTableIdPrefix(tableId);
    assertEquals("my__project_mydataset_mytable", prefix);
  }

  @Test
  public void testGetWorkDir() {
    Configuration conf = new Configuration();
    conf.set("hive.query.id", "query123");
    conf.set("hadoop.tmp.dir", "/tmp");
    Path path = JobUtils.getQueryWorkDir(conf);
    assertEquals("/tmp/bq-hive-query123", path.toString());
    conf.set("bq.work.dir.parent.path", "/my/workdir");
    path = JobUtils.getQueryWorkDir(conf);
    assertEquals("/my/workdir/bq-hive-query123", path.toString());
  }

  @Test
  public void testGetJobDetailsFilePath() {
    Configuration conf = new Configuration();
    conf.set("hive.query.id", "query123");
    conf.set("hadoop.tmp.dir", "/tmp");
    String hmsDbTable = "default.mytable";
    Path jobDetailsFilePath = JobUtils.getJobDetailsFilePath(conf, hmsDbTable);
    assertEquals(
        "/tmp/bq-hive-query123/default.mytable/job-details.json", jobDetailsFilePath.toString());
  }

  @Test
  public void testGetTaskWriterOutputFile() {
    JobDetails jobDetails = new JobDetails();
    String tmp = "/tmp/bq-hive-query123/default.mytable";
    jobDetails.setJobTempOutputPath(new Path(tmp));
    TableId tableId = TableId.of("myproject", "mydataset", "mytable");
    jobDetails.setTableId(tableId);
    TaskAttemptID taskAttemptID = new TaskAttemptID();
    String writerId = WriterRegistry.getWriterId();
    assertTrue(writerId.matches("w[1-9]\\d*"), writerId);
    Path path = JobUtils.getTaskWriterOutputFile(jobDetails, taskAttemptID, writerId, "json");
    assertEquals(
        tmp + "/myproject_mydataset_mytable_task__0000_r_000000_" + writerId + ".json",
        path.toString());
  }

  @Test
  public void testGetQueryTempOutputPathHandlesGcsBucketRoot() {
    Configuration conf = new Configuration(false);
    conf.set("hive.query.id", "query123");
    conf.set(HiveBigQueryConfig.WRITE_METHOD_KEY, HiveBigQueryConfig.WRITE_METHOD_INDIRECT);
    conf.set(HiveBigQueryConfig.TEMP_GCS_PATH_KEY, "gs://my-bucket");
    assertEquals(
        "gs://my-bucket/bq-hive-query123",
        JobUtils.getQueryTempOutputPath(conf, HiveBigQueryConfig.from(conf)).toString());
    conf.set(HiveBigQueryConfig.TEMP_GCS_PATH_KEY, "gs://my-bucket/");
    assertEquals(
        "gs://my-bucket/bq-hive-query123",
        JobUtils.getQueryTempOutputPath(conf, HiveBigQueryConfig.from(conf)).toString());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        ".",
        "..",
        "../escape",
        "a/b",
        "a\\b",
        "a:b",
        "gs://evil/bucket",
        "q#frag",
        "q?query"
      })
  public void testGetQueryWorkDirRejectsUnsafeQueryId(String queryId) {
    Configuration conf = new Configuration(false);
    conf.set("hadoop.tmp.dir", "/tmp");
    conf.set("hive.query.id", queryId);
    assertThrows(IllegalArgumentException.class, () -> JobUtils.getQueryWorkDir(conf));
  }

  @ParameterizedTest
  @ValueSource(strings = {"../escape", "a/b", "a\\b", "gs://evil"})
  public void testGetQueryWorkDirRejectsUnsafePrefix(String prefix) {
    Configuration conf = new Configuration(false);
    conf.set("hadoop.tmp.dir", "/tmp");
    conf.set("hive.query.id", "query123");
    conf.set(HiveBigQueryConfig.WORK_DIR_NAME_PREFIX_KEY, prefix);
    assertThrows(IllegalArgumentException.class, () -> JobUtils.getQueryWorkDir(conf));
  }

  @ParameterizedTest
  @ValueSource(strings = {"../escape", "a/b", "a\\b", "a:b", "..", "."})
  public void testHiveUtilsGetQueryIdRejectsUnsafeQueryId(String queryId) {
    Configuration conf = new Configuration(false);
    conf.set("hive.query.id", queryId);
    assertThrows(IllegalArgumentException.class, () -> HiveUtils.getQueryId(conf));
  }

  @Test
  public void testHiveUtilsGetQueryIdAllowsEmptyAndNormalId() {
    Configuration conf = new Configuration(false);
    assertEquals("", HiveUtils.getQueryId(conf));
    conf.set("hive.query.id", "user_20261210123456_a1b2c3d4-e5f6");
    assertEquals("user_20261210123456_a1b2c3d4-e5f6", HiveUtils.getQueryId(conf));
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(
      strings = {
        "",
        ".",
        "..",
        "../other",
        "default/../../etc",
        "default\\other",
        "default:other",
        "gs://evil/path",
        "file:///etc/passwd",
        "default.t#x",
        "default.t?x"
      })
  public void testJobDetailsAndDeleteJobDirRejectUnsafeTableName(
      String tableName, @TempDir File tempDir) {
    Configuration conf = new Configuration(false);
    conf.set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    conf.set("hive.query.id", "query123");
    assertThrows(
        IllegalArgumentException.class, () -> JobUtils.getJobDetailsFilePath(conf, tableName));
    assertThrows(IllegalArgumentException.class, () -> JobUtils.deleteJobDir(conf, tableName));
  }

  @Test
  public void testTaskWriterOutputFileRejectsTraversalViaVertexOrTableId() {
    JobConf jobConf = new JobConf(false);
    jobConf.set("mapred.task.id", "attempt_1234567890_0001_m_000000_0");
    jobConf.set("hive.tez.vertex.index", "/../../escape");
    assertThrows(IllegalArgumentException.class, () -> HiveUtils.taskAttemptIDWrapper(jobConf));

    JobDetails jobDetails = new JobDetails();
    jobDetails.setJobTempOutputPath(new Path("/tmp/bq-hive-query123/default.mytable"));
    jobDetails.setTableId(TableId.of("proj", "ds", "../../escape"));
    assertThrows(
        IllegalArgumentException.class,
        () -> JobUtils.getTaskWriterOutputFile(jobDetails, new TaskAttemptID(), "w1", "avro"));
  }
}
