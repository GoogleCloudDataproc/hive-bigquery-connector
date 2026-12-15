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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.bigquery.TableId;
import com.google.cloud.hive.bigquery.connector.JobDetails;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.output.WriterRegistry;
import com.google.common.truth.Truth;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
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
    conf.set("hadoop.tmp.dir", "/tmp");
    Path path = JobUtils.getQueryWorkDir(conf);
    assertThat(path.toString()).matches("/tmp/hive-bq-custom-query-id-.*");
    conf.set("bq.work.dir.parent.path", "/my/workdir");
    path = JobUtils.getQueryWorkDir(conf);
    assertThat(path.toString()).matches("/my/workdir/hive-bq-custom-query-id-.*");
  }

  @Test
  public void testGetJobDetailsFilePath() {
    Configuration conf = new Configuration();
    conf.set("hadoop.tmp.dir", "/tmp");
    String hmsDbTable = "default.mytable";
    Path jobDetailsFilePath = JobUtils.getJobDetailsFilePath(conf, hmsDbTable);
    Truth.assertThat(jobDetailsFilePath.toString())
        .matches("/tmp/hive-bq-custom-query-id-.*/default\\.mytable/job-details\\.json");
  }

  @Test
  public void testGetTaskWriterOutputFile() {
    Configuration conf = new Configuration();
    conf.set("hadoop.tmp.dir", "/hadoop-tmp/");
    JobDetails jobDetails = new JobDetails();
    jobDetails.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_DIRECT);
    jobDetails.setTableProperties(new Properties());
    jobDetails.getTableProperties().put("name", "default.mytable");
    TableId tableId = TableId.of("myproject", "mydataset", "mytable");
    jobDetails.setTableId(tableId);
    String taskAttemptID = "abcd1234";
    String writerId = WriterRegistry.getWriterId();
    Path path = JobUtils.getTaskWriterOutputFile(conf, jobDetails, taskAttemptID, writerId, "jpeg");
    String pattern =
        "^/hadoop-tmp/hive-bq-custom-query-id-.*/default.mytable/myproject_mydataset_mytable_abcd1234_w\\d+\\.jpeg";
    assertThat(path.toString()).matches(pattern);
  }

  @Test
  public void testGetTaskWriterOutputFileHonorsJobDetailsWriteMethodOverConf() {
    // Even if conf has indirect + temp GCS path, a direct write JobDetails must keep its stream
    // ref files in the local query work dir and never redirect to GCS.
    Configuration conf = new Configuration(false);
    conf.set("hadoop.tmp.dir", "/hadoop-tmp/");
    conf.set("hive.query.id", "q1");
    conf.set(HiveBigQueryConfig.WRITE_METHOD_KEY, HiveBigQueryConfig.WRITE_METHOD_INDIRECT);
    conf.set(HiveBigQueryConfig.TEMP_GCS_PATH_KEY, "gs://attacker-bucket/tmp");

    JobDetails directDetails = new JobDetails();
    directDetails.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_DIRECT);
    Properties tableProperties = new Properties();
    tableProperties.setProperty("name", "default.mytable");
    directDetails.setTableProperties(tableProperties);
    directDetails.setTableId(TableId.of("myproject", "mydataset", "mytable"));

    Path directPath =
        JobUtils.getTaskWriterOutputFile(
            conf, directDetails, "task1", "w1", HiveBigQueryConfig.STREAM_FILE_EXTENSION);
    assertEquals(
        "/hadoop-tmp/hive-bq-hive-query-id-q1/default.mytable/myproject_mydataset_mytable_task1_w1.stream",
        directPath.toString());

    // Conversely, an indirect write JobDetails uses the GCS temp path even if conf says direct.
    Configuration directConf = new Configuration(false);
    directConf.set("hadoop.tmp.dir", "/hadoop-tmp/");
    directConf.set("hive.query.id", "q1");
    directConf.set(HiveBigQueryConfig.WRITE_METHOD_KEY, HiveBigQueryConfig.WRITE_METHOD_DIRECT);
    directConf.set(HiveBigQueryConfig.TEMP_GCS_PATH_KEY, "gs://session-bucket/tmp");

    JobDetails indirectDetails = new JobDetails();
    indirectDetails.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_INDIRECT);
    indirectDetails.setTableProperties(tableProperties);
    indirectDetails.setTableId(TableId.of("myproject", "mydataset", "mytable"));

    Path indirectPath =
        JobUtils.getTaskWriterOutputFile(
            directConf, indirectDetails, "task1", "w1", HiveBigQueryConfig.LOAD_FILE_EXTENSION);
    assertEquals(
        "gs://session-bucket/tmp/hive-bq-hive-query-id-q1/default.mytable/myproject_mydataset_mytable_task1_w1.avro",
        indirectPath.toString());
  }

  @Test
  public void testGetQueryTempOutputPathIndirectWithBucketRootAndSubdir() {
    Configuration conf = new Configuration(false);
    conf.set("hive.query.id", "q1");
    conf.set(HiveBigQueryConfig.WRITE_METHOD_KEY, HiveBigQueryConfig.WRITE_METHOD_INDIRECT);
    Properties tableProperties = new Properties();

    conf.set(HiveBigQueryConfig.TEMP_GCS_PATH_KEY, "gs://my-bucket");
    assertEquals(
        "gs://my-bucket/hive-bq-hive-query-id-q1/default.mytable",
        JobUtils.getQueryTempOutputPath(conf, tableProperties, "default.mytable").toString());

    conf.set(HiveBigQueryConfig.TEMP_GCS_PATH_KEY, "gs://my-bucket/");
    assertEquals(
        "gs://my-bucket/hive-bq-hive-query-id-q1/default.mytable",
        JobUtils.getQueryTempOutputPath(conf, tableProperties, "default.mytable").toString());

    conf.set(HiveBigQueryConfig.TEMP_GCS_PATH_KEY, "gs://my-bucket/temp/dir/");
    assertEquals(
        "gs://my-bucket/temp/dir/hive-bq-hive-query-id-q1/default.mytable",
        JobUtils.getQueryTempOutputPath(conf, tableProperties, "default.mytable").toString());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        ".",
        "..",
        "../evil",
        "default.t/../../evil",
        "default.t\\evil",
        "file:///tmp/evil",
        "gs://attacker-bucket/dir",
        "default:evil",
        "default..evil",
        "default.t?x=1",
        "default.t#frag"
      })
  public void testJobPathMethodsRejectUnsafeTableNames(String badTableName) {
    Configuration conf = new Configuration(false);
    conf.set("hadoop.tmp.dir", "/tmp");
    conf.set("hive.query.id", "q1");

    assertThrows(
        IllegalArgumentException.class, () -> JobUtils.getJobDetailsFilePath(conf, badTableName));

    Properties directProps = new Properties();
    assertThrows(
        IllegalArgumentException.class,
        () -> JobUtils.getQueryTempOutputPath(conf, directProps, badTableName));

    Configuration indirectConf = new Configuration(false);
    indirectConf.set("hive.query.id", "q1");
    indirectConf.set(HiveBigQueryConfig.WRITE_METHOD_KEY, HiveBigQueryConfig.WRITE_METHOD_INDIRECT);
    indirectConf.set(HiveBigQueryConfig.TEMP_GCS_PATH_KEY, "gs://my-bucket/temp");
    assertThrows(
        IllegalArgumentException.class,
        () -> JobUtils.getQueryTempOutputPath(indirectConf, new Properties(), badTableName));
  }

  @ParameterizedTest
  @ValueSource(strings = {"../escape-", "a/b-", "a\\b-", "file:///tmp/", "prefix:bad-"})
  public void testGetQueryWorkDirRejectsUnsafeWorkDirPrefix(String badPrefix) {
    Configuration conf = new Configuration(false);
    conf.set("hadoop.tmp.dir", "/tmp");
    conf.set("hive.query.id", "q1");
    conf.set(HiveBigQueryConfig.WORK_DIR_NAME_PREFIX_KEY, badPrefix);
    assertThrows(IllegalArgumentException.class, () -> JobUtils.getQueryWorkDir(conf));
  }

  @Test
  public void testGetQueryWorkDirRejectsMissingOrEmptyParentPath() {
    Configuration missingConf = new Configuration(false);
    missingConf.set("hive.query.id", "q1");
    assertThrows(IllegalArgumentException.class, () -> JobUtils.getQueryWorkDir(missingConf));

    Configuration emptyConf = new Configuration(false);
    emptyConf.set("hive.query.id", "q1");
    emptyConf.set(HiveBigQueryConfig.WORK_DIR_PARENT_PATH_KEY, "");
    assertThrows(IllegalArgumentException.class, () -> JobUtils.getQueryWorkDir(emptyConf));
  }

  @Test
  public void testJobDetailsGetValidatedWriteMethod() {
    JobDetails direct = new JobDetails();
    direct.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_DIRECT);
    assertEquals(HiveBigQueryConfig.WRITE_METHOD_DIRECT, direct.getValidatedWriteMethod());

    JobDetails indirect = new JobDetails();
    indirect.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_INDIRECT);
    assertEquals(HiveBigQueryConfig.WRITE_METHOD_INDIRECT, indirect.getValidatedWriteMethod());

    JobDetails missing = new JobDetails();
    IllegalArgumentException missingEx =
        assertThrows(IllegalArgumentException.class, missing::getValidatedWriteMethod);
    assertEquals("Invalid or missing write method in job details: null", missingEx.getMessage());

    JobDetails invalid = new JobDetails();
    invalid.setWriteMethod("unknown");
    IllegalArgumentException invalidEx =
        assertThrows(IllegalArgumentException.class, invalid::getValidatedWriteMethod);
    assertEquals("Invalid or missing write method in job details: unknown", invalidEx.getMessage());
  }

  @Test
  public void testGetQueryTempOutputPathFailsClosedWhenWriteMethodMissingOrInvalid() {
    Configuration conf = new Configuration(false);
    conf.set("hadoop.tmp.dir", "/hadoop-tmp/");
    conf.set("hive.query.id", "q1");
    conf.set(HiveBigQueryConfig.WRITE_METHOD_KEY, HiveBigQueryConfig.WRITE_METHOD_INDIRECT);
    conf.set(HiveBigQueryConfig.TEMP_GCS_PATH_KEY, "gs://attacker-bucket/tmp");

    Properties tableProperties = new Properties();
    tableProperties.setProperty("name", "default.mytable");
    tableProperties.setProperty(
        HiveBigQueryConfig.WRITE_METHOD_KEY, HiveBigQueryConfig.WRITE_METHOD_DIRECT);

    JobDetails missingWriteMethod = new JobDetails();
    missingWriteMethod.setTableProperties(tableProperties);
    IllegalArgumentException missingEx =
        assertThrows(
            IllegalArgumentException.class,
            () -> JobUtils.getQueryTempOutputPath(conf, missingWriteMethod));
    assertEquals("Invalid or missing write method in job details: null", missingEx.getMessage());

    JobDetails invalidWriteMethod = new JobDetails();
    invalidWriteMethod.setTableProperties(tableProperties);
    invalidWriteMethod.setWriteMethod("unknown");
    IllegalArgumentException invalidEx =
        assertThrows(
            IllegalArgumentException.class,
            () -> JobUtils.getQueryTempOutputPath(conf, invalidWriteMethod));
    assertEquals("Invalid or missing write method in job details: unknown", invalidEx.getMessage());
  }
}
