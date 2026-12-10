/*
 * Copyright 2026 Google Inc. All Rights Reserved.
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
package com.google.cloud.hive.bigquery.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputSplit;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import com.google.cloud.hive.bigquery.connector.output.OutputCommitterUtils;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapred.JobConf;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

public class StorageHandlerCheckTest {

  private static final String EXPECTED_MESSAGE =
      "The BigQuery connector's input format, output format, and SerDe can only be used by tables"
          + " created with STORED BY"
          + " 'com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler'. Recreate the table"
          + " with that clause.";

  /** Stands in for a version-specific subclass of the storage handler. */
  public abstract static class SubclassStorageHandler extends BigQueryStorageHandlerBase {}

  /** A JobConf like the one Hive builds for a native table that names the connector's classes. */
  private static JobConf nativeTableJobConf() {
    JobConf jobConf = new JobConf(false);
    jobConf.set("bq.table", "myproject.mydataset.mytable");
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    return jobConf;
  }

  // These tests cover Hive versions without job secrets (Hive 1 and 2). See
  // StorageHandlerCheckJobSecretsTest for Hive 3.
  @BeforeEach
  public void useJobConfChecks() {
    StorageHandlerCheck.setUsesJobSecretsForTesting(false);
  }

  @AfterEach
  public void restoreDetection() {
    StorageHandlerCheck.setUsesJobSecretsForTesting(null);
  }

  private static void assertStorageHandlerRequired(Throwable e) {
    assertEquals(EXPECTED_MESSAGE, e.getMessage());
  }

  @Test
  public void testIsBigQueryStorageHandler() {
    assertTrue(
        StorageHandlerCheck.isBigQueryStorageHandler(
            "com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler"));
    assertTrue(
        StorageHandlerCheck.isBigQueryStorageHandler(SubclassStorageHandler.class.getName()));
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(
      strings = {
        "",
        " com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler",
        "com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler ",
        "com.google.cloud.hive.bigquery.connector.bigquerystoragehandler",
        "com.example.DoesNotExist",
        "java.lang.String",
        "org.apache.hadoop.hive.ql.metadata.DefaultStorageHandler"
      })
  public void testIsNotBigQueryStorageHandler(String className) {
    assertFalse(StorageHandlerCheck.isBigQueryStorageHandler(className));
    assertStorageHandlerRequired(
        assertThrows(IllegalArgumentException.class, () -> StorageHandlerCheck.check(className)));
  }

  @Test
  public void testCheckConfigurationAndProperties() {
    Configuration conf = new Configuration(false);
    conf.set("storage_handler", "com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler");
    StorageHandlerCheck.check(conf);
    Properties properties = new Properties();
    properties.setProperty(
        "storage_handler", "com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler");
    StorageHandlerCheck.check(properties);

    assertThrows(
        IllegalArgumentException.class, () -> StorageHandlerCheck.check(new Configuration(false)));
    assertThrows(IllegalArgumentException.class, () -> StorageHandlerCheck.check(new Properties()));
    assertThrows(
        IllegalArgumentException.class, () -> StorageHandlerCheck.check((Properties) null));
  }

  @Test
  public void testInputFormatRejectsNativeTable() {
    BigQueryInputFormat inputFormat = new BigQueryInputFormat();
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class, () -> inputFormat.getSplits(nativeTableJobConf(), 1)));
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                inputFormat.getRecordReader(new BigQueryInputSplit(), nativeTableJobConf(), null)));
  }

  @Test
  public void testOutputFormatRejectsNativeTable() {
    BigQueryOutputFormat outputFormat = new BigQueryOutputFormat();
    Properties tableProperties = new Properties();
    tableProperties.setProperty("name", "default.native_test");
    tableProperties.setProperty("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    // Even if an input table of the same job lent its storage_handler to the job configuration
    JobConf jobConf = nativeTableJobConf();
    jobConf.set("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                outputFormat.getHiveRecordWriter(
                    jobConf, null, Writable.class, false, tableProperties, null)));
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                outputFormat.getRecordWriter(
                    null, nativeTableJobConf(), "default.native_test", null)));
  }

  @Test
  public void testCommitterRejectsJobDetailsWithoutStorageHandler() {
    JobDetails jobDetails = new JobDetails();
    Properties tableProperties = new Properties();
    tableProperties.setProperty("name", "default.native_test");
    tableProperties.setProperty("bq.table", "myproject.mydataset.mytable");
    jobDetails.setTableProperties(tableProperties);
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> OutputCommitterUtils.commitJob(nativeTableJobConf(), jobDetails)));
  }

  private static final String CREDENTIALS_CHANGED =
      "The job configuration's credential settings differ from those when the query was"
          + " compiled. Another table in the query may set them as table properties, or the"
          + " HiveServer2 and worker configurations may differ (for example, because the"
          + " settings are in hive.conf.hidden.list). Credential settings in the job"
          + " configuration: [bq.access.token.provider.fqcn, fs.gs.auth.type]";

  /** A JobConf like the one Hive builds for a connector table, with the compile-time digest. */
  private static JobConf connectorTableJobConf() {
    JobConf jobConf = new JobConf(false);
    jobConf.set("bq.table", "myproject.mydataset.mytable");
    jobConf.set("fs.gs.auth.type", "ACCESS_TOKEN_PROVIDER");
    jobConf.set(CredentialsDigest.DIGEST_KEY, CredentialsDigest.compute(jobConf));
    jobConf.set("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    return jobConf;
  }

  @Test
  public void testGetSplitsRemovesStorageHandler() {
    // Hive passes the same configuration to the input format of the next table it reads, so a
    // native table read later can't reuse this table's storage_handler.
    JobConf jobConf = connectorTableJobConf();
    // Make building the BigQuery client fail right away, without any network call, by recording
    // a token provider class that doesn't exist in the compile-time digest.
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    jobConf.set(CredentialsDigest.DIGEST_KEY, CredentialsDigest.compute(jobConf));
    BigQueryInputFormat inputFormat = new BigQueryInputFormat();
    assertThrows(RuntimeException.class, () -> inputFormat.getSplits(jobConf, 1));
    assertEquals(null, jobConf.get("storage_handler"));
    assertStorageHandlerRequired(
        assertThrows(IllegalArgumentException.class, () -> inputFormat.getSplits(jobConf, 1)));
  }

  @Test
  public void testGetSplitsRejectsChangedCredentials() {
    JobConf jobConf = connectorTableJobConf();
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertEquals(CREDENTIALS_CHANGED, e.getMessage());
  }

  @Test
  public void testGetRecordReaderRejectsChangedCredentials() {
    JobConf jobConf = connectorTableJobConf();
    // Fetch tasks call getRecordReader with the configuration getSplits removed it from
    jobConf.unset("storage_handler");
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryInputFormat().getRecordReader(new BigQueryInputSplit(), jobConf, null));
    assertEquals(CREDENTIALS_CHANGED, e.getMessage());
  }

  @Test
  public void testRecordWritersRejectChangedCredentials() {
    BigQueryOutputFormat outputFormat = new BigQueryOutputFormat();
    Properties tableProperties = new Properties();
    tableProperties.setProperty("name", "default.mytable");
    tableProperties.setProperty("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    JobConf jobConf = connectorTableJobConf();
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    assertEquals(
        CREDENTIALS_CHANGED,
        assertThrows(
                IllegalArgumentException.class,
                () ->
                    outputFormat.getHiveRecordWriter(
                        jobConf, null, Writable.class, false, tableProperties, null))
            .getMessage());
    assertEquals(
        CREDENTIALS_CHANGED,
        assertThrows(
                IllegalArgumentException.class,
                () -> outputFormat.getRecordWriter(null, jobConf, "default.mytable", null))
            .getMessage());
  }

  @Test
  public void testRecordWritersRejectMissingDigest() {
    Properties tableProperties = new Properties();
    tableProperties.setProperty("name", "default.mytable");
    tableProperties.setProperty("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    JobConf jobConf = connectorTableJobConf();
    jobConf.unset(CredentialsDigest.DIGEST_KEY);
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryOutputFormat()
                    .getHiveRecordWriter(
                        jobConf, null, Writable.class, false, tableProperties, null)));
  }

  @Test
  public void testInputFormatDoesNotDeserializeHCatalogJobInfoForNativeTable() {
    JobConf jobConf = nativeTableJobConf();
    // Not a valid serialized object: deserializing it would fail with a different error
    jobConf.set("mapreduce.lib.hcat.job.info", "AAAA");
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1)));
  }

  @Test
  public void testGetRecordReaderOnlyAcceptsItsOwnSplits() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> new BigQueryInputFormat().getRecordReader(null, connectorTableJobConf(), null));
    assertEquals(
        "The BigQuery connector's input format can only read splits that it created",
        e.getMessage());
  }

  @Test
  public void testRecordedDigestIsReadWithoutVariableExpansion() {
    JobConf jobConf = connectorTableJobConf();
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    // A digest that only matches once ${...} is expanded must not be accepted
    jobConf.set("my.digest", CredentialsDigest.compute(jobConf));
    jobConf.set(CredentialsDigest.DIGEST_KEY, "${my.digest}");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> StorageHandlerCheck.checkWriteCredentialsDigest(jobConf));
    assertEquals(CREDENTIALS_CHANGED, e.getMessage());
  }
}
