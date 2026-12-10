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

import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputSplit;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputCommitter;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapred.JobConf;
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
  public static class SubclassStorageHandler extends BigQueryStorageHandler {}

  /** A JobConf like the one Hive builds for a native table that names the connector's classes. */
  private static JobConf nativeTableJobConf() {
    JobConf jobConf = new JobConf(false);
    jobConf.set("bq.table", "myproject.mydataset.mytable");
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    return jobConf;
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
    jobConf.set("storage_handler", BigQueryStorageHandler.class.getName());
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
            () -> BigQueryOutputCommitter.commit(nativeTableJobConf(), jobDetails)));
  }
}
