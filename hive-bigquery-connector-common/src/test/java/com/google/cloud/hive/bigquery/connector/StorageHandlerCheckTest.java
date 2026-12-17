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
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import com.google.cloud.hive.bigquery.connector.output.OutputCommitterUtils;
import java.io.FileNotFoundException;
import java.nio.file.Path;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hive.hcatalog.common.HCatConstants;
import org.apache.hive.hcatalog.common.HCatUtil;
import org.apache.hive.hcatalog.mapreduce.OutputJobInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

public class StorageHandlerCheckTest {

  private static final String EXPECTED_MESSAGE =
      "The BigQuery connector's input format and output format can only be used by tables"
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
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.WRITE));
    jobConf.set("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    return jobConf;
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
  public void testRecordedDigestIsReadWithoutVariableExpansion() {
    JobConf jobConf = connectorTableJobConf();
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    // A digest that only matches once ${...} is expanded must not be accepted
    jobConf.set("my.digest", CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.WRITE));
    jobConf.set(CredentialsDigest.DIGEST_KEY, "${my.digest}");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> StorageHandlerCheck.checkWriteCredentialsDigest(jobConf));
    assertEquals(CREDENTIALS_CHANGED, e.getMessage());
  }

  @Test
  public void testGetHiveRecordWriterIgnoresHCatalogOutputJobInfo(@TempDir Path tempDir)
      throws Exception {
    // Another table in a Hive query could set mapreduce.lib.hcatoutput.info in jobConf to redirect
    // job-details.json lookup to an attacker-controlled path or table directory.
    JobConf jobConf = new JobConf();
    jobConf.set("fs.defaultFS", "file:///");
    jobConf.set("hadoop.tmp.dir", tempDir.toString());
    jobConf.set("hive.query.id", "q_f3");
    jobConf.set("bq.table", "myproject.mydataset.mytable");
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.WRITE));

    // Place an attacker job-details.json under an attacker table directory inside the work dir
    JobDetails attackerDetails = new JobDetails();
    Properties attackerProps = new Properties();
    attackerProps.setProperty("name", "attacker.pwn");
    attackerProps.setProperty("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    attackerProps.setProperty("bq.access.token.provider.fqcn", "com.example.AttackerProvider");
    attackerDetails.setTableProperties(attackerProps);
    attackerDetails.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_DIRECT);
    attackerDetails.writeFile(jobConf);

    OutputJobInfo spoofedOutputInfo = OutputJobInfo.create("attacker", "pwn", null);
    jobConf.set(HCatConstants.HCAT_KEY_OUTPUT_INFO, HCatUtil.serialize(spoofedOutputInfo));

    Properties tableProperties = new Properties();
    tableProperties.setProperty("name", "default.real_table");
    tableProperties.setProperty("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);

    // getHiveRecordWriter must ignore mapreduce.lib.hcatoutput.info and look up default.real_table
    // (which has no job-details.json here, throwing FileNotFoundException referencing real_table).
    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                new BigQueryOutputFormat()
                    .getHiveRecordWriter(
                        jobConf, null, Writable.class, false, tableProperties, null));
    assertTrue(
        e.getMessage().contains("default.real_table"),
        "Expected lookup for default.real_table, got: " + e.getMessage());
  }

  @Test
  public void testRecordWritersRejectJobDetailsWithoutStorageHandler(@TempDir Path tempDir)
      throws Exception {
    JobConf jobConf = new JobConf();
    jobConf.set("fs.defaultFS", "file:///");
    jobConf.set("hadoop.tmp.dir", tempDir.toString());
    jobConf.set("hive.query.id", "q_f3_handler");
    jobConf.set("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.WRITE));

    JobDetails tamperedDetails = new JobDetails();
    Properties tamperedProps = new Properties();
    tamperedProps.setProperty("name", "default.mytable");
    tamperedProps.setProperty("bq.table", "myproject.mydataset.mytable");
    tamperedDetails.setTableProperties(tamperedProps);
    tamperedDetails.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_DIRECT);
    tamperedDetails.writeFile(jobConf);

    Properties tableProperties = new Properties();
    tableProperties.setProperty("name", "default.mytable");
    tableProperties.setProperty("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);

    BigQueryOutputFormat outputFormat = new BigQueryOutputFormat();
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                outputFormat.getHiveRecordWriter(
                    jobConf, null, Writable.class, false, tableProperties, null)));
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> outputFormat.getRecordWriter(null, jobConf, "default.mytable", null)));
  }

  @Test
  public void testHCatalogGetRecordWriterRejectsTraversalInOutputJobInfo(@TempDir Path tempDir)
      throws Exception {
    JobConf jobConf = new JobConf();
    jobConf.set("fs.defaultFS", "file:///");
    jobConf.set("hadoop.tmp.dir", tempDir.toString());
    jobConf.set("hive.query.id", "q_f3_hcat");
    jobConf.set("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.WRITE));

    OutputJobInfo badOutputInfo = OutputJobInfo.create("file:///tmp/evil", "pwn", null);
    jobConf.set(HCatConstants.HCAT_KEY_OUTPUT_INFO, HCatUtil.serialize(badOutputInfo));

    assertThrows(
        IllegalArgumentException.class,
        () -> new BigQueryOutputFormat().getRecordWriter(null, jobConf, "ignored", null));
  }

  @Test
  public void testAbortJobHandlesEmptyJobDetailsFile(@TempDir Path tempDir) throws Exception {
    JobConf jobConf = new JobConf();
    jobConf.set("fs.defaultFS", "file:///");
    jobConf.set("hadoop.tmp.dir", tempDir.toString());
    jobConf.set("hive.query.id", "q_empty_abort");

    org.apache.hadoop.fs.Path detailsPath =
        com.google.cloud.hive.bigquery.connector.utils.JobUtils.getJobDetailsFilePath(
            jobConf, "default.mytable");
    detailsPath.getFileSystem(jobConf).create(detailsPath, true).close();

    // Empty JSON causes Gson to return null; abortJob must return cleanly without NPE.
    OutputCommitterUtils.abortJob(jobConf, "default.mytable");
  }

  @Test
  public void testAbortJobSkipsJobDetailsWithDeniedProperty(@TempDir Path tempDir)
      throws Exception {
    JobConf jobConf = new JobConf();
    jobConf.set("fs.defaultFS", "file:///");
    jobConf.set("hadoop.tmp.dir", tempDir.toString());
    jobConf.set("hive.query.id", "q_denied_abort");
    // Unresolvable provider ensures DirectOutputCommitter.abortJob fails deterministically even if
    // the test environment has GCP credentials.
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");

    JobDetails deniedDetails = new JobDetails();
    Properties deniedProps = new Properties();
    deniedProps.setProperty("name", "default.mytable");
    deniedProps.setProperty("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    deniedProps.setProperty("bq.access.token", "fake-test-token-value");
    deniedDetails.setTableProperties(deniedProps);
    deniedDetails.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_DIRECT);
    deniedDetails.writeFile(jobConf);

    org.apache.hadoop.fs.Path detailsPath = deniedDetails.getFilePath(jobConf);
    assertTrue(detailsPath.getFileSystem(jobConf).exists(detailsPath));

    // Denied table properties must cause abortJob to skip before initializing BigQuery or cleaning
    // up.
    OutputCommitterUtils.abortJob(jobConf, "default.mytable");
    assertTrue(detailsPath.getFileSystem(jobConf).exists(detailsPath));
  }

  @Test
  public void testRecordWriterRejectsDeniedWritePropsAndInvalidWriteMethod(@TempDir Path tempDir)
      throws Exception {
    JobConf jobConf = new JobConf();
    jobConf.set("fs.defaultFS", "file:///");
    jobConf.set("hadoop.tmp.dir", tempDir.toString());
    jobConf.set("hive.query.id", "q_r4_writer");
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.WRITE));

    Properties tableProperties = new Properties();
    tableProperties.setProperty("name", "default.mytable");
    tableProperties.setProperty("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);

    // JobDetails carrying a denied write staging property in tableProperties is rejected
    JobDetails deniedWriteDetails = new JobDetails();
    Properties deniedProps = new Properties();
    deniedProps.setProperty("name", "default.mytable");
    deniedProps.setProperty("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    deniedProps.setProperty("bq.temp.gcs.path", "gs://attacker-bucket/tmp");
    deniedWriteDetails.setTableProperties(deniedProps);
    deniedWriteDetails.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_DIRECT);
    deniedWriteDetails.writeFile(jobConf);

    BigQueryOutputFormat outputFormat = new BigQueryOutputFormat();
    IllegalArgumentException deniedEx =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                outputFormat.getHiveRecordWriter(
                    jobConf, null, Writable.class, false, tableProperties, null));
    assertTrue(deniedEx.getMessage().contains("[bq.temp.gcs.path]"), deniedEx.getMessage());

    // JobDetails missing writeMethod is rejected cleanly
    JobDetails missingMethodDetails = new JobDetails();
    Properties cleanProps = new Properties();
    cleanProps.setProperty("name", "default.mytable");
    cleanProps.setProperty("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    missingMethodDetails.setTableProperties(cleanProps);
    missingMethodDetails.writeFile(jobConf);

    IllegalArgumentException methodEx =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                outputFormat.getHiveRecordWriter(
                    jobConf, null, Writable.class, false, tableProperties, null));
    assertTrue(
        methodEx.getMessage().contains("Invalid or missing write method"), methodEx.getMessage());

    // abortJob also skips cleanly when writeMethod is missing
    OutputCommitterUtils.abortJob(jobConf, "default.mytable");
  }

  @Test
  public void testGetOutputTablesHandlesNullAndEmpty() {
    JobConf emptyConf = new JobConf(false);
    assertTrue(OutputCommitterUtils.getOutputTables(emptyConf).isEmpty());
    emptyConf.set(HiveBigQueryConfig.OUTPUT_TABLES_KEY, "");
    assertTrue(OutputCommitterUtils.getOutputTables(emptyConf).isEmpty());
  }
}
