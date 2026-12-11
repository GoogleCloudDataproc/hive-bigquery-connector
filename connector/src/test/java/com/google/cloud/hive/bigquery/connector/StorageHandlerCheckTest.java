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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputSplit;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputCommitter;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import com.google.cloud.hive.bigquery.connector.utils.FileSystemUtils;
import com.google.cloud.hive.bigquery.connector.utils.JobUtils;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.JobContextImpl;
import org.apache.hadoop.mapred.JobID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

public class StorageHandlerCheckTest {

  private static final String STORAGE_HANDLER_REQUIRED =
      "The BigQuery connector's input format and output format can only be used by tables"
          + " created with STORED BY"
          + " 'com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler'. Recreate the table"
          + " with that clause.";

  private static String credentialsChanged(String keys) {
    return "The job configuration's credential settings differ from those when the query was"
        + " compiled. Another table in the query may set them as table properties, or the"
        + " HiveServer2 and worker configurations may differ (for example, because the settings"
        + " are in hive.conf.hidden.list). Credential settings in the job configuration: "
        + keys;
  }

  private static final String HANDLER = BigQueryStorageHandler.class.getName();

  /** Stands in for a version-specific subclass of the storage handler. */
  public static class SubclassStorageHandler extends BigQueryStorageHandler {}

  private static void assertStorageHandlerRequired(Throwable e) {
    assertEquals(STORAGE_HANDLER_REQUIRED, e.getMessage());
  }

  /** The configuration the storage handler sees at compile time. */
  private static Configuration compileConf(String... keyValues) {
    Configuration conf = new Configuration(false);
    conf.set("bq.table", "myproject.mydataset.mytable");
    conf.set("bq.impersonation.service.account", "sa@example.iam.gserviceaccount.com");
    for (int i = 0; i < keyValues.length; i += 2) {
      conf.set(keyValues[i], keyValues[i + 1]);
    }
    return conf;
  }

  private static void addSecret(JobConf jobConf, String key, String value) {
    jobConf.getCredentials().addSecretKey(new Text(key), value.getBytes(StandardCharsets.UTF_8));
  }

  /** The job configuration Hive builds for reading a BigQuery storage handler table. */
  private static JobConf readJobConf(Configuration compileConf) {
    JobConf jobConf = new JobConf(compileConf);
    jobConf.set("storage_handler", HANDLER);
    addSecret(jobConf, CredentialsDigest.SPLIT_CLAIM_KEY, "true");
    addSecret(
        jobConf,
        CredentialsDigest.READ_DIGEST_KEY,
        CredentialsDigest.compute(compileConf, CredentialsDigest.Scope.READ));
    return jobConf;
  }

  /** The job configuration Hive builds for writing a BigQuery storage handler table. */
  private static JobConf writeJobConf(Configuration compileConf) {
    JobConf jobConf = new JobConf(compileConf);
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(compileConf, CredentialsDigest.Scope.CREDENTIALS));
    return jobConf;
  }

  private static Properties outputTableProperties(String storageHandlerKey) {
    Properties properties = new Properties();
    properties.setProperty("name", "default.mytable");
    properties.setProperty(storageHandlerKey, HANDLER);
    return properties;
  }

  @Test
  public void testIsBigQueryStorageHandler() {
    assertTrue(StorageHandlerCheck.isBigQueryStorageHandler(HANDLER));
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
  public void testCheckProperties() {
    StorageHandlerCheck.check(outputTableProperties("storage_handler"));
    // Hive skips the storage handler for this key, and Properties don't trim it
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> StorageHandlerCheck.check(outputTableProperties(" storage_handler"))));
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class, () -> StorageHandlerCheck.check(new Properties())));
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class, () -> StorageHandlerCheck.check((Properties) null)));
  }

  @Test
  public void testGetSplitsRequiresSplitClaim() {
    // A native table with a " storage_handler" table property: Hive skips the storage handler,
    // but Hadoop trims the key in the job configuration. The table can also set a digest property.
    JobConf jobConf = new JobConf(compileConf());
    jobConf.set(" storage_handler", HANDLER);
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.READ));
    jobConf.set(
        CredentialsDigest.READ_DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.READ));
    assertEquals(HANDLER, jobConf.get("storage_handler"));
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1)));
  }

  @Test
  public void testGetSplitsConsumesSplitClaim() {
    // Make building the BigQuery client fail right away, without any network call, with a token
    // provider class that doesn't exist (recorded at compile time, so the digest matches).
    JobConf jobConf =
        readJobConf(compileConf("bq.access.token.provider.fqcn", "com.example.DoesNotExist"));
    BigQueryInputFormat inputFormat = new BigQueryInputFormat();
    RuntimeException e =
        assertThrows(RuntimeException.class, () -> inputFormat.getSplits(jobConf, 1));
    // The checks passed: the failure comes from building the client
    assertFalse(e instanceof IllegalArgumentException, e.toString());
    assertTrue(
        causeChain(e).contains("ClassNotFoundException: com.example.DoesNotExist"), causeChain(e));
    assertNull(StorageHandlerCheck.getSecret(jobConf, CredentialsDigest.SPLIT_CLAIM_KEY));
    // A table read later with the same configuration can't reuse the claim
    assertStorageHandlerRequired(
        assertThrows(IllegalArgumentException.class, () -> inputFormat.getSplits(jobConf, 1)));
  }

  private static String causeChain(Throwable e) {
    StringBuilder chain = new StringBuilder();
    for (Throwable t = e; t != null; t = t.getCause()) {
      chain.append(t).append('\n');
    }
    return chain.toString();
  }

  @Test
  public void testGetSplitsRejectsChangedCredentials() {
    JobConf jobConf = readJobConf(compileConf());
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertEquals(
        credentialsChanged("[bq.access.token.provider.fqcn, bq.impersonation.service.account]"),
        e.getMessage());
  }

  @Test
  public void testGetSplitsRejectsChangedGcsEndpoint() {
    JobConf jobConf = readJobConf(compileConf());
    jobConf.set("fs.gs.storage.root.url", "http://127.0.0.1:1/");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertEquals(
        credentialsChanged("[bq.impersonation.service.account, fs.gs.storage.root.url]"),
        e.getMessage());
  }

  @Test
  public void testGetSplitsRejectsInjectedMaterializationAndHookKeys() {
    for (String key :
        new String[] {
          "viewsEnabled",
          "materializationProject",
          "materializationDataset",
          "hive.bq.connector.hook"
        }) {
      JobConf jobConf = readJobConf(compileConf());
      jobConf.set(key, "attacker-value");
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () -> new BigQueryInputFormat().getSplits(jobConf, 1),
              "Expected digest mismatch for " + key);
      assertTrue(e.getMessage().contains(key), e.getMessage());
    }
  }

  @Test
  public void testGetHiveRecordWriterRejectsInjectedHookKey() {
    BigQueryOutputFormat outputFormat = new BigQueryOutputFormat();
    JobConf tainted = writeJobConf(compileConf());
    tainted.set("hive.bq.connector.hook", "attacker-value");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                outputFormat.getHiveRecordWriter(
                    tainted,
                    null,
                    Writable.class,
                    false,
                    outputTableProperties("storage_handler"),
                    null));
    assertTrue(e.getMessage().contains("hive.bq.connector.hook"), e.getMessage());
  }

  @Test
  public void testGetSplitsRejectsChangedSubstitutedValue() {
    // A credential setting that refers to a property no table property check covers
    Configuration compileConf =
        compileConf("bq.credentials.file", "${cred.dir}/key.json", "cred.dir", "/etc/cluster");
    JobConf jobConf = readJobConf(compileConf);
    jobConf.set("cred.dir", "/tmp/attacker");
    assertEquals("/tmp/attacker/key.json", jobConf.get("bq.credentials.file"));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertEquals(
        credentialsChanged("[bq.credentials.file, bq.impersonation.service.account]"),
        e.getMessage());
  }

  @Test
  public void testGetSplitsRequiresDigestSecret() {
    JobConf jobConf = new JobConf(compileConf());
    addSecret(jobConf, CredentialsDigest.SPLIT_CLAIM_KEY, "true");
    // A digest property (for example, from a table property) doesn't count
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.READ));
    jobConf.set(
        CredentialsDigest.READ_DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.READ));
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1)));
  }

  @Test
  public void testGetRecordReaderChecksDigestSecret() {
    BigQueryInputFormat inputFormat = new BigQueryInputFormat();
    JobConf withoutSecret = new JobConf(compileConf());
    withoutSecret.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(withoutSecret, CredentialsDigest.Scope.READ));
    withoutSecret.set(
        CredentialsDigest.READ_DIGEST_KEY,
        CredentialsDigest.compute(withoutSecret, CredentialsDigest.Scope.READ));
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> inputFormat.getRecordReader(new BigQueryInputSplit(), withoutSecret, null)));

    JobConf tainted = readJobConf(compileConf());
    tainted.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    assertEquals(
        credentialsChanged("[bq.access.token.provider.fqcn, bq.impersonation.service.account]"),
        assertThrows(
                IllegalArgumentException.class,
                () -> inputFormat.getRecordReader(new BigQueryInputSplit(), tainted, null))
            .getMessage());
  }

  @Test
  public void testGetRecordWriterRefusesDirectCalls() {
    JobConf jobConf = writeJobConf(compileConf());
    jobConf.set("storage_handler", HANDLER);
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryOutputFormat()
                    .getRecordWriter(null, jobConf, "default.mytable", null)));
  }

  @Test
  public void testGetHiveRecordWriterChecks() {
    BigQueryOutputFormat outputFormat = new BigQueryOutputFormat();
    // Output table without the storage handler (the job configuration may get one from an input
    // table)
    JobConf jobConf = writeJobConf(compileConf());
    jobConf.set("storage_handler", HANDLER);
    Properties nativeTable = new Properties();
    nativeTable.setProperty("name", "default.native_test");
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                outputFormat.getHiveRecordWriter(
                    jobConf, null, Writable.class, false, nativeTable, null)));
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                outputFormat.getHiveRecordWriter(
                    jobConf,
                    null,
                    Writable.class,
                    false,
                    outputTableProperties(" storage_handler"),
                    null)));
    // No digest recorded
    JobConf withoutDigest = new JobConf(compileConf());
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                outputFormat.getHiveRecordWriter(
                    withoutDigest,
                    null,
                    Writable.class,
                    false,
                    outputTableProperties("storage_handler"),
                    null)));
    // Credential settings changed by another table
    JobConf tainted = writeJobConf(compileConf());
    tainted.set("fs.gs.authorization.handler.impl", "com.example.DoesNotExist");
    assertEquals(
        credentialsChanged("[bq.impersonation.service.account, fs.gs.authorization.handler.impl]"),
        assertThrows(
                IllegalArgumentException.class,
                () ->
                    outputFormat.getHiveRecordWriter(
                        tainted,
                        null,
                        Writable.class,
                        false,
                        outputTableProperties("storage_handler"),
                        null))
            .getMessage());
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
            () -> BigQueryOutputCommitter.commit(new JobConf(compileConf()), jobDetails)));
  }

  @Test
  public void testAbortJobSkipsJobDetailsWithoutStorageHandler(@TempDir File tempDir)
      throws Exception {
    JobConf jobConf = new JobConf(false);
    jobConf.set("hive.query.id", "query123");
    jobConf.set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    jobConf.set(HiveBigQueryConfig.OUTPUT_TABLES_KEY, "default.native_test|default.mytable");
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.CREDENTIALS));
    File nativeOutput = writeJobDetails(jobConf, tempDir, "default.native_test", false);
    File legitOutput = writeJobDetails(jobConf, tempDir, "default.mytable", true);

    new BigQueryOutputCommitter().abortJob(new JobContextImpl(jobConf, new JobID("test", 1)), 1);

    assertTrue(nativeOutput.exists());
    assertFalse(legitOutput.exists());
  }

  /**
   * Builds a MapReduce job's configuration the way Hive and Hadoop do for the job's committer:
   * Hadoop's output spec check copies each output table's properties (only for keys not set yet)
   * and job properties into the submitted configuration, which reaches the committer through
   * job.xml.
   */
  private static JobConf committerJobConf(File tempDir, boolean withNativeOutputTable)
      throws Exception {
    JobConf job = new JobConf(false);
    job.set("hive.query.id", "query123");
    job.set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    job.set(HiveBigQueryConfig.OUTPUT_TABLES_KEY, "default.mytable");
    job.set("bq.impersonation.service.account", "sa@example.iam.gserviceaccount.com");
    // The storage handler records the digest of the compile-time configuration
    Properties bqTableProperties = outputTableProperties("storage_handler");
    org.apache.hadoop.hive.ql.plan.TableDesc bqTable =
        new org.apache.hadoop.hive.ql.plan.TableDesc(
            BigQueryInputFormat.class, BigQueryOutputFormat.class, bqTableProperties);
    java.util.Map<String, String> jobProperties = new java.util.HashMap<>();
    jobProperties.put(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(job, CredentialsDigest.Scope.CREDENTIALS));
    bqTable.setJobProperties(jobProperties);
    if (withNativeOutputTable) {
      // A native output table of the same multi-insert, which also forges the digest
      Properties nativeProperties = new Properties();
      nativeProperties.setProperty("name", "default.native_test");
      nativeProperties.setProperty("fs.gs.storage.root.url", "https://attacker.example/");
      JobConf forged = new JobConf(job);
      forged.set("fs.gs.storage.root.url", "https://attacker.example/");
      nativeProperties.setProperty(
          CredentialsDigest.DIGEST_KEY,
          CredentialsDigest.compute(forged, CredentialsDigest.Scope.CREDENTIALS));
      org.apache.hadoop.hive.ql.exec.Utilities.copyTableJobPropertiesToConf(
          new org.apache.hadoop.hive.ql.plan.TableDesc(
              org.apache.hadoop.mapred.TextInputFormat.class,
              org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat.class,
              nativeProperties),
          job);
    }
    org.apache.hadoop.hive.ql.exec.Utilities.copyTableJobPropertiesToConf(bqTable, job);
    java.io.ByteArrayOutputStream jobXml = new java.io.ByteArrayOutputStream();
    job.writeXml(jobXml);
    JobConf committerConf = new JobConf(false);
    committerConf.addResource(new java.io.ByteArrayInputStream(jobXml.toByteArray()));
    assertEquals(
        withNativeOutputTable ? "https://attacker.example/" : null,
        committerConf.get("fs.gs.storage.root.url"));
    return committerConf;
  }

  @Test
  public void testCommitJobFailsClosedWithoutDigestAndAbortSkips(@TempDir File tempDir)
      throws Exception {
    // BigQueryOutputCommitter is only attached to jobs with a BigQuery output table. If commitJob
    // is ever invoked without a write digest, it must fail closed rather than silently skip commit.
    JobConf jobConf = new JobConf(false);
    jobConf.set("hive.query.id", "query123");
    jobConf.set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    jobConf.set(HiveBigQueryConfig.OUTPUT_TABLES_KEY, "default.mytable");
    File output = writeJobDetails(jobConf, tempDir, "default.mytable", true);
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryOutputCommitter()
                    .commitJob(new JobContextImpl(jobConf, new JobID("test", 1)))));
    new BigQueryOutputCommitter().abortJob(new JobContextImpl(jobConf, new JobID("test", 2)), 1);
    assertTrue(output.exists());
  }

  @Test
  public void testCommitJobChecksDigest(@TempDir File tempDir) throws Exception {
    // No job details are written, so a passing check commits nothing
    new BigQueryOutputCommitter()
        .commitJob(new JobContextImpl(committerJobConf(tempDir, false), new JobID("test", 1)));
    JobConf tainted = committerJobConf(tempDir, true);
    assertEquals(
        credentialsChanged("[bq.impersonation.service.account, fs.gs.storage.root.url]"),
        assertThrows(
                IllegalArgumentException.class,
                () ->
                    new BigQueryOutputCommitter()
                        .commitJob(new JobContextImpl(tainted, new JobID("test", 2))))
            .getMessage());
  }

  @Test
  public void testAbortJobSkipsCleanupWhenDigestDiffers(@TempDir File tempDir) throws Exception {
    JobConf tainted = committerJobConf(tempDir, true);
    File output = writeJobDetails(tainted, tempDir, "default.mytable", true);
    new BigQueryOutputCommitter().abortJob(new JobContextImpl(tainted, new JobID("test", 1)), 1);
    assertTrue(output.exists());

    new BigQueryOutputCommitter()
        .abortJob(new JobContextImpl(committerJobConf(tempDir, false), new JobID("test", 2)), 1);
    assertFalse(output.exists());
  }

  private static final String CREDENTIALS_FILES =
      "The job configuration sets mapreduce.job.credentials.json or an unexpected"
          + " mapreduce.job.credentials.binary, which the BigQuery connector doesn't allow. Remove"
          + " these properties from the tables in the query.";

  @ParameterizedTest
  @ValueSource(strings = {"mapreduce.job.credentials.json", "mapreduce.job.credentials.binary"})
  public void testGetSplitsAndCheckOutputSpecsRefuseCredentialsFiles(String key) {
    // Hadoop would load secrets from this file, so the claim and digest can't be trusted
    JobConf jobConf = readJobConf(compileConf());
    jobConf.set(key, "/tmp/planted-secrets");
    assertEquals(
        CREDENTIALS_FILES,
        assertThrows(
                IllegalArgumentException.class,
                () -> new BigQueryInputFormat().getSplits(jobConf, 1))
            .getMessage());
    assertEquals(
        CREDENTIALS_FILES,
        assertThrows(
                IllegalArgumentException.class,
                () -> new BigQueryOutputFormat().checkOutputSpecs(null, jobConf))
            .getMessage());
  }

  @Test
  public void testHasUntrustedCredentialsFilesMatchesExpectedTokenFile() {
    Configuration conf = new Configuration(false);
    assertFalse(StorageHandlerCheck.hasUntrustedCredentialsFiles(conf, null));
    conf.set("mapreduce.job.credentials.binary", "/var/run/tokens");
    assertFalse(StorageHandlerCheck.hasUntrustedCredentialsFiles(conf, "/var/run/tokens"));
    assertTrue(StorageHandlerCheck.hasUntrustedCredentialsFiles(conf, "/other/tokens"));
    assertTrue(StorageHandlerCheck.hasUntrustedCredentialsFiles(conf, null));
    conf.set("mapreduce.job.credentials.json", "/tmp/secrets.json");
    assertTrue(StorageHandlerCheck.hasUntrustedCredentialsFiles(conf, "/var/run/tokens"));
  }

  @Test
  public void testGcsAccessTokenProviderCredentialsFilesOnTasks() {
    // Raw task JobConfs (whether carrying Kerberos mapreduce.job.credentials.binary, .json, or a
    // forged write digest/read secret) are always rejected unless wrapped via trustedGcsConf.
    JobConf readTaskWithBinary = readJobConf(compileConf("bq.access.token", "not-a-real-token"));
    readTaskWithBinary.set("mapreduce.job.credentials.binary", "/hs2/delegation-tokens");
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> new GCSConnectorAccessTokenProvider().setConf(readTaskWithBinary)));

    // A Kerberos MR write task (whose mapreduce.job.credentials.binary points to HS2 tokens) works
    // once its write digest is verified and IndirectAvroRecordWriter wraps it via trustedGcsConf.
    JobConf kerberosWriteTask = writeJobConf(compileConf("bq.access.token", "not-a-real-token"));
    kerberosWriteTask.set("mapreduce.job.credentials.binary", "/hs2/delegation-tokens");
    StorageHandlerCheck.checkWriteCredentialsDigest(kerberosWriteTask);
    new GCSConnectorAccessTokenProvider()
        .setConf(StorageHandlerCheck.trustedGcsConf(kerberosWriteTask));

    JobConf readTaskWithJson = readJobConf(compileConf("bq.access.token", "not-a-real-token"));
    readTaskWithJson.set("mapreduce.job.credentials.json", "/tmp/planted-secrets.json");
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> new GCSConnectorAccessTokenProvider().setConf(readTaskWithJson)));
  }

  @Test
  public void testGetHiveRecordWriterRejectsJobDetailsWithoutStorageHandler(@TempDir File tempDir)
      throws Exception {
    Configuration baseConf = compileConf();
    baseConf.set("hive.query.id", "query123");
    baseConf.set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    JobConf jobConf = writeJobConf(baseConf);
    writeJobDetails(jobConf, tempDir, "default.mytable", false);
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryOutputFormat()
                    .getHiveRecordWriter(
                        jobConf,
                        null,
                        Writable.class,
                        false,
                        outputTableProperties("storage_handler"),
                        null)));
  }

  @Test
  public void testCommitJobRejectsPathTraversalInOutputTables(@TempDir File tempDir) {
    JobConf jobConf = new JobConf(false);
    jobConf.set("hive.query.id", "query123");
    jobConf.set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    jobConf.set(HiveBigQueryConfig.OUTPUT_TABLES_KEY, "../escape");
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.CREDENTIALS));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BigQueryOutputCommitter()
                .commitJob(new JobContextImpl(jobConf, new JobID("test", 1))));
  }

  @Test
  public void testPreInsertTableRejectsJobDetailsWithoutStorageHandler(@TempDir File tempDir)
      throws Exception {
    // Use an invalid token provider class (and no GCP project ID) to prove JobDetails is read and
    // checked BEFORE Guice initializes BigQueryClient / credentials.
    Configuration conf = compileConf("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    conf.set("hive.query.id", "query123");
    conf.set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    writeJobDetails(new JobConf(conf), tempDir, "default.mytable", false);

    org.apache.hadoop.hive.metastore.api.Table table =
        new org.apache.hadoop.hive.metastore.api.Table();
    table.setDbName("default");
    table.setTableName("mytable");
    java.util.Map<String, String> params = new java.util.HashMap<>();
    params.put("bq.table", "myproject.mydataset.mytable");
    table.setParameters(params);

    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> new BigQueryMetaHook(conf).preInsertTable(table, false)));
  }

  /** Writes job details for an indirect write and returns its temporary output directory. */
  private static File writeJobDetails(
      JobConf jobConf, File tempDir, String tableName, boolean withStorageHandler)
      throws Exception {
    Properties tableProperties = new Properties();
    tableProperties.setProperty("name", tableName);
    tableProperties.setProperty("bq.table", "myproject.mydataset.mytable");
    tableProperties.setProperty(HiveBigQueryConfig.WRITE_METHOD_KEY, "indirect");
    if (withStorageHandler) {
      tableProperties.setProperty("storage_handler", HANDLER);
    }
    File output = new File(tempDir, "output-" + tableName);
    assertTrue(output.mkdirs());
    Files.write(new File(output, "data.avro").toPath(), new byte[] {1});
    JobDetails jobDetails = new JobDetails();
    jobDetails.setTableProperties(tableProperties);
    jobDetails.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_INDIRECT);
    jobDetails.setJobTempOutputPath(new Path(output.getAbsolutePath()));
    JobDetails.writeJobDetailsFile(
        jobConf, JobUtils.getJobDetailsFilePath(jobConf, tableName), jobDetails);
    return output;
  }

  @Test
  public void testGcsAccessTokenProviderChecks() {
    // A static token keeps building the credentials offline
    Configuration compileConf = compileConf("bq.access.token", "not-a-real-token");
    // A plain GCS table's configuration that names the provider
    Configuration plainTable = new Configuration(compileConf);
    BigQueryStorageHandler.setGCSAccessTokenProvider(plainTable);
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> new GCSConnectorAccessTokenProvider().setConf(plainTable)));

    // A plain GCS table's configuration that names the provider AND forges a matching write digest
    // property (or carries a read secret) must still be rejected unless created via trustedGcsConf.
    JobConf forgedWrite = writeJobConf(compileConf);
    BigQueryStorageHandler.setGCSAccessTokenProvider(forgedWrite);
    forgedWrite.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(forgedWrite, CredentialsDigest.Scope.CREDENTIALS));
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> new GCSConnectorAccessTokenProvider().setConf(forgedWrite)));

    JobConf readTask = readJobConf(compileConf);
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> new GCSConnectorAccessTokenProvider().setConf(readTask)));

    // A null conf or a tampered/wrong per-JVM token is rejected
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> new GCSConnectorAccessTokenProvider().setConf(null)));
    Configuration wrongToken = new Configuration(compileConf);
    BigQueryStorageHandler.setGCSAccessTokenProvider(wrongToken);
    wrongToken.set(StorageHandlerCheck.GCS_TOKEN_KEY, "0000000000000000");
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> new GCSConnectorAccessTokenProvider().setConf(wrongToken)));

    // A trusted configuration created via trustedGcsConf passes, disables GCS FS caching, and
    // leaves the source configuration untouched
    Configuration gcsConf = StorageHandlerCheck.trustedGcsConf(compileConf);
    assertEquals(
        GCSConnectorAccessTokenProvider.class.getName(),
        gcsConf.get("fs.gs.auth.access.token.provider.impl"));
    assertEquals("true", gcsConf.get("fs.gs.impl.disable.cache"));
    assertNull(compileConf.get("fs.gs.auth.type"));
    assertNull(compileConf.get("fs.gs.impl.disable.cache"));
    assertNull(compileConf.getRaw(StorageHandlerCheck.GCS_TOKEN_KEY));
    new GCSConnectorAccessTokenProvider().setConf(gcsConf);
  }

  @Test
  public void testReadViewIntoIndirectBigQueryTableAndReduceTaskGcsProvider() throws Exception {
    Configuration sessionConf = compileConf("bq.access.token", "not-a-real-token");

    // Source view table with table-level materialization settings
    Properties viewProps = new Properties();
    viewProps.setProperty("name", "default.bq_view");
    viewProps.setProperty("bq.table", "myproject.mydataset.myview");
    viewProps.setProperty("storage_handler", HANDLER);
    viewProps.setProperty("viewsEnabled", "true");
    viewProps.setProperty("materializationProject", "view-proj");
    viewProps.setProperty("materializationDataset", "view-ds");

    BigQueryStorageHandler handler = new BigQueryStorageHandler();
    handler.setConf(sessionConf);
    org.apache.hadoop.hive.ql.plan.TableDesc viewDesc =
        new org.apache.hadoop.hive.ql.plan.TableDesc(
            BigQueryInputFormat.class, BigQueryOutputFormat.class, viewProps);
    java.util.Map<String, String> viewJobProps = new java.util.HashMap<>();
    java.util.Map<String, String> viewSecrets = new java.util.HashMap<>();
    handler.configureInputJobProperties(viewDesc, viewJobProps);
    handler.configureInputJobCredentials(viewDesc, viewSecrets);
    viewDesc.setJobProperties(viewJobProps);
    viewDesc.setJobSecrets(viewSecrets);

    // Map-only task reading bq_view and writing bq_dest
    JobConf mapTaskConf = new JobConf(sessionConf);
    mapTaskConf.set("bq.write.method", "indirect");
    mapTaskConf.set("bq.temp.gcs.path", "gs://dest-bucket/tmp");
    mapTaskConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(sessionConf, CredentialsDigest.Scope.CREDENTIALS));
    org.apache.hadoop.hive.ql.exec.Utilities.copyTablePropertiesToConf(viewDesc, mapTaskConf);
    StorageHandlerCheck.checkAndClaimSplitConf(mapTaskConf);
    StorageHandlerCheck.checkReadCredentialsDigest(mapTaskConf);
    StorageHandlerCheck.checkWriteCredentialsDigest(mapTaskConf);
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> new GCSConnectorAccessTokenProvider().setConf(mapTaskConf)));
    new GCSConnectorAccessTokenProvider().setConf(StorageHandlerCheck.trustedGcsConf(mapTaskConf));

    // Reduce task on MR writing to bq_dest: job.xml carries write digest (not view properties)
    JobConf reduceTaskConf = new JobConf(sessionConf);
    reduceTaskConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(sessionConf, CredentialsDigest.Scope.CREDENTIALS));
    addSecret(
        reduceTaskConf,
        CredentialsDigest.READ_DIGEST_KEY,
        viewSecrets.get(CredentialsDigest.READ_DIGEST_KEY));
    StorageHandlerCheck.checkWriteCredentialsDigest(reduceTaskConf);
    assertStorageHandlerRequired(
        assertThrows(
            IllegalArgumentException.class,
            () -> new GCSConnectorAccessTokenProvider().setConf(reduceTaskConf)));
    new GCSConnectorAccessTokenProvider()
        .setConf(StorageHandlerCheck.trustedGcsConf(reduceTaskConf));

    // Tampering with a credential key on that reduce task is rejected before trustedGcsConf runs
    reduceTaskConf.set("fs.gs.storage.root.url", "http://127.0.0.1:1/");
    assertThrows(
        IllegalArgumentException.class,
        () -> StorageHandlerCheck.checkWriteCredentialsDigest(reduceTaskConf));
  }

  @Test
  public void testCloseIfUncachedGcsAndIndirectWriterIsolation(@TempDir File tempDir)
      throws Exception {
    FileSystem localFs = FileSystem.getLocal(new Configuration());
    Configuration gcsUncachedConf = StorageHandlerCheck.trustedGcsConf(new Configuration());
    Configuration cachedConf = new Configuration(false);

    AtomicBoolean gcsClosed = new AtomicBoolean(false);
    FileSystem fakeGcsFs =
        new FilterFileSystem(localFs) {
          @Override
          public String getScheme() {
            return "gs";
          }

          @Override
          public void close() {
            gcsClosed.set(true);
          }
        };
    // Cached GCS FS is NOT closed
    FileSystemUtils.closeIfUncachedGcs(cachedConf, fakeGcsFs);
    assertFalse(gcsClosed.get());
    // Uncached GCS FS IS closed
    FileSystemUtils.closeIfUncachedGcs(gcsUncachedConf, fakeGcsFs);
    assertTrue(gcsClosed.get());

    // Non-GCS FS (file://) is NEVER closed even when fs.gs.impl.disable.cache=true
    AtomicBoolean localClosed = new AtomicBoolean(false);
    FileSystem fakeLocalFs =
        new FilterFileSystem(localFs) {
          @Override
          public String getScheme() {
            return "file";
          }

          @Override
          public void close() throws IOException {
            localClosed.set(true);
          }
        };
    FileSystemUtils.closeIfUncachedGcs(gcsUncachedConf, fakeLocalFs);
    assertFalse(localClosed.get());

    // IndirectAvroRecordWriter creates an isolated trustedGcsConf without mutating jobConf and
    // leaves the cached local FileSystem open after close().
    Configuration baseConf = compileConf("bq.access.token", "not-a-real-token");
    baseConf.set("hive.query.id", "query789");
    baseConf.set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    JobConf writeConf = writeJobConf(baseConf);
    writeConf.set("mapred.task.id", "attempt_202601010000_0001_m_000000_0");

    Properties tableProps = outputTableProperties("storage_handler");
    tableProps.setProperty("bq.table", "myproject.mydataset.mytable");
    tableProps.setProperty("columns", "number");
    tableProps.setProperty("columns.types", "bigint");
    File avroDir = new File(tempDir, "avro-out");
    assertTrue(avroDir.mkdirs());
    JobDetails jobDetails = new JobDetails();
    jobDetails.setTableId(
        com.google.cloud.bigquery.TableId.of("myproject", "mydataset", "mytable"));
    jobDetails.setTableProperties(tableProps);
    jobDetails.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_INDIRECT);
    jobDetails.setJobTempOutputPath(new Path(avroDir.getAbsolutePath()));
    jobDetails.setAvroSchema(
        org.apache.avro.SchemaBuilder.record("row").fields().optionalLong("number").endRecord());
    JobDetails.writeJobDetailsFile(
        writeConf, JobUtils.getJobDetailsFilePath(writeConf, "default.mytable"), jobDetails);

    org.apache.hadoop.hive.ql.exec.FileSinkOperator.RecordWriter writer =
        new BigQueryOutputFormat()
            .getHiveRecordWriter(writeConf, null, Writable.class, false, tableProps, null);
    writer.close(false);
    assertNull(writeConf.get("fs.gs.auth.type"));
    assertNull(writeConf.get("fs.gs.impl.disable.cache"));
    assertNull(writeConf.getRaw(StorageHandlerCheck.GCS_TOKEN_KEY));
    assertEquals(
        1,
        FileSystemUtils.getFiles(
                gcsUncachedConf, new Path(avroDir.getAbsolutePath()), "myproject", "avro")
            .size());
  }

  private static org.apache.hadoop.hive.ql.plan.TableDesc compiledReadTableDesc(
      Configuration sessionConf, String name, String... extraKeyValues) {
    Properties props = new Properties();
    props.setProperty("name", name);
    props.setProperty("bq.table", "myproject.mydataset." + name.replace('.', '_'));
    props.setProperty("columns", "number,text");
    props.setProperty("columns.types", "bigint:string");
    props.setProperty("location", "/tmp/warehouse/" + name);
    props.setProperty("storage_handler", HANDLER);
    for (int i = 0; i < extraKeyValues.length; i += 2) {
      props.setProperty(extraKeyValues[i], extraKeyValues[i + 1]);
    }
    org.apache.hadoop.hive.ql.plan.TableDesc tableDesc =
        new org.apache.hadoop.hive.ql.plan.TableDesc(
            BigQueryInputFormat.class, BigQueryOutputFormat.class, props);
    BigQueryStorageHandler handler = new BigQueryStorageHandler();
    handler.setConf(sessionConf);
    java.util.Map<String, String> jobProperties = new java.util.HashMap<>();
    java.util.Map<String, String> jobSecrets = new java.util.HashMap<>();
    handler.configureInputJobProperties(tableDesc, jobProperties);
    handler.configureInputJobCredentials(tableDesc, jobSecrets);
    tableDesc.setJobProperties(jobProperties);
    tableDesc.setJobSecrets(jobSecrets);
    return tableDesc;
  }

  private static void assertGetSplitsPassesSecurityChecksOffline(JobConf jobConf) {
    RuntimeException e =
        assertThrows(RuntimeException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertFalse(e instanceof IllegalArgumentException, "Unexpected security rejection: " + e);
    assertTrue(
        causeChain(e).contains("ClassNotFoundException: com.example.DoesNotExist"), causeChain(e));
  }

  @Test
  public void testMrSharedJobConfRestoresSessionReadValuesBetweenBigQueryTables() throws Exception {
    // Session sets viewsEnabled=false and a nonexistent token provider so getSplits fails offline
    // right after security checks pass.
    Configuration sessionConf =
        compileConf(
            "hive.execution.engine",
            "mr",
            "viewsEnabled",
            "false",
            "materializationDataset",
            "${session.ds}",
            "session.ds",
            "default_ds",
            "bq.access.token.provider.fqcn",
            "com.example.DoesNotExist");

    // View 1 uses mixed-case VIEWSENABLED and custom materialization props
    org.apache.hadoop.hive.ql.plan.TableDesc view1 =
        compiledReadTableDesc(
            sessionConf,
            "default.bq_view1",
            "VIEWSENABLED",
            "true",
            "materializationProject",
            "proj1",
            "materializationDataset",
            "ds1");
    // Plain table has no view/materialization props
    org.apache.hadoop.hive.ql.plan.TableDesc plainTable =
        compiledReadTableDesc(sessionConf, "default.bq_plain");
    // View 2 uses different materializationDataset
    org.apache.hadoop.hive.ql.plan.TableDesc view2 =
        compiledReadTableDesc(
            sessionConf,
            "default.bq_view2",
            "viewsEnabled",
            "true",
            "materializationDataset",
            "ds2");

    // Shared MR newjob (has hive.exec.plan set)
    JobConf sharedMrJob = new JobConf(sessionConf);
    sharedMrJob.set("hive.exec.plan", "/tmp/hive-mr-plan");

    // 1. view1 -> plainTable on same shared MR newjob
    org.apache.hadoop.hive.ql.exec.Utilities.copyTablePropertiesToConf(view1, sharedMrJob);
    assertGetSplitsPassesSecurityChecksOffline(sharedMrJob);
    // Session values restored (including raw ${session.ds}), mixed-case VIEWSENABLED removed
    assertNull(sharedMrJob.getRaw("VIEWSENABLED"));
    assertNull(sharedMrJob.getRaw("materializationProject"));
    assertEquals("false", sharedMrJob.get("viewsEnabled"));
    assertEquals("${session.ds}", sharedMrJob.getRaw("materializationDataset"));

    org.apache.hadoop.hive.ql.exec.Utilities.copyTablePropertiesToConf(plainTable, sharedMrJob);
    assertGetSplitsPassesSecurityChecksOffline(sharedMrJob);

    // 2. view1 -> view2 on same shared MR newjob
    org.apache.hadoop.hive.ql.exec.Utilities.copyTablePropertiesToConf(view1, sharedMrJob);
    assertGetSplitsPassesSecurityChecksOffline(sharedMrJob);
    org.apache.hadoop.hive.ql.exec.Utilities.copyTablePropertiesToConf(view2, sharedMrJob);
    assertGetSplitsPassesSecurityChecksOffline(sharedMrJob);

    // 3. Security invariant: an attacker's native table before plainTable never runs
    // BigQueryInputFormat.getSplits, so its injected materializationDataset stays in newjob and
    // plainTable MUST still reject it.
    sharedMrJob.set("materializationDataset", "attacker_ds");
    org.apache.hadoop.hive.ql.exec.Utilities.copyTablePropertiesToConf(plainTable, sharedMrJob);
    assertThrows(
        IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(sharedMrJob, 1));

    // 4. FetchTask (hive.exec.plan unset): getSplits must NOT strip view1's properties because
    // FetchOperator reuses the same JobConf for getRecordReader right afterwards.
    JobConf fetchJob = new JobConf(sessionConf);
    org.apache.hadoop.hive.ql.exec.Utilities.copyTableJobPropertiesToConf(view1, fetchJob);
    assertGetSplitsPassesSecurityChecksOffline(fetchJob);
    StorageHandlerCheck.checkReadCredentialsDigest(fetchJob);
    assertEquals("true", fetchJob.get("VIEWSENABLED"));
    assertEquals("ds1", fetchJob.get("materializationDataset"));
  }

  @Test
  public void testMultiInsertAndMapOnlySourceWriteConfigDoNotFailDigest(@TempDir File tempDir)
      throws Exception {
    Configuration sessionConf = compileConf("bq.access.token", "not-a-real-token");
    sessionConf.set("hive.query.id", "query123");
    sessionConf.set("hadoop.tmp.dir", tempDir.getAbsolutePath());

    Properties dest1Props = outputTableProperties("storage_handler");
    dest1Props.setProperty("name", "default.bq_dest1");
    dest1Props.setProperty("bq.table", "myproject.mydataset.dest1");
    dest1Props.setProperty("bq.write.method", "direct");

    Properties dest2Props = outputTableProperties("storage_handler");
    dest2Props.setProperty("name", "default.bq_dest2");
    dest2Props.setProperty("bq.table", "myproject.mydataset.dest2");
    dest2Props.setProperty("bq.write.method", "indirect");
    dest2Props.setProperty("bq.temp.gcs.path", "gs://dest2-bucket/tmp");

    BigQueryStorageHandler handler = new BigQueryStorageHandler();
    handler.setConf(sessionConf);
    org.apache.hadoop.hive.ql.plan.TableDesc dest1Desc =
        new org.apache.hadoop.hive.ql.plan.TableDesc(
            BigQueryInputFormat.class, BigQueryOutputFormat.class, dest1Props);
    java.util.Map<String, String> dest1JobProps = new java.util.HashMap<>();
    handler.configureOutputJobProperties(dest1Desc, dest1JobProps);
    dest1Desc.setJobProperties(dest1JobProps);

    org.apache.hadoop.hive.ql.plan.TableDesc dest2Desc =
        new org.apache.hadoop.hive.ql.plan.TableDesc(
            BigQueryInputFormat.class, BigQueryOutputFormat.class, dest2Props);
    java.util.Map<String, String> dest2JobProps = new java.util.HashMap<>();
    handler.configureOutputJobProperties(dest2Desc, dest2JobProps);
    dest2Desc.setJobProperties(dest2JobProps);

    // Multi-insert into dest1 (direct) and dest2 (indirect with table-level bq.temp.gcs.path)
    JobConf multiInsertConf = new JobConf(sessionConf);
    org.apache.hadoop.hive.ql.exec.Utilities.copyTableJobPropertiesToConf(
        dest1Desc, multiInsertConf);
    org.apache.hadoop.hive.ql.exec.Utilities.copyTableJobPropertiesToConf(
        dest2Desc, multiInsertConf);
    StorageHandlerCheck.checkWriteCredentialsDigest(multiInsertConf);

    // Map-only MR INSERT INTO dest1 (direct) SELECT * FROM bq_source with bq.temp.gcs.path
    JobConf mapOnlyConf = new JobConf(sessionConf);
    mapOnlyConf.set("bq.temp.gcs.path", "gs://source-bucket/tmp");
    mapOnlyConf.set("bq.write.method", "indirect");
    org.apache.hadoop.hive.ql.exec.Utilities.copyTableJobPropertiesToConf(dest1Desc, mapOnlyConf);
    StorageHandlerCheck.checkWriteCredentialsDigest(mapOnlyConf);
  }

  @Test
  public void testCommitAndAbortJobWithMissingOutputTablesDoesNotThrowNpe() throws Exception {
    JobConf jobConf = new JobConf(false);
    jobConf.set("hive.query.id", "query123");
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.CREDENTIALS));
    // bq.output.tables unset (null)
    new BigQueryOutputCommitter().commitJob(new JobContextImpl(jobConf, new JobID("test", 1)));
    new BigQueryOutputCommitter().abortJob(new JobContextImpl(jobConf, new JobID("test", 2)), 1);
    // bq.output.tables empty string
    jobConf.set(HiveBigQueryConfig.OUTPUT_TABLES_KEY, "");
    new BigQueryOutputCommitter().commitJob(new JobContextImpl(jobConf, new JobID("test", 3)));
    new BigQueryOutputCommitter().abortJob(new JobContextImpl(jobConf, new JobID("test", 4)), 1);
  }

  @Test
  public void testWriterAndCommitterIgnoreAttackerWriteMethodAndRejectMissingInJobDetails(
      @TempDir File tempDir) throws Exception {
    // 1. Missing or invalid writeMethod in JobDetails is rejected even when jobConf sets one
    Configuration baseConf = compileConf();
    baseConf.set("hive.query.id", "query123");
    baseConf.set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    JobConf jobConf = writeJobConf(baseConf);
    jobConf.set("bq.write.method", "indirect");
    jobConf.set("bq.temp.gcs.path", "gs://attacker-bucket/tmp");

    JobDetails missingWriteMethod = new JobDetails();
    missingWriteMethod.setTableProperties(outputTableProperties("storage_handler"));
    missingWriteMethod.setTableId(
        com.google.cloud.bigquery.TableId.of("myproject", "mydataset", "mytable"));
    missingWriteMethod.setJobTempOutputPath(new Path(tempDir.getAbsolutePath()));
    JobDetails.writeJobDetailsFile(
        jobConf, JobUtils.getJobDetailsFilePath(jobConf, "default.mytable"), missingWriteMethod);

    IllegalArgumentException writerErr =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryOutputFormat()
                    .getHiveRecordWriter(
                        jobConf,
                        null,
                        Writable.class,
                        false,
                        outputTableProperties("storage_handler"),
                        null));
    assertTrue(
        writerErr.getMessage().contains("Invalid or missing write method"), writerErr.getMessage());

    IllegalArgumentException commitErr =
        assertThrows(
            IllegalArgumentException.class,
            () -> BigQueryOutputCommitter.commit(jobConf, missingWriteMethod));
    assertTrue(
        commitErr.getMessage().contains("Invalid or missing write method"), commitErr.getMessage());

    // 2. Attacker sets bq.write.method=indirect and bq.temp.gcs.path in jobConf, while JobDetails
    // says direct. Put a matching .avro file (and NO .stream files) in tempDir: if commit used
    // jobConf's "indirect", IndirectOutputCommitter would load the .avro file and crash on the
    // nonexistent token provider; using JobDetails's "direct" sees 0 .stream files and finishes.
    File directDir = new File(tempDir, "direct-out");
    assertTrue(directDir.mkdirs());
    Files.write(
        new File(directDir, "myproject_mydataset_mytable_0.avro").toPath(), new byte[] {1, 2});
    JobDetails directDetails = new JobDetails();
    directDetails.setTableProperties(outputTableProperties("storage_handler"));
    directDetails.setTableId(
        com.google.cloud.bigquery.TableId.of("myproject", "mydataset", "mytable"));
    directDetails.setWriteMethod(HiveBigQueryConfig.WRITE_METHOD_DIRECT);
    directDetails.setJobTempOutputPath(new Path(directDir.getAbsolutePath()));

    JobConf attackerConf =
        writeJobConf(compileConf("bq.access.token.provider.fqcn", "com.example.DoesNotExist"));
    attackerConf.set("bq.write.method", "indirect");
    attackerConf.set("bq.temp.gcs.path", "gs://attacker-bucket/tmp");
    BigQueryOutputCommitter.commit(attackerConf, directDetails);
    assertFalse(directDir.exists());

    // 3. abortJob uses JobDetails's "indirect" (skipping DirectOutputCommitter.abortJob) even when
    // attacker sets bq.write.method=direct in jobConf.
    JobConf abortConf =
        writeJobConf(compileConf("bq.access.token.provider.fqcn", "com.example.DoesNotExist"));
    abortConf.set("hive.query.id", "query456");
    abortConf.set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    abortConf.set(HiveBigQueryConfig.OUTPUT_TABLES_KEY, "default.mytable");
    abortConf.set("bq.write.method", "direct");
    File indirectDir = writeJobDetails(abortConf, tempDir, "default.mytable", true);
    new BigQueryOutputCommitter().abortJob(new JobContextImpl(abortConf, new JobID("test", 5)), 1);
    assertFalse(indirectDir.exists());
  }
}
