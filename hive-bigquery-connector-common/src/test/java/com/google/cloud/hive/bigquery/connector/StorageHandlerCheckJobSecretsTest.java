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

import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputSplit;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hive.hcatalog.common.HCatConstants;
import org.apache.hive.hcatalog.common.HCatUtil;
import org.apache.hive.hcatalog.mapreduce.HCatalogJobInfoTestFactory;
import org.apache.hive.hcatalog.mapreduce.InputJobInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests the input format checks on Hive 3, which rely on job secrets. */
public class StorageHandlerCheckJobSecretsTest {

  private static final String EXPECTED_MESSAGE =
      "The BigQuery connector's input format and output format can only be used by tables"
          + " created with STORED BY"
          + " 'com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler'. Recreate the table"
          + " with that clause.";

  private static final String CREDENTIALS_CHANGED =
      "The job configuration's credential settings differ from those when the query was"
          + " compiled. Another table in the query may set them as table properties, or the"
          + " HiveServer2 and worker configurations may differ (for example, because the"
          + " settings are in hive.conf.hidden.list). Credential settings in the job"
          + " configuration: [bq.access.token.provider.fqcn]";

  @BeforeEach
  public void useJobSecrets() {
    StorageHandlerCheck.setUsesJobSecretsForTesting(true);
  }

  @AfterEach
  public void restoreDetection() {
    StorageHandlerCheck.setUsesJobSecretsForTesting(null);
  }

  /** Adds the job secrets as Hive 3's Utilities.copyTablePropertiesToConf() does. */
  private static void addJobSecrets(JobConf jobConf, Map<String, String> jobSecrets) {
    for (Map.Entry<String, String> secret : jobSecrets.entrySet()) {
      jobConf
          .getCredentials()
          .addSecretKey(
              new Text(secret.getKey()), secret.getValue().getBytes(StandardCharsets.UTF_8));
    }
  }

  /** The job configuration of a native table that copies everything a connector table has. */
  private static JobConf forgedJobConf() {
    JobConf compileTimeConf = new JobConf(false);
    compileTimeConf.set("fs.gs.auth.type", "APPLICATION_DEFAULT");
    JobConf jobConf = new JobConf(compileTimeConf);
    jobConf.set("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    jobConf.set(
        CredentialsDigest.READ_DIGEST_KEY,
        CredentialsDigest.compute(compileTimeConf, CredentialsDigest.Scope.READ));
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(compileTimeConf, CredentialsDigest.Scope.WRITE));
    jobConf.set("bq.connector.split.claim", "true");
    return jobConf;
  }

  @Test
  public void testGetSplitsRequiresClaimSecret() {
    // Job properties and table properties (including " storage_handler", which Hadoop trims into
    // storage_handler) don't count: only the job secrets do.
    JobConf jobConf = forgedJobConf();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertEquals(EXPECTED_MESSAGE, e.getMessage());
  }

  @Test
  public void testGetSplitsRequiresDigestSecret() {
    JobConf jobConf = forgedJobConf();
    jobConf
        .getCredentials()
        .addSecretKey(
            new Text("bq.connector.split.claim"), "true".getBytes(StandardCharsets.UTF_8));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertEquals(EXPECTED_MESSAGE, e.getMessage());
  }

  @Test
  public void testGetSplitsConsumesClaim() {
    JobConf compileTimeConf = new JobConf(false);
    // Makes building the BigQuery client fail right away, after the checks, without network calls
    compileTimeConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    JobConf jobConf = new JobConf(compileTimeConf);
    addJobSecrets(jobConf, StorageHandlerCheck.createReadJobSecrets(compileTimeConf));
    BigQueryInputFormat inputFormat = new BigQueryInputFormat();
    RuntimeException e =
        assertThrows(RuntimeException.class, () -> inputFormat.getSplits(jobConf, 1));
    assertEquals(false, e.getMessage().contains("STORED BY"), e.getMessage());
    // The next table that shares this job configuration must bring its own claim
    assertNull(jobConf.getCredentials().getSecretKey(new Text("bq.connector.split.claim")));
    IllegalArgumentException next =
        assertThrows(IllegalArgumentException.class, () -> inputFormat.getSplits(jobConf, 1));
    assertEquals(EXPECTED_MESSAGE, next.getMessage());
  }

  @Test
  public void testGetSplitsRejectsChangedCredentials() {
    JobConf compileTimeConf = new JobConf(false);
    JobConf jobConf = new JobConf(compileTimeConf);
    addJobSecrets(jobConf, StorageHandlerCheck.createReadJobSecrets(compileTimeConf));
    // Set by another table's properties
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertEquals(CREDENTIALS_CHANGED, e.getMessage());
  }

  @Test
  public void testGetRecordReaderUsesDigestSecret() {
    JobConf compileTimeConf = new JobConf(false);
    JobConf jobConf = new JobConf(compileTimeConf);
    addJobSecrets(jobConf, StorageHandlerCheck.createReadJobSecrets(compileTimeConf));
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    // A digest in the job properties that matches doesn't count
    jobConf.set(
        CredentialsDigest.READ_DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.READ));
    jobConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(jobConf, CredentialsDigest.Scope.WRITE));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryInputFormat().getRecordReader(new BigQueryInputSplit(), jobConf, null));
    assertEquals(CREDENTIALS_CHANGED, e.getMessage());
  }

  @Test
  public void testGetRecordReaderRequiresDigestSecret() {
    JobConf jobConf = forgedJobConf();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryInputFormat().getRecordReader(new BigQueryInputSplit(), jobConf, null));
    assertEquals(EXPECTED_MESSAGE, e.getMessage());
  }

  /**
   * Hadoop loads these local files into the job's credentials, so they could add job secrets that
   * the storage handler didn't record.
   */
  @Test
  public void testGetSplitsRejectsCredentialsFiles() {
    for (String key :
        new String[] {"mapreduce.job.credentials.json", "mapreduce.job.credentials.binary"}) {
      JobConf compileTimeConf = new JobConf(false);
      JobConf jobConf = new JobConf(compileTimeConf);
      addJobSecrets(jobConf, StorageHandlerCheck.createReadJobSecrets(compileTimeConf));
      jobConf.set(key, "/tmp/planted-secrets");
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () -> new BigQueryInputFormat().getSplits(jobConf, 1),
              key);
      assertEquals(StorageHandlerCheck.CREDENTIALS_FILES_ERROR, e.getMessage(), key);
    }
  }

  @Test
  public void testAssertNoCredentialsFilesAcceptsMatchingHadoopTokenFileLocation() {
    JobConf jobConf = new JobConf(false);
    jobConf.set("mapreduce.job.credentials.binary", "/tmp/launcher-tokens");
    StorageHandlerCheck.assertNoCredentialsFiles(jobConf, "/tmp/launcher-tokens");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> StorageHandlerCheck.assertNoCredentialsFiles(jobConf, "/tmp/other-tokens"));
    assertEquals(StorageHandlerCheck.CREDENTIALS_FILES_ERROR, e.getMessage());
    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> StorageHandlerCheck.assertNoCredentialsFiles(jobConf, null));
    assertEquals(StorageHandlerCheck.CREDENTIALS_FILES_ERROR, e.getMessage());
    // json is always rejected even when binary matches
    jobConf.set("mapreduce.job.credentials.json", "/tmp/planted.json");
    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> StorageHandlerCheck.assertNoCredentialsFiles(jobConf, "/tmp/launcher-tokens"));
    assertEquals(StorageHandlerCheck.CREDENTIALS_FILES_ERROR, e.getMessage());
  }

  /**
   * On MapReduce, Hive's ExecDriver sets mapreduce.job.credentials.binary to the launcher's
   * HADOOP_TOKEN_FILE_LOCATION, which differs from the YARN task container's own
   * HADOOP_TOKEN_FILE_LOCATION. Tasks only read splits computed by getSplits (which already checked
   * the credentials files), so getRecordReader must not reject this.
   */
  @Test
  public void testGetRecordReaderAllowsCredentialsBinaryFromLauncher() {
    JobConf compileTimeConf = new JobConf(false);
    JobConf jobConf = new JobConf(compileTimeConf);
    addJobSecrets(jobConf, StorageHandlerCheck.createReadJobSecrets(compileTimeConf));
    jobConf.set("mapreduce.job.credentials.binary", "/tmp/launcher-tokens");
    StorageHandlerCheck.checkReadCredentialsDigest(jobConf);
    // Also verify BigQueryInputFormat.getRecordReader advances past the digest check (failing later
    // on the dummy split/schema rather than with CREDENTIALS_FILES_ERROR).
    RuntimeException e =
        assertThrows(
            RuntimeException.class,
            () ->
                new BigQueryInputFormat().getRecordReader(new BigQueryInputSplit(), jobConf, null));
    assertEquals(
        false, StorageHandlerCheck.CREDENTIALS_FILES_ERROR.equals(e.getMessage()), e.getMessage());
  }

  /**
   * Stands in for a deserialization gadget smuggled inside InputJobInfo's compressed partitions
   * list (which InputJobInfo.readObject reads through an unfiltered nested ObjectInputStream).
   */
  static class NestedPartitionGadget implements Serializable {
    private static final long serialVersionUID = 1L;
    static volatile boolean deserialized = false;

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
      in.defaultReadObject();
      deserialized = true;
    }
  }

  /**
   * Another table in the same MR or Tez job can copy mapreduce.lib.hcat.job.info into the job
   * configuration without changing covered credential settings. BigQueryInputFormat must never
   * deserialize InputJobInfo from the job configuration.
   */
  @Test
  public void testInputFormatNeverDeserializesHCatalogInputJobInfo() throws Exception {
    NestedPartitionGadget.deserialized = false;
    InputJobInfo maliciousInfo =
        HCatalogJobInfoTestFactory.createInputJobInfoWithPartitionElement(
            new NestedPartitionGadget());
    String payload = HCatUtil.serialize(maliciousInfo);

    JobConf compileTimeConf = new JobConf(false);
    // Makes BigQuery client creation fail fast without network calls once checks pass
    compileTimeConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    JobConf jobConf = new JobConf(compileTimeConf);
    addJobSecrets(jobConf, StorageHandlerCheck.createReadJobSecrets(compileTimeConf));
    jobConf.set(HCatConstants.HCAT_KEY_JOB_INFO, payload);

    BigQueryInputFormat inputFormat = new BigQueryInputFormat();
    assertThrows(RuntimeException.class, () -> inputFormat.getSplits(jobConf, 1));
    assertFalse(
        NestedPartitionGadget.deserialized,
        "getSplits must not deserialize mapreduce.lib.hcat.job.info");

    assertThrows(
        RuntimeException.class,
        () -> inputFormat.getRecordReader(new BigQueryInputSplit(), jobConf, null));
    assertFalse(
        NestedPartitionGadget.deserialized,
        "getRecordReader must not deserialize mapreduce.lib.hcat.job.info");
  }

  /**
   * On MapReduce, BigQueryInputSplit must not call Utilities.getMapWork(jobConf), which
   * Kryo-deserializes hive.exec.plan from the shared JobConf (where another table could inject it).
   */
  @Test
  public void testCreateSplitsOnMrDoesNotDeserializeExecPlan(@TempDir Path tempDir)
      throws Exception {
    Path bogusPlan = tempDir.resolve("map.xml");
    Files.write(bogusPlan, "not-a-valid-kryo-plan".getBytes(StandardCharsets.UTF_8));

    JobConf jobConf = new JobConf(false);
    jobConf.set("fs.defaultFS", "file:///");
    jobConf.set("bq.access.token", "fake-test-token");
    jobConf.set("columns", "number,text");
    jobConf.set("hive.execution.engine", "mr");
    jobConf.set("has.map.work", "true");
    jobConf.set("hive.exec.plan", tempDir.toUri().toString());
    jobConf.set("mapreduce.input.fileinputformat.inputdir", "/tmp/table_dir");
    // Leave bq.table unset so createSplitsFromBigQueryReadStreams fails offline on
    // opts.getTableId() right after column selection, without making any network call.
    Throwable thrown =
        assertThrows(
            Throwable.class,
            () -> BigQueryInputSplit.createSplitsFromBigQueryReadStreams(jobConf, 1));
    for (Throwable t = thrown; t != null; t = t.getCause()) {
      for (StackTraceElement frame : t.getStackTrace()) {
        assertFalse(
            frame.getMethodName().equals("getMapWork")
                || frame.getMethodName().equals("getMRColumnProjections"),
            "BigQueryInputSplit must not call Utilities.getMapWork, stack had: " + frame);
      }
    }
    assertEquals(NullPointerException.class, thrown.getClass(), "Expected NPE on unset bq.table");
  }

  @Test
  public void testCheckAndClaimSplitConfUsesAndConsumesSplitDigestSecret() {
    JobConf compileTimeConf = new JobConf(false);
    java.util.Map<String, String> hiveSiteOverrides = new java.util.HashMap<>();
    hiveSiteOverrides.put("fs.gs.block.size", "134217728");
    Map<String, String> secrets =
        StorageHandlerCheck.createReadJobSecrets(compileTimeConf, null, hiveSiteOverrides);
    assertEquals(4, secrets.size());

    // Split conf gets the hive-site overrides -> matches SPLIT_DIGEST_KEY and consumes it
    JobConf splitConf = new JobConf(compileTimeConf);
    splitConf.set("fs.gs.block.size", "134217728");
    addJobSecrets(splitConf, secrets);
    StorageHandlerCheck.checkAndClaimSplitConf(splitConf);
    assertNull(
        splitConf.getCredentials().getSecretKey(new Text(CredentialsDigest.SPLIT_CLAIM_KEY)));
    assertNull(
        splitConf.getCredentials().getSecretKey(new Text(CredentialsDigest.SPLIT_DIGEST_KEY)));

    // Tampered split conf still fails even with SPLIT_DIGEST_KEY
    JobConf tamperedSplitConf = new JobConf(compileTimeConf);
    tamperedSplitConf.set("fs.gs.block.size", "999");
    addJobSecrets(tamperedSplitConf, secrets);
    assertThrows(
        IllegalArgumentException.class,
        () -> StorageHandlerCheck.checkAndClaimSplitConf(tamperedSplitConf));

    // Task conf has NO hive-site overrides -> matches READ_DIGEST_KEY
    JobConf taskConf = new JobConf(compileTimeConf);
    addJobSecrets(taskConf, secrets);
    StorageHandlerCheck.checkReadCredentialsDigest(taskConf);
  }

  @Test
  public void testCreateReadJobSecretsAlwaysRecordsSplitDigestWhenOverridesNonEmpty() {
    // Even when splitConfOverrides only contains non-covered keys (so splitDigest == taskDigest),
    // SPLIT_DIGEST_KEY must still be recorded so a multi-HCatLoader job overwrites any stale
    // SPLIT_DIGEST_KEY left in shared Credentials by an earlier loader.
    JobConf compileTimeConf = new JobConf(false);
    Map<String, String> nonCoveredOverrides = new java.util.HashMap<>();
    nonCoveredOverrides.put("hive.metastore.uris", "thrift://metastore:9083");
    Map<String, String> secrets =
        StorageHandlerCheck.createReadJobSecrets(compileTimeConf, null, nonCoveredOverrides);
    assertEquals(
        secrets.get(CredentialsDigest.READ_DIGEST_KEY),
        secrets.get(CredentialsDigest.SPLIT_DIGEST_KEY));
  }

  @Test
  public void testMrMultiTableViewThenTableRestoresSessionReadValues() {
    // Session conf for an MR map work with viewsEnabled=false.
    JobConf sessionConf = new JobConf(false);
    sessionConf.set("hive.execution.engine", "mr");
    sessionConf.set("hive.exec.plan", "/tmp/fake-plan");
    // Fail fast offline when BigQuery client builds, after checkAndClaimSplitConf succeeds.
    sessionConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    sessionConf.set("viewsEnabled", "false");

    // Table 1: a BigQuery view with table-level view/materialization properties (including
    // mixed/upper-case variant).
    java.util.Properties viewProps = new java.util.Properties();
    viewProps.setProperty("viewsEnabled", "true");
    viewProps.setProperty("VIEWSENABLED", "true");
    viewProps.setProperty("materializationDataset", "view_ds");
    Map<String, String> viewJobProps = new java.util.HashMap<>();
    CredentialsDigest.pinReadTableProperties(viewProps, viewJobProps);
    Map<String, String> viewSecrets =
        StorageHandlerCheck.createReadJobSecrets(sessionConf, viewProps);

    // Table 2: a regular BigQuery table with no view properties.
    java.util.Properties tableProps = new java.util.Properties();
    Map<String, String> tableSecrets =
        StorageHandlerCheck.createReadJobSecrets(sessionConf, tableProps);

    // HiveInputFormat.getSplits reuses one JobConf (newjob) across both tables.
    JobConf sharedNewJob = new JobConf(sessionConf);
    for (Map.Entry<String, String> e : viewJobProps.entrySet()) {
      sharedNewJob.set(e.getKey(), e.getValue());
    }
    addJobSecrets(sharedNewJob, viewSecrets);
    BigQueryInputFormat inputFormat = new BigQueryInputFormat();
    assertThrows(RuntimeException.class, () -> inputFormat.getSplits(sharedNewJob, 1));

    // After Table 1's getSplits returns, Table 1's view properties must have been restored back
    // to the HS2 session values so Table 2's checkAndClaimSplitConf succeeds.
    assertEquals("false", sharedNewJob.get("viewsEnabled"));
    assertNull(sharedNewJob.get("VIEWSENABLED"));
    assertNull(sharedNewJob.get("materializationDataset"));
    assertNull(
        sharedNewJob
            .getCredentials()
            .getSecretKey(new Text(CredentialsDigest.READ_SESSION_VALUES_KEY)));

    addJobSecrets(sharedNewJob, tableSecrets);
    StorageHandlerCheck.checkAndClaimSplitConf(sharedNewJob);
  }

  @Test
  public void testMrMultiTableView1ThenView2WithFewerKeysRestoresSessionValues() {
    JobConf sessionConf = new JobConf(false);
    sessionConf.set("hive.execution.engine", "mr");
    sessionConf.set("hive.exec.plan", "/tmp/fake-plan");
    sessionConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");

    java.util.Properties view1Props = new java.util.Properties();
    view1Props.setProperty("viewsEnabled", "true");
    view1Props.setProperty("materializationProject", "proj1");
    view1Props.setProperty("materializationDataset", "ds1");
    Map<String, String> view1JobProps = new java.util.HashMap<>();
    CredentialsDigest.pinReadTableProperties(view1Props, view1JobProps);
    Map<String, String> view1Secrets =
        StorageHandlerCheck.createReadJobSecrets(sessionConf, view1Props);

    java.util.Properties view2Props = new java.util.Properties();
    view2Props.setProperty("viewsEnabled", "true");
    Map<String, String> view2JobProps = new java.util.HashMap<>();
    CredentialsDigest.pinReadTableProperties(view2Props, view2JobProps);
    Map<String, String> view2Secrets =
        StorageHandlerCheck.createReadJobSecrets(sessionConf, view2Props);

    JobConf sharedNewJob = new JobConf(sessionConf);
    view1JobProps.forEach(sharedNewJob::set);
    addJobSecrets(sharedNewJob, view1Secrets);
    BigQueryInputFormat inputFormat = new BigQueryInputFormat();
    assertThrows(RuntimeException.class, () -> inputFormat.getSplits(sharedNewJob, 1));

    // View 1's materializationProject/materializationDataset must be cleared before View 2 runs
    assertNull(sharedNewJob.get("materializationProject"));
    assertNull(sharedNewJob.get("materializationDataset"));
    assertNull(sharedNewJob.get("viewsEnabled"));

    view2JobProps.forEach(sharedNewJob::set);
    addJobSecrets(sharedNewJob, view2Secrets);
    StorageHandlerCheck.checkAndClaimSplitConf(sharedNewJob);
  }

  @Test
  public void testFetchTaskDoesNotMutateJobConfDuringGetSplits() {
    // FetchOperator has no hive.exec.plan (isMrJob == false) and reuses the same JobConf for
    // getRecordReader after getSplits.
    JobConf sessionConf = new JobConf(false);
    sessionConf.set("hive.execution.engine", "mr");
    sessionConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    sessionConf.set("viewsEnabled", "false");

    java.util.Properties viewProps = new java.util.Properties();
    viewProps.setProperty("viewsEnabled", "true");
    viewProps.setProperty("materializationDataset", "view_ds");
    Map<String, String> viewJobProps = new java.util.HashMap<>();
    CredentialsDigest.pinReadTableProperties(viewProps, viewJobProps);
    Map<String, String> viewSecrets =
        StorageHandlerCheck.createReadJobSecrets(sessionConf, viewProps);

    JobConf fetchJobConf = new JobConf(sessionConf);
    viewJobProps.forEach(fetchJobConf::set);
    addJobSecrets(fetchJobConf, viewSecrets);

    assertThrows(
        RuntimeException.class, () -> new BigQueryInputFormat().getSplits(fetchJobConf, 1));
    // Fetch JobConf must retain the view's properties so getRecordReader still verifies!
    assertEquals("true", fetchJobConf.get("viewsEnabled"));
    assertEquals("view_ds", fetchJobConf.get("materializationDataset"));
    StorageHandlerCheck.checkReadCredentialsDigest(fetchJobConf);
  }

  @Test
  public void testNativeTableBeforeBigQueryTableStillFailsOnMr() {
    JobConf sessionConf = new JobConf(false);
    sessionConf.set("hive.execution.engine", "mr");
    sessionConf.set("hive.exec.plan", "/tmp/fake-plan");
    Map<String, String> bqSecrets = StorageHandlerCheck.createReadJobSecrets(sessionConf, null);

    // An attacker native table ran before the BigQuery table (it never invokes
    // BigQueryInputFormat.getSplits, so its leaked properties remain on sharedNewJob).
    JobConf sharedNewJob = new JobConf(sessionConf);
    sharedNewJob.set("viewsEnabled", "true");
    sharedNewJob.set("materializationDataset", "attacker_ds");
    addJobSecrets(sharedNewJob, bqSecrets);

    assertThrows(
        IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(sharedNewJob, 1));
  }
}
