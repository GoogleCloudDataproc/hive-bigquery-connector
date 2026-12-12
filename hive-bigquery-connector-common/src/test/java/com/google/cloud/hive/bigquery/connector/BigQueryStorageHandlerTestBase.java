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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputCommitter;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import java.io.FileNotFoundException;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.JobContextImpl;
import org.apache.hadoop.mapreduce.JobID;
import org.junit.jupiter.api.Test;

public abstract class BigQueryStorageHandlerTestBase {

  private static final String SECRET_VALUE = "fake-test-token-value";

  /** Returns the Hive-version-specific storage handler. */
  protected abstract BigQueryStorageHandlerBase createStorageHandler();

  private BigQueryStorageHandlerBase createConfiguredStorageHandler() {
    BigQueryStorageHandlerBase storageHandler = createStorageHandler();
    storageHandler.setConf(new Configuration());
    return storageHandler;
  }

  private static TableDesc createTableDesc(String... extraProperties) {
    Properties properties = new Properties();
    properties.setProperty("name", "default.mytable");
    properties.setProperty("bq.table", "myproject.mydataset.mytable");
    properties.setProperty("columns", "number,text");
    properties.setProperty("columns.types", "bigint:string");
    for (int i = 0; i < extraProperties.length; i += 2) {
      properties.setProperty(extraProperties[i], extraProperties[i + 1]);
    }
    return new TableDesc(BigQueryInputFormat.class, BigQueryOutputFormat.class, properties);
  }

  /**
   * Whether this version of Hive allows ALTER TABLE on non-native tables, in which case the error
   * suggests ALTER TABLE statements to fix the table.
   */
  protected boolean hiveAllowsAlterTable() {
    return true;
  }

  private void assertMessageHasKeysButNotValue(
      Throwable exception, String keyList, String unsetKeyList) {
    String message = exception.getMessage();
    assertThat(message)
        .startsWith(
            "BigQuery table default.mytable has table or SerDe properties that are not allowed for"
                + " security reasons: "
                + keyList
                + ".");
    if (hiveAllowsAlterTable()) {
      assertThat(message)
          .contains("ALTER TABLE default.mytable UNSET TBLPROPERTIES " + unsetKeyList + ".");
    } else {
      assertThat(message).doesNotContain("ALTER TABLE default.mytable");
      assertThat(message)
          .contains("This version of Hive doesn't allow ALTER TABLE on BigQuery tables");
    }
    assertThat(message).doesNotContain(SECRET_VALUE);
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsAccessToken() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc = createTableDesc("bq.access.token", SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureInputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(exception, "[bq.access.token]", "('bq.access.token')");
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsHCatalogJobInfo() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc =
        createTableDesc(
            "mapreduce.lib.hcat.job.info",
            SECRET_VALUE,
            "bq.impersonation.service.account.for.user.bob",
            SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureInputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(
        exception,
        "[bq.impersonation.service.account.for.user.bob, mapreduce.lib.hcat.job.info]",
        "('bq.impersonation.service.account.for.user.bob', 'mapreduce.lib.hcat.job.info')");
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsMixedCaseKey() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc = createTableDesc("BQ.Access.Token", SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureInputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(exception, "[BQ.Access.Token]", "('BQ.Access.Token')");
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsKeyWithLeadingSpace() {
    // Hadoop's Configuration.set() trims property names, so this would land as a real key
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc = createTableDesc(" mapreduce.lib.hcat.job.info", SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureInputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(
        exception, "[ mapreduce.lib.hcat.job.info]", "(<the keys listed above>)");
  }

  @Test
  public void testConfigureInputJobPropertiesAllowsRegularProperties() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc =
        createTableDesc(
            "bq.time.partition.field", "ts", "bq.clustered.fields", "text", "comment", "hello");
    Map<String, String> jobProperties = new HashMap<>();
    storageHandler.configureInputJobProperties(tableDesc, jobProperties);
    assertThat(jobProperties).isEmpty();
  }

  @Test
  public void testConfigureOutputJobPropertiesRecordsStorageHandlerForHCatalog() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    // Takes the early-return path used when HCatalog configures the output committer
    storageHandler.getConf().set("mapreduce.lib.hcatoutput.id", "123");
    Map<String, String> jobProperties = new HashMap<>();
    TableDesc tableDesc = createTableDesc();
    storageHandler.configureOutputJobProperties(tableDesc, jobProperties);
    assertThat(jobProperties)
        .containsExactly(
            "storage_handler",
            "com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler",
            CredentialsDigest.DIGEST_KEY,
            CredentialsDigest.compute(storageHandler.getConf(), CredentialsDigest.Scope.WRITE));
  }

  @Test
  public void testConfigureOutputJobPropertiesRejectsWriteMethodAndStagingProperties() {
    for (String[] entry :
        new String[][] {
          {"bq.temp.gcs.path", "gs://attacker-bucket/tmp"},
          {"bq.write.method", "indirect"},
          {"bq.write.at.least.once", "true"}
        }) {
      BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
      TableDesc tableDesc = createTableDesc(entry[0], entry[1]);
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () -> storageHandler.configureOutputJobProperties(tableDesc, new HashMap<>()),
              entry[0]);
      assertMessageHasKeysButNotValue(exception, "[" + entry[0] + "]", "('" + entry[0] + "')");
    }
  }

  @Test
  public void testConfigureOutputJobPropertiesRejectsCredentialsKey() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc = createTableDesc("bq.credentials.key", SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureOutputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(exception, "[bq.credentials.key]", "('bq.credentials.key')");
  }

  @Test
  public void testConfigureOutputJobPropertiesRejectsHCatalogOutputInfo() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc = createTableDesc("mapreduce.lib.hcatoutput.info", SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureOutputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(
        exception, "[mapreduce.lib.hcatoutput.info]", "('mapreduce.lib.hcatoutput.info')");
  }

  @Test
  public void testConfigureOutputJobPropertiesMultiInsertSharedWriteDigest() {
    // Two BigQuery output tables in one MR multi-insert share one HS2 session configuration and
    // must produce identical Scope.WRITE digests without pinning write keys from table properties.
    Configuration sessionConf = new Configuration(false);
    sessionConf.set("mapreduce.lib.hcatoutput.id", "123");
    sessionConf.set("bq.write.method", "indirect");
    sessionConf.set("bq.temp.gcs.path", "gs://session-bucket/tmp");
    sessionConf.set("bq.write.at.least.once", "true");

    BigQueryStorageHandlerBase handler1 = createStorageHandler();
    handler1.setConf(new Configuration(sessionConf));
    Map<String, String> jobProps1 = new HashMap<>();
    handler1.configureOutputJobProperties(createTableDesc("name", "default.bq_dest_1"), jobProps1);

    BigQueryStorageHandlerBase handler2 = createStorageHandler();
    handler2.setConf(new Configuration(sessionConf));
    Map<String, String> jobProps2 = new HashMap<>();
    handler2.configureOutputJobProperties(createTableDesc("name", "default.bq_dest_2"), jobProps2);

    String expectedDigest = CredentialsDigest.compute(sessionConf, CredentialsDigest.Scope.WRITE);
    assertThat(jobProps1)
        .containsExactly(
            "storage_handler",
            StorageHandlerCheck.STORAGE_HANDLER_CLASS,
            CredentialsDigest.DIGEST_KEY,
            expectedDigest);
    assertThat(jobProps2).containsExactlyEntriesIn(jobProps1);

    JobConf sharedMrJobConf = new JobConf(sessionConf);
    jobProps1.forEach(sharedMrJobConf::set);
    jobProps2.forEach(sharedMrJobConf::set);
    StorageHandlerCheck.checkWriteCredentialsDigest(sharedMrJobConf);
  }

  @Test
  public void testConfigureJobConfSkipsInputTableEvenWhenOutputFlagSet() {
    BigQueryStorageHandlerBase storageHandler = createStorageHandler();
    Configuration sessionConf = new Configuration(false);
    sessionConf.set("hive.execution.engine", "mr");
    // Even if a prior session property set THIS_IS_AN_OUTPUT_JOB, input tables must never attach
    // BigQueryOutputCommitter or register themselves in bq.output.tables.
    sessionConf.set(HiveBigQueryConfig.THIS_IS_AN_OUTPUT_JOB, "true");
    storageHandler.setConf(sessionConf);

    TableDesc inputTable = createTableDesc();
    Map<String, String> inputJobProps = new HashMap<>();
    storageHandler.configureInputJobProperties(inputTable, inputJobProps);
    inputTable.setJobProperties(inputJobProps);

    JobConf jobConf = new JobConf(false);
    storageHandler.configureJobConf(inputTable, jobConf);
    assertThat(jobConf.get(HiveBigQueryConfig.HADOOP_COMMITTER_CLASS_KEY)).isNull();
    assertThat(storageHandler.getConf().get(HiveBigQueryConfig.OUTPUT_TABLES_KEY)).isNull();

    // Also a no-op when TableDesc has no jobProperties.
    TableDesc bareTable = createTableDesc();
    storageHandler.configureJobConf(bareTable, jobConf);
    assertThat(jobConf.get(HiveBigQueryConfig.HADOOP_COMMITTER_CLASS_KEY)).isNull();
    assertThat(storageHandler.getConf().get(HiveBigQueryConfig.OUTPUT_TABLES_KEY)).isNull();
  }

  @Test
  public void testConfigureJobConfConfiguresCommitterForBigQueryOutputTable() {
    BigQueryStorageHandlerBase storageHandler = createStorageHandler();
    Configuration sessionConf = new Configuration(false);
    sessionConf.set("hive.execution.engine", "mr");
    // Notice THIS_IS_AN_OUTPUT_JOB is NOT set: DIGEST_KEY in tableDesc.getJobProperties() gates it.
    storageHandler.setConf(sessionConf);

    TableDesc outputTable = createTableDesc();
    Map<String, String> outputJobProps = new HashMap<>();
    outputJobProps.put(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(sessionConf, CredentialsDigest.Scope.WRITE));
    outputTable.setJobProperties(outputJobProps);

    JobConf jobConf = new JobConf(false);
    storageHandler.configureJobConf(outputTable, jobConf);
    assertThat(jobConf.get(HiveBigQueryConfig.HADOOP_COMMITTER_CLASS_KEY))
        .isEqualTo(BigQueryOutputCommitter.class.getName());
    assertThat(storageHandler.getConf().get(HiveBigQueryConfig.OUTPUT_TABLES_KEY))
        .isEqualTo("default.mytable");
  }

  @Test
  public void testHCatalogOutputCommitterConfigureSetsDigestForFailClosedCommit() {
    // Simulates HCatalog's two-pass configureOutputStorageHandler when configuring the committer
    // (HCAT_OUTPUT_ID_HASH set, HCAT_OUTPUT_SCHEMA null): configureOutputJobProperties must still
    // record DIGEST_KEY in jobProperties before returning early so fail-closed commitJob passes
    // digest verification once HCatalog copies jobProperties into conf.
    BigQueryStorageHandlerBase storageHandler = createStorageHandler();
    JobConf hcatConf = new JobConf(false);
    hcatConf.set("fs.defaultFS", "file:///");
    hcatConf.set("hadoop.tmp.dir", "/tmp");
    hcatConf.set("hive.query.id", "q_hcat_commit");
    hcatConf.set("mapreduce.lib.hcatoutput.id", "123");
    storageHandler.setConf(hcatConf);

    TableDesc tableDesc = createTableDesc();
    Map<String, String> jobProperties = new HashMap<>();
    storageHandler.configureOutputJobProperties(tableDesc, jobProperties);
    jobProperties.forEach(hcatConf::set);

    // Must not fail with IllegalArgumentException (missing/mismatched digest); advances to reading
    // job-details.json for default.mytable (which doesn't exist in this unit test).
    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                new BigQueryOutputCommitter().commitJob(new JobContextImpl(hcatConf, new JobID())));
    assertThat(e.getMessage()).contains("default.mytable");
  }
}
