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
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import com.google.common.collect.ImmutableMap;
import java.io.File;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.mapred.JobConf;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class BigQueryStorageHandlerTest {

  private static final String SECRET = "super-secret-value";

  private static BigQueryStorageHandler createHandler() {
    BigQueryStorageHandler handler = new BigQueryStorageHandler();
    handler.setConf(new Configuration());
    return handler;
  }

  private static TableDesc createTableDesc(String... extraKeys) {
    Properties properties = new Properties();
    properties.setProperty("name", "default.mytable");
    properties.setProperty("columns", "a,b");
    properties.setProperty("bq.table", "myproject.mydataset.mytable");
    for (String key : extraKeys) {
      properties.setProperty(key, SECRET);
    }
    return new TableDesc(BigQueryInputFormat.class, BigQueryOutputFormat.class, properties);
  }

  private static void assertRejected(Throwable e, String... keys) {
    String message = e.getMessage();
    assertTrue(message.startsWith("BigQuery table default.mytable has table or SerDe properties"));
    for (String key : keys) {
      assertTrue(message.contains(key), message);
    }
    assertFalse(message.contains(SECRET), message);
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsAccessToken() {
    Map<String, String> jobProperties = new HashMap<>();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createHandler()
                    .configureInputJobProperties(
                        createTableDesc("bq.access.token"), jobProperties));
    assertRejected(e, "'bq.access.token'");
    assertTrue(jobProperties.isEmpty());
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsHCatalogJobInfo() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createHandler()
                    .configureInputJobProperties(
                        createTableDesc("mapreduce.lib.hcat.job.info", "bq.credentials.key"),
                        new HashMap<>()));
    assertRejected(e, "[bq.credentials.key, mapreduce.lib.hcat.job.info]");
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsWhitespacePaddedKey() {
    // Hadoop's Configuration.set() trims names, so " bq.access.token" would become
    // "bq.access.token" once Hive copies the table properties into the job configuration.
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createHandler()
                    .configureInputJobProperties(
                        createTableDesc(" bq.access.token"), new HashMap<>()));
    assertRejected(e, "[ bq.access.token]");
  }

  @Test
  public void testConfigureInputJobCredentialsRecordsClaimAndDigests() {
    BigQueryStorageHandler handler = createHandler();
    handler.getConf().set("bq.impersonation.service.account", "sa@example.iam.gserviceaccount.com");
    TableDesc tableDesc = createTableDesc("comment");
    tableDesc.getProperties().setProperty("viewsEnabled", "true");
    tableDesc.getProperties().setProperty("materializationDataset", "my_ds");
    Map<String, String> jobProperties = new HashMap<>();
    Map<String, String> secrets = new HashMap<>();
    handler.configureInputJobProperties(tableDesc, jobProperties);
    handler.configureInputJobCredentials(tableDesc, secrets);
    assertEquals(
        ImmutableMap.of("viewsEnabled", "true", "materializationDataset", "my_ds"), jobProperties);
    assertEquals(
        ImmutableMap.of(
            "bq.connector.split.claim",
            "true",
            "bq.connector.credentials.digest",
            CredentialsDigest.compute(handler.getConf(), CredentialsDigest.Scope.CREDENTIALS),
            "bq.connector.read.digest",
            CredentialsDigest.compute(
                handler.getConf(), tableDesc.getProperties(), CredentialsDigest.Scope.READ),
            "bq.connector.read.session.values",
            CredentialsDigest.encodeReadSessionValues(handler.getConf())),
        secrets);
  }

  @Test
  public void testSetConfDoesNotChangeTheConfiguration() {
    // setConf often gets HiveServer2's session configuration, so the GCS connector settings must
    // only go to job configurations.
    Configuration conf = new Configuration(false);
    BigQueryStorageHandler handler = new BigQueryStorageHandler();
    handler.setConf(conf);
    assertEquals(0, conf.size());
    JobConf jobConf = new JobConf(false);
    conf.set("hive.execution.engine", "tez");
    handler.configureJobConf(createTableDesc(), jobConf);
    assertEquals(
        "com.google.cloud.hive.bigquery.connector.GCSConnectorAccessTokenProvider",
        jobConf.get("fs.gs.auth.access.token.provider.impl"));
    assertEquals("ACCESS_TOKEN_PROVIDER", jobConf.get("fs.gs.auth.type"));
    assertEquals(null, conf.get("fs.gs.auth.type"));
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsFilterAndPlanKeys() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createHandler()
                    .configureInputJobProperties(
                        createTableDesc(
                            "hive.io.filter.expr.serialized",
                            "hive.exec.plan",
                            "hive.rpc.query.plan"),
                        new HashMap<>()));
    assertRejected(e, "[hive.exec.plan, hive.io.filter.expr.serialized, hive.rpc.query.plan]");
  }

  @Test
  public void testConfigureInputJobPropertiesClearsSerializedFilterForSharedJobConf()
      throws Exception {
    TableDesc tableDesc = createTableDesc("comment");
    BigQueryStorageHandler handler = createHandler();
    Map<String, String> jobProperties = new HashMap<>();
    Map<String, String> jobSecrets = new HashMap<>();
    handler.configureInputJobProperties(tableDesc, jobProperties);
    handler.configureInputJobCredentials(tableDesc, jobSecrets);
    tableDesc.setJobProperties(jobProperties);
    tableDesc.setJobSecrets(jobSecrets);

    // A repeated compile-time call on the same TableDesc still succeeds.
    handler.configureInputJobProperties(tableDesc, new HashMap<>());

    // In HiveInputFormat.addSplitsForGroup (MR/Tez), copyTablePropertiesToConf overwrites any
    // filter another table left in the shared JobConf (for example, on a self-join where
    // pushFilters is skipped).
    JobConf sharedMrConf = new JobConf(false);
    sharedMrConf.set("hive.io.filter.expr.serialized", "attacker-kryo-payload");
    org.apache.hadoop.hive.ql.exec.Utilities.copyTablePropertiesToConf(tableDesc, sharedMrConf);
    assertEquals("", sharedMrConf.get("hive.io.filter.expr.serialized"));

    // In FetchOperator, copyTableJobPropertiesToConf runs after pushFilters and is fill-only, so a
    // legitimate WHERE filter set by Hive is preserved.
    JobConf fetchConf = new JobConf(false);
    fetchConf.set("hive.io.filter.expr.serialized", "legit-where-filter");
    org.apache.hadoop.hive.ql.exec.Utilities.copyTableJobPropertiesToConf(tableDesc, fetchConf);
    assertEquals("legit-where-filter", fetchConf.get("hive.io.filter.expr.serialized"));
  }

  @Test
  public void testConfigureInputJobPropertiesAllowsRegularProperties() {
    Map<String, String> jobProperties = new HashMap<>();
    createHandler().configureInputJobProperties(createTableDesc("comment"), jobProperties);
    assertTrue(jobProperties.isEmpty());
  }

  @Test
  public void testConfigureOutputJobPropertiesRecordsCredentialsDigestAndWriteMethod(
      @TempDir File tempDir) throws Exception {
    BigQueryStorageHandler handler = createHandler();
    handler.getConf().set("hive.query.id", "query123");
    handler.getConf().set("hadoop.tmp.dir", tempDir.getAbsolutePath());
    handler.getConf().set("bq.impersonation.service.account", "sa@example.iam.gserviceaccount.com");
    TableDesc tableDesc = createTableDesc("comment");
    tableDesc.getProperties().setProperty("bq.write.method", "indirect");
    tableDesc.getProperties().setProperty("bq.temp.gcs.path", "gs://table-bucket/tmp");
    String expected =
        CredentialsDigest.compute(handler.getConf(), CredentialsDigest.Scope.CREDENTIALS);
    Map<String, String> jobProperties = new HashMap<>();
    handler.configureOutputJobProperties(tableDesc, jobProperties);
    assertEquals(expected, jobProperties.get("bq.connector.credentials.digest"));
    assertEquals(
        "indirect",
        JobDetails.readJobDetailsFile(handler.getConf(), "default.mytable").getWriteMethod());

    // Session write method wins over table property in persisted JobDetails
    handler.getConf().set("bq.write.method", "direct");
    Map<String, String> sessionWinsProps = new HashMap<>();
    handler.configureOutputJobProperties(tableDesc, sessionWinsProps);
    assertEquals(
        "direct",
        JobDetails.readJobDetailsFile(handler.getConf(), "default.mytable").getWriteMethod());
    tableDesc.setJobProperties(sessionWinsProps);
    JobConf writeConf = new JobConf(handler.getConf());
    org.apache.hadoop.hive.ql.exec.Utilities.copyTableJobPropertiesToConf(tableDesc, writeConf);
    StorageHandlerCheck.checkWriteCredentialsDigest(writeConf);
  }

  @Test
  public void testConfigureOutputJobPropertiesRejectsDeniedKeys() {
    BigQueryStorageHandler handler = createHandler();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                handler.configureOutputJobProperties(
                    createTableDesc(
                        "bq.impersonation.service.account.for.user.bob",
                        "mapreduce.lib.hcatoutput.info"),
                    new HashMap<>()));
    assertRejected(
        e, "bq.impersonation.service.account.for.user.bob", "mapreduce.lib.hcatoutput.info");
    // Rejected before the output job is set up
    assertEquals(null, handler.getConf().get("...this.is.an.output.job..."));
  }
}
