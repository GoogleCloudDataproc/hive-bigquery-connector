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
package com.google.cloud.hive.bigquery.connector.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest.Scope;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.mapred.JobConf;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class CredentialsDigestTest {

  private static Configuration conf(String... keyValues) {
    Configuration conf = new Configuration(false);
    for (int i = 0; i < keyValues.length; i += 2) {
      conf.set(keyValues[i], keyValues[i + 1]);
    }
    return conf;
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "bq.credentials.key",
        "bq.credentials.file",
        "bq.access.token",
        "bq.access.token.provider.fqcn",
        "bq.impersonation.service.account.for.user.bob",
        "bq.work.dir.parent.path",
        "bq.work.dir.name.prefix",
        "google.cloud.auth.service.account.json.keyfile",
        "fs.gs.auth.service.account.json.keyfile",
        "fs.gs.auth.impersonation.service.account",
        "fs.gs.storage.root.url",
        "fs.gs.storage.service.path",
        "fs.gs.proxy.address",
        "google.cloud.proxy.address",
        "fs.gs.token.server.url",
        "google.cloud.token.server.url",
        "fs.gs.authorization.handler.impl",
        "fs.gs.authorization.handler.properties.x",
        "fs.gs.delegation.token.binding",
        "fs.gs.enable.service.account.auth",
        "fs.gs.service.account.auth.keyfile",
        "google.cloud.enable.service.account.auth",
        "google.cloud.service.account.auth.email",
        "fs.gs.impl",
        "fs.pwn.impl",
        "fs.AbstractFileSystem.gs.impl",
        "hadoop.security.credential.provider.path",
        "fs.gs.impl.disable.cache",
        "fs.gs.block.size",
        "fs.gs.encryption.key",
        "fs.gs.requester.pays.project.id",
        "fs.gs.storage.http.headers.x",
        "google.cloud.anything",
        "hive.bq.connector.test.hook",
        "BQ.Access.Token"
      })
  public void testSharedCoveredKeys(String key) {
    assertTrue(CredentialsDigest.isCovered(key, Scope.CREDENTIALS));
    assertTrue(CredentialsDigest.isCovered(key, Scope.READ));
    assertTrue(CredentialsDigest.isCovered(key, Scope.WRITE));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "viewsEnabled",
        "viewsenabled",
        " viewsEnabled ",
        "materializationProject",
        "viewMaterializationProject",
        "materializationDataset",
        "viewMaterializationDataset",
        "materializationExpirationTimeInMinutes"
      })
  public void testReadOnlyCoveredKeys(String key) {
    assertTrue(CredentialsDigest.isCovered(key, Scope.READ));
    assertFalse(CredentialsDigest.isCovered(key, Scope.CREDENTIALS));
    assertFalse(CredentialsDigest.isCovered(key, Scope.WRITE));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "bq.temp.gcs.path",
        "BQ.TEMP.GCS.PATH",
        " bq.temp.gcs.path ",
        "bq.write.method",
        "bq.write.at.least.once"
      })
  public void testWriteOnlyCoveredKeys(String key) {
    assertTrue(CredentialsDigest.isCovered(key, Scope.WRITE));
    assertFalse(CredentialsDigest.isCovered(key, Scope.CREDENTIALS));
    assertFalse(CredentialsDigest.isCovered(key, Scope.READ));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "bq.table",
        "fs.defaultFS",
        // Checked separately by StorageHandlerCheck (Hive sets the binary one after compile time)
        "mapreduce.job.credentials.json",
        "mapreduce.job.credentials.binary",
        "hive.execution.engine",
        // Set by Hive after compile time
        "hive.io.filter.expr.serialized",
        "hive.exec.plan",
        "hive.rpc.query.plan",
        "hive.query.id",
        "hadoop.tmp.dir",
        // Set by the storage handler itself on job configurations, after compile time
        "fs.gs.auth.type",
        "fs.gs.auth.access.token.provider",
        "fs.gs.auth.access.token.provider.impl"
      })
  public void testNotCoveredKeys(String key) {
    assertFalse(CredentialsDigest.isCovered(key, Scope.CREDENTIALS));
    assertFalse(CredentialsDigest.isCovered(key, Scope.READ));
    assertFalse(CredentialsDigest.isCovered(key, Scope.WRITE));
  }

  @Test
  public void testCompute() {
    String digest = CredentialsDigest.compute(conf("bq.access.token", "secret"), Scope.CREDENTIALS);
    assertTrue(digest.matches("[0-9a-f]{64}"), digest);
    // Not covered keys don't matter
    assertEquals(
        digest,
        CredentialsDigest.compute(
            conf(
                "bq.access.token",
                "secret",
                "bq.table",
                "p.d.t",
                "fs.gs.auth.type",
                "ACCESS_TOKEN_PROVIDER"),
            Scope.CREDENTIALS));
    // Values do
    assertNotEquals(
        digest, CredentialsDigest.compute(conf("bq.access.token", "other"), Scope.CREDENTIALS));
    // Key/value boundaries do
    assertNotEquals(
        CredentialsDigest.compute(conf("bq.access.tokenx", "y"), Scope.CREDENTIALS),
        CredentialsDigest.compute(conf("bq.access.token", "xy"), Scope.CREDENTIALS));
    assertEquals(
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        CredentialsDigest.compute(conf(), Scope.CREDENTIALS));
  }

  @Test
  public void testComputeUsesEffectiveValues() {
    Configuration conf =
        conf("bq.credentials.file", "${cred.dir}/key.json", "cred.dir", "/etc/cluster");
    String digest = CredentialsDigest.compute(conf, Scope.READ);
    assertEquals(
        digest,
        CredentialsDigest.compute(
            conf("bq.credentials.file", "/etc/cluster/key.json"), Scope.READ));
    conf.set("cred.dir", "/tmp/attacker");
    assertNotEquals(digest, CredentialsDigest.compute(conf, Scope.READ));
  }

  @Test
  public void testTablePropertiesOverlayReadOverridesAndIgnoresDeniedAndArbitraryKeys()
      throws Exception {
    Configuration sessionConf =
        conf(
            "bq.credentials.file",
            "${cred.dir}/key.json",
            "cred.dir",
            "/etc/cluster",
            "viewsEnabled",
            "false",
            "materializationProject",
            "session-proj");
    Properties tableProps = new Properties();
    tableProps.setProperty("viewsEnabled", "true");
    tableProps.setProperty("materializationProject", "table-proj");
    tableProps.setProperty("materializationDataset", "table-ds");
    tableProps.setProperty("bq.write.method", "indirect"); // write-only, ignored for READ
    tableProps.setProperty("bq.access.token", "attacker"); // denied, ignored
    tableProps.setProperty("cred.dir", "/tmp/attacker"); // non-covered, must not change ${cred.dir}

    String readDigest = CredentialsDigest.compute(sessionConf, tableProps, Scope.READ);
    // Expected: session cred.dir stays /etc/cluster, view props overridden by tableProps
    Configuration expectedConf =
        conf(
            "bq.credentials.file",
            "/etc/cluster/key.json",
            "viewsEnabled",
            "true",
            "materializationProject",
            "table-proj",
            "materializationDataset",
            "table-ds");
    assertEquals(CredentialsDigest.compute(expectedConf, Scope.READ), readDigest);
    // Session conf wasn't mutated
    assertEquals("false", sessionConf.get("viewsEnabled"));
    assertEquals("/etc/cluster", sessionConf.get("cred.dir"));

    // Verify pinReadTableProperties makes both Hive copy paths produce the exact same read digest
    Properties cleanTableProps = new Properties();
    cleanTableProps.setProperty("viewsEnabled", "true");
    cleanTableProps.setProperty("materializationProject", "table-proj");
    cleanTableProps.setProperty("materializationDataset", "table-ds");
    cleanTableProps.setProperty("comment", "ignored");
    Map<String, String> jobProperties = new HashMap<>();
    CredentialsDigest.pinReadTableProperties(cleanTableProps, jobProperties);
    assertEquals("true", jobProperties.get("viewsEnabled"));
    assertEquals("table-proj", jobProperties.get("materializationProject"));
    assertEquals("table-ds", jobProperties.get("materializationDataset"));
    assertFalse(jobProperties.containsKey("comment"));

    TableDesc tableDesc = new TableDesc();
    tableDesc.setProperties(cleanTableProps);
    tableDesc.setJobProperties(jobProperties);

    JobConf mrSplitsConf = new JobConf(sessionConf);
    Utilities.copyTablePropertiesToConf(tableDesc, mrSplitsConf);
    CredentialsDigest.verify(mrSplitsConf, readDigest, Scope.READ);

    JobConf fetchConf = new JobConf(sessionConf);
    Utilities.copyTableJobPropertiesToConf(tableDesc, fetchConf);
    CredentialsDigest.verify(fetchConf, readDigest, Scope.READ);
  }

  @Test
  public void testTablePropertiesOverlayWriteIsFillOnlyAndSessionWins() throws Exception {
    Configuration sessionConf =
        conf(
            "bq.credentials.file",
            "${cred.dir}/key.json",
            "cred.dir",
            "/etc/cluster",
            "bq.temp.gcs.path",
            "gs://session-bucket/tmp");
    Properties tableProps = new Properties();
    tableProps.setProperty("bq.temp.gcs.path", "gs://table-bucket/tmp"); // session wins
    tableProps.setProperty("bq.write.method", "indirect"); // fills missing key
    tableProps.setProperty("bq.write.at.least.once", "true"); // fills missing key
    tableProps.setProperty("viewsEnabled", "true"); // read-only, ignored for WRITE
    tableProps.setProperty("bq.access.token", "attacker"); // denied, ignored
    tableProps.setProperty("cred.dir", "/tmp/attacker"); // non-covered, must not change ${cred.dir}

    String writeDigest = CredentialsDigest.compute(sessionConf, tableProps, Scope.WRITE);
    Configuration expectedConf =
        conf(
            "bq.credentials.file",
            "/etc/cluster/key.json",
            "bq.temp.gcs.path",
            "gs://session-bucket/tmp",
            "bq.write.method",
            "indirect",
            "bq.write.at.least.once",
            "true");
    assertEquals(CredentialsDigest.compute(expectedConf, Scope.WRITE), writeDigest);

    // Matches Utilities.copyTableJobPropertiesToConf on clean table properties
    Properties cleanTableProps = new Properties();
    cleanTableProps.setProperty("bq.temp.gcs.path", "gs://table-bucket/tmp");
    cleanTableProps.setProperty("bq.write.method", "indirect");
    cleanTableProps.setProperty("bq.write.at.least.once", "true");
    TableDesc tableDesc = new TableDesc();
    tableDesc.setProperties(cleanTableProps);
    JobConf writeConf = new JobConf(sessionConf);
    Utilities.copyTableJobPropertiesToConf(tableDesc, writeConf);
    CredentialsDigest.verify(writeConf, writeDigest, Scope.WRITE);
  }

  @Test
  public void testVerify() {
    Configuration conf = conf("bq.access.token", "secret", "fs.gs.impl", "x");
    CredentialsDigest.verify(conf, CredentialsDigest.compute(conf, Scope.READ), Scope.READ);
    String expected = CredentialsDigest.compute(conf, Scope.READ);
    conf.set("fs.gs.storage.root.url", "http://127.0.0.1:1/");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> CredentialsDigest.verify(conf, expected, Scope.READ));
    assertEquals(
        "The job configuration's credential settings differ from those when the query was"
            + " compiled. Another table in the query may set them as table properties, or the"
            + " HiveServer2 and worker configurations may differ (for example, because the"
            + " settings are in hive.conf.hidden.list). Credential settings in the job"
            + " configuration: [bq.access.token, fs.gs.impl, fs.gs.storage.root.url]",
        e.getMessage());
    assertFalse(e.getMessage().contains("secret"));
    assertThrows(
        IllegalArgumentException.class, () -> CredentialsDigest.verify(conf, null, Scope.READ));
  }

  @Test
  public void testDigestKeysAreDeniedAsTableProperties() {
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.DIGEST_KEY));
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.READ_DIGEST_KEY));
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.SPLIT_CLAIM_KEY));
  }
}
