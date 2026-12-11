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

  private static Properties props(String... keyValues) {
    Properties props = new Properties();
    for (int i = 0; i < keyValues.length; i += 2) {
      props.setProperty(keyValues[i], keyValues[i + 1]);
    }
    return props;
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
        "BQ.Access.Token",
        // The whole fs.gs., google.cloud., and hive.bq.connector. prefixes are covered
        "fs.gs.impl.disable.cache",
        "fs.gs.block.size",
        "fs.gs.encryption.key",
        "fs.gs.requester.pays.project.id",
        // Unlike the 2.0.x line, the connector doesn't set these itself, so they're covered
        "fs.gs.auth.type",
        "fs.gs.auth.access.token.provider",
        "fs.gs.auth.access.token.provider.impl",
        "google.cloud.http.transport.type",
        "hive.bq.connector.in.test"
      })
  public void testSharedCoveredKeys(String key) {
    assertTrue(CredentialsDigest.isCovered(key, Scope.READ));
    assertTrue(CredentialsDigest.isCovered(key, Scope.WRITE));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "viewsEnabled",
        "materializationProject",
        "viewMaterializationProject",
        "materializationDataset",
        "viewMaterializationDataset",
        "materializationExpirationTimeInMinutes",
        "VIEWSENABLED",
        "bq.connector.hcat.input"
      })
  public void testReadOnlyCoveredKeys(String key) {
    assertTrue(CredentialsDigest.isCovered(key, Scope.READ));
    assertFalse(CredentialsDigest.isCovered(key, Scope.WRITE));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "bq.temp.gcs.path",
        "bq.write.method",
        "bq.write.at.least.once",
        "BQ.TEMP.GCS.PATH"
      })
  public void testWriteOnlyCoveredKeys(String key) {
    assertFalse(CredentialsDigest.isCovered(key, Scope.READ));
    assertTrue(CredentialsDigest.isCovered(key, Scope.WRITE));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "bq.table",
        "fs.defaultFS",
        "hive.execution.engine",
        // Denied on tables, but omitted from digest (always has core-default; fill-only write
        // copies cannot override it, and reads don't use the work dir)
        "hadoop.tmp.dir",
        // Denied on tables, but Hive populates it per-table for predicate pushdown
        "hive.io.filter.expr.serialized",
        // Set at job submission; StorageHandlerCheck refuses unexpected values instead
        "mapreduce.job.credentials.json",
        "mapreduce.job.credentials.binary"
      })
  public void testNotCoveredKeys(String key) {
    assertFalse(CredentialsDigest.isCovered(key, Scope.READ));
    assertFalse(CredentialsDigest.isCovered(key, Scope.WRITE));
  }

  @Test
  public void testCompute() {
    String digest = CredentialsDigest.compute(conf("bq.access.token", "secret"), Scope.READ);
    assertTrue(digest.matches("[0-9a-f]{64}"), digest);
    // Not covered keys don't matter
    assertEquals(
        digest,
        CredentialsDigest.compute(
            conf("bq.access.token", "secret", "bq.table", "p.d.t"), Scope.READ));
    // Values do
    assertNotEquals(
        digest, CredentialsDigest.compute(conf("bq.access.token", "other"), Scope.READ));
    // Key/value boundaries do
    assertNotEquals(
        CredentialsDigest.compute(conf("bq.access.tokenx", "y"), Scope.READ),
        CredentialsDigest.compute(conf("bq.access.token", "xy"), Scope.READ));
    assertEquals(
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        CredentialsDigest.compute(conf(), Scope.READ));
    assertEquals(
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        CredentialsDigest.compute(conf(), Scope.WRITE));
  }

  @Test
  public void testScopeIsolationForCrossTableQueries() {
    Configuration base = conf("fs.gs.auth.type", "APPLICATION_DEFAULT");
    // View/materialization properties from an input table do not affect the WRITE digest
    Configuration withViewProps =
        conf(
            "fs.gs.auth.type",
            "APPLICATION_DEFAULT",
            "viewsEnabled",
            "true",
            "materializationDataset",
            "view_ds");
    assertEquals(
        CredentialsDigest.compute(base, Scope.WRITE),
        CredentialsDigest.compute(withViewProps, Scope.WRITE));
    assertNotEquals(
        CredentialsDigest.compute(base, Scope.READ),
        CredentialsDigest.compute(withViewProps, Scope.READ));

    // Write staging/method properties from an output table do not affect the READ digest
    Configuration withWriteProps =
        conf(
            "fs.gs.auth.type",
            "APPLICATION_DEFAULT",
            "bq.temp.gcs.path",
            "gs://staging-bucket/tmp",
            "bq.write.method",
            "indirect",
            "bq.write.at.least.once",
            "true");
    assertEquals(
        CredentialsDigest.compute(base, Scope.READ),
        CredentialsDigest.compute(withWriteProps, Scope.READ));
    assertNotEquals(
        CredentialsDigest.compute(base, Scope.WRITE),
        CredentialsDigest.compute(withWriteProps, Scope.WRITE));
  }

  @Test
  public void testComputeWithTablePropertiesOverlay() {
    // READ scope: table's covered non-denied read properties override session values
    Configuration readSession =
        conf("viewsEnabled", "false", "materializationDataset", "session_ds");
    Properties readTableProps =
        props(
            "viewsEnabled",
            "true",
            "materializationDataset",
            "table_ds",
            // Denied key must never be overlaid
            "bq.access.token",
            "evil-token",
            // Write-only key must not be overlaid on READ
            "bq.temp.gcs.path",
            "gs://evil/tmp");
    assertEquals(
        CredentialsDigest.compute(
            conf("viewsEnabled", "true", "materializationDataset", "table_ds"), Scope.READ),
        CredentialsDigest.compute(readSession, readTableProps, Scope.READ));

    // WRITE scope: fill-only (session wins when already set)
    Configuration writeSession = conf("bq.temp.gcs.path", "gs://session-bucket/tmp");
    Properties writeTableProps =
        props(
            "bq.temp.gcs.path",
            "gs://table-bucket/tmp",
            "bq.write.at.least.once",
            "true",
            // Denied key must never be overlaid
            "bq.access.token",
            "evil-token");
    assertEquals(
        CredentialsDigest.compute(
            conf("bq.temp.gcs.path", "gs://session-bucket/tmp", "bq.write.at.least.once", "true"),
            Scope.WRITE),
        CredentialsDigest.compute(writeSession, writeTableProps, Scope.WRITE));
  }

  @Test
  public void testOverlayDoesNotAllowVariableExpansionSpoofing() {
    Configuration session =
        conf("bq.credentials.file", "${cred.dir}/key.json", "cred.dir", "/etc/cluster");
    // A table property named cred.dir is NOT covered, so compute() must NOT overlay it;
    // if the table later changes cred.dir in jobConf, verify() still catches the mismatch.
    Properties tableProps = props("cred.dir", "/tmp/attacker");
    String expected = CredentialsDigest.compute(session, tableProps, Scope.READ);
    assertEquals(CredentialsDigest.compute(session, Scope.READ), expected);

    Configuration runtime = new Configuration(session);
    runtime.set("cred.dir", "/tmp/attacker");
    assertThrows(
        IllegalArgumentException.class,
        () -> CredentialsDigest.verify(runtime, expected, Scope.READ));
  }

  @Test
  public void testPinReadAndWriteTableProperties() {
    Properties readProps =
        props(
            "viewsEnabled",
            "true",
            "materializationDataset",
            "ds",
            "bq.table",
            "p.d.t",
            "bq.access.token",
            "secret");
    Map<String, String> readJobProps = new HashMap<>();
    CredentialsDigest.pinReadTableProperties(readProps, readJobProps);
    assertEquals(2, readJobProps.size());
    assertEquals("true", readJobProps.get("viewsEnabled"));
    assertEquals("ds", readJobProps.get("materializationDataset"));

    Configuration writeSession = conf("bq.temp.gcs.path", "gs://session/tmp");
    Properties writeProps =
        props(
            "bq.temp.gcs.path",
            "gs://table/tmp",
            "bq.write.at.least.once",
            "true",
            "bq.access.token",
            "secret");
    Map<String, String> writeJobProps = new HashMap<>();
    CredentialsDigest.pinWriteTableProperties(writeSession, writeProps, writeJobProps);
    assertEquals(1, writeJobProps.size());
    assertEquals("true", writeJobProps.get("bq.write.at.least.once"));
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
  public void testVerify() {
    Configuration conf = conf("bq.access.token", "secret", "fs.gs.impl", "x");
    CredentialsDigest.verify(conf, CredentialsDigest.compute(conf, Scope.WRITE), Scope.WRITE);
    String expected = CredentialsDigest.compute(conf, Scope.WRITE);
    conf.set("fs.gs.storage.root.url", "http://127.0.0.1:1/");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> CredentialsDigest.verify(conf, expected, Scope.WRITE));
    assertEquals(
        "The job configuration's credential settings differ from those when the query was"
            + " compiled. Another table in the query may set them as table properties, or the"
            + " HiveServer2 and worker configurations may differ (for example, because the"
            + " settings are in hive.conf.hidden.list). Credential settings in the job"
            + " configuration: [bq.access.token, fs.gs.impl, fs.gs.storage.root.url]",
        e.getMessage());
    assertFalse(e.getMessage().contains("secret"));
    assertThrows(
        IllegalArgumentException.class, () -> CredentialsDigest.verify(conf, null, Scope.WRITE));
  }

  @Test
  public void testDigestKeysAreDeniedAsTableProperties() {
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.DIGEST_KEY));
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.READ_DIGEST_KEY));
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.SPLIT_CLAIM_KEY));
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.SPLIT_DIGEST_KEY));
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.HCAT_INPUT_MARKER_KEY));
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.READ_SESSION_VALUES_KEY));
  }

  @Test
  public void testEncodeAndRestoreReadSessionValues() {
    // Empty snapshot is non-empty ("v1;") so it is distinct from an absent secret
    assertEquals("v1;", CredentialsDigest.encodeReadSessionValues(conf("bq.table", "p.d.t")));

    // Raw values (including ${...} references) and exact key casing are preserved
    Configuration session =
        conf(
            "viewsEnabled",
            "${my.views.flag}",
            "my.views.flag",
            "false",
            "materializationDataset",
            "session_ds",
            "bq.access.token",
            "secret");
    String encoded = CredentialsDigest.encodeReadSessionValues(session);
    assertFalse(encoded.contains("secret"));

    Configuration dirty = new Configuration(session);
    dirty.set("viewsEnabled", "true");
    dirty.set("VIEWSENABLED", "true");
    dirty.set("materializationDataset", "view_ds");
    dirty.set("materializationProject", "view_proj");

    CredentialsDigest.restoreReadSessionValues(dirty, encoded);
    assertEquals("${my.views.flag}", dirty.getRaw("viewsEnabled"));
    assertEquals("false", dirty.get("viewsEnabled"));
    assertEquals("session_ds", dirty.get("materializationDataset"));
    assertEquals(null, dirty.get("VIEWSENABLED"));
    assertEquals(null, dirty.get("materializationProject"));
    assertEquals("secret", dirty.get("bq.access.token"));

    // Malformed or unexpected-key snapshots are rejected
    assertThrows(
        IllegalArgumentException.class, () -> CredentialsDigest.decodeReadSessionValues("bad"));
    assertThrows(
        IllegalArgumentException.class,
        () -> CredentialsDigest.decodeReadSessionValues("v1;15:bq.access.token4:evil"));
  }

  @Test
  public void testForgedDigestFromAnotherTableDoesNotWin() {
    // The session configuration that the storage handler sees at compile time
    Configuration sessionConf = conf("fs.gs.auth.type", "APPLICATION_DEFAULT");
    String recordedDigest = CredentialsDigest.compute(sessionConf, Scope.WRITE);
    // Another table in the query sets a credential, plus a digest that matches the result
    Configuration taintedConf = new Configuration(sessionConf);
    taintedConf.set("bq.access.token", "fake-test-token-value");
    Configuration jobConf = new Configuration(sessionConf);
    jobConf.set("bq.access.token", "fake-test-token-value");
    jobConf.set(CredentialsDigest.DIGEST_KEY, CredentialsDigest.compute(taintedConf, Scope.WRITE));
    // Hive then applies the connector table's job properties, after its table properties
    jobConf.set(CredentialsDigest.DIGEST_KEY, recordedDigest);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                CredentialsDigest.verify(
                    jobConf, jobConf.getRaw(CredentialsDigest.DIGEST_KEY), Scope.WRITE));
    assertEquals(
        "The job configuration's credential settings differ from those when the query was"
            + " compiled. Another table in the query may set them as table properties, or the"
            + " HiveServer2 and worker configurations may differ (for example, because the"
            + " settings are in hive.conf.hidden.list). Credential settings in the job"
            + " configuration: [bq.access.token, fs.gs.auth.type]",
        e.getMessage());
    assertFalse(e.getMessage().contains("fake-test-token-value"));
  }
}
