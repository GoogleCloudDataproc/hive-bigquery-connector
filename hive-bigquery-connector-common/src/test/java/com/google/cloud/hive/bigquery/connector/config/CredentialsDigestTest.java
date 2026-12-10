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
        // The whole fs.gs. prefix is covered
        "fs.gs.impl.disable.cache",
        "fs.gs.block.size",
        "fs.gs.encryption.key",
        "fs.gs.requester.pays.project.id",
        // Unlike the 2.0.x line, the connector doesn't set these itself, so they're covered
        "fs.gs.auth.type",
        "fs.gs.auth.access.token.provider",
        "fs.gs.auth.access.token.provider.impl"
      })
  public void testCoveredKeys(String key) {
    assertTrue(CredentialsDigest.isCovered(key));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "bq.table",
        "bq.temp.gcs.path",
        "viewsEnabled",
        "fs.defaultFS",
        "hive.execution.engine",
        // Set at job submission; StorageHandlerCheck refuses unexpected values instead
        "mapreduce.job.credentials.json",
        "mapreduce.job.credentials.binary"
      })
  public void testNotCoveredKeys(String key) {
    assertFalse(CredentialsDigest.isCovered(key));
  }

  @Test
  public void testCompute() {
    String digest = CredentialsDigest.compute(conf("bq.access.token", "secret"));
    assertTrue(digest.matches("[0-9a-f]{64}"), digest);
    // Not covered keys don't matter
    assertEquals(
        digest, CredentialsDigest.compute(conf("bq.access.token", "secret", "bq.table", "p.d.t")));
    // Values do
    assertNotEquals(digest, CredentialsDigest.compute(conf("bq.access.token", "other")));
    // Key/value boundaries do
    assertNotEquals(
        CredentialsDigest.compute(conf("bq.access.tokenx", "y")),
        CredentialsDigest.compute(conf("bq.access.token", "xy")));
    assertEquals(
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        CredentialsDigest.compute(conf()));
  }

  @Test
  public void testComputeUsesEffectiveValues() {
    Configuration conf =
        conf("bq.credentials.file", "${cred.dir}/key.json", "cred.dir", "/etc/cluster");
    String digest = CredentialsDigest.compute(conf);
    assertEquals(
        digest, CredentialsDigest.compute(conf("bq.credentials.file", "/etc/cluster/key.json")));
    conf.set("cred.dir", "/tmp/attacker");
    assertNotEquals(digest, CredentialsDigest.compute(conf));
  }

  @Test
  public void testVerify() {
    Configuration conf = conf("bq.access.token", "secret", "fs.gs.impl", "x");
    CredentialsDigest.verify(conf, CredentialsDigest.compute(conf));
    String expected = CredentialsDigest.compute(conf);
    conf.set("fs.gs.storage.root.url", "http://127.0.0.1:1/");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> CredentialsDigest.verify(conf, expected));
    assertEquals(
        "The job configuration's credential settings differ from those when the query was"
            + " compiled. Another table in the query may set them as table properties, or the"
            + " HiveServer2 and worker configurations may differ (for example, because the"
            + " settings are in hive.conf.hidden.list). Credential settings in the job"
            + " configuration: [bq.access.token, fs.gs.impl, fs.gs.storage.root.url]",
        e.getMessage());
    assertFalse(e.getMessage().contains("secret"));
    assertThrows(IllegalArgumentException.class, () -> CredentialsDigest.verify(conf, null));
  }

  @Test
  public void testDigestKeysAreDeniedAsTableProperties() {
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.DIGEST_KEY));
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.SPLIT_CLAIM_KEY));
  }

  @Test
  public void testForgedDigestFromAnotherTableDoesNotWin() {
    // The session configuration that the storage handler sees at compile time
    Configuration sessionConf = conf("fs.gs.auth.type", "APPLICATION_DEFAULT");
    String recordedDigest = CredentialsDigest.compute(sessionConf);
    // Another table in the query sets a credential, plus a digest that matches the result
    Configuration taintedConf = new Configuration(sessionConf);
    taintedConf.set("bq.access.token", "fake-test-token-value");
    Configuration jobConf = new Configuration(sessionConf);
    jobConf.set("bq.access.token", "fake-test-token-value");
    jobConf.set(CredentialsDigest.DIGEST_KEY, CredentialsDigest.compute(taintedConf));
    // Hive then applies the connector table's job properties, after its table properties
    jobConf.set(CredentialsDigest.DIGEST_KEY, recordedDigest);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> CredentialsDigest.verify(jobConf, jobConf.getRaw(CredentialsDigest.DIGEST_KEY)));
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
