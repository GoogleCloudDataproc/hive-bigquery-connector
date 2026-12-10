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

public class CredentialsDigestTest {

  private static Configuration conf(String... keyValues) {
    Configuration conf = new Configuration(false);
    for (int i = 0; i < keyValues.length; i += 2) {
      conf.set(keyValues[i], keyValues[i + 1]);
    }
    return conf;
  }

  @Test
  public void testComputeCoversOnlyCredentialKeys() {
    String digest =
        CredentialsDigest.compute(
            conf(
                "bq.access.token", "t",
                "bq.impersonation.service.account.for.user.bob", "sa1",
                "fs.gs.auth.type", "ACCESS_TOKEN_PROVIDER",
                "google.cloud.auth.service.account.enable", "true",
                "bq.credentials.file", "/k.json",
                "BQ.Access.Token.Provider.FQCN", "c",
                "bq.table", "p.d.t",
                "hive.execution.engine", "tez"));
    assertTrue(digest.matches("[0-9a-f]{64}:.*"), digest);
    assertEquals(
        "BQ.Access.Token.Provider.FQCN,bq.access.token,bq.credentials.file,"
            + "bq.impersonation.service.account.for.user.bob,fs.gs.auth.type,"
            + "google.cloud.auth.service.account.enable",
        digest.substring(65));
    // Non-credential keys don't matter
    assertEquals(
        CredentialsDigest.compute(conf("bq.access.token", "t")),
        CredentialsDigest.compute(conf("bq.access.token", "t", "bq.table", "other")));
    // Values do
    assertNotEquals(
        CredentialsDigest.compute(conf("bq.access.token", "t")),
        CredentialsDigest.compute(conf("bq.access.token", "u")));
    // Key/value boundaries do
    assertNotEquals(
        CredentialsDigest.compute(conf("bq.access.tokenx", "y")),
        CredentialsDigest.compute(conf("bq.access.token", "xy")));
    // The digest doesn't contain the values
    assertFalse(CredentialsDigest.compute(conf("bq.access.token", "secret")).contains("secret"));
    assertEquals(
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855:",
        CredentialsDigest.compute(conf()));
  }

  private static Configuration jobConf(Configuration compileTimeConf) {
    Configuration jobConf = new Configuration(compileTimeConf);
    jobConf.set(CredentialsDigest.DIGEST_KEY, CredentialsDigest.compute(compileTimeConf));
    return jobConf;
  }

  @Test
  public void testVerifyAcceptsUnchangedSettings() {
    Configuration jobConf = jobConf(conf("bq.access.token", "t", "fs.gs.auth.type", "X"));
    jobConf.set("bq.table", "p.d.t");
    assertTrue(CredentialsDigest.isPresent(jobConf));
    CredentialsDigest.verify(jobConf);
  }

  @Test
  public void testVerifyRejectsAddedKey() {
    Configuration jobConf = jobConf(conf("fs.gs.auth.type", "X"));
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> CredentialsDigest.verify(jobConf));
    assertEquals(
        "The job configuration's credential settings differ from those when the query was"
            + " compiled, probably because another table in the query sets them as table"
            + " properties: [bq.access.token.provider.fqcn]",
        e.getMessage());
  }

  @Test
  public void testVerifyRejectsChangedValue() {
    Configuration jobConf =
        jobConf(
            conf("bq.impersonation.service.account.for.user.bob", "sa1", "fs.gs.auth.type", "X"));
    jobConf.set("bq.impersonation.service.account.for.user.bob", "sa2");
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> CredentialsDigest.verify(jobConf));
    // The changed key can't be told apart, so all keys are listed
    assertTrue(
        e.getMessage()
            .endsWith(": [bq.impersonation.service.account.for.user.bob, fs.gs.auth.type]"),
        e.getMessage());
    assertFalse(e.getMessage().contains("sa1"));
    assertFalse(e.getMessage().contains("sa2"));
  }

  @Test
  public void testVerifyRejectsRemovedKey() {
    Configuration jobConf = jobConf(conf("bq.access.token", "t"));
    jobConf.unset("bq.access.token");
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> CredentialsDigest.verify(jobConf));
    assertTrue(e.getMessage().endsWith(": [bq.access.token]"), e.getMessage());
  }

  @Test
  public void testDigestKeyIsDeniedAsTableProperty() {
    assertTrue(TablePropertiesValidator.isDenied(CredentialsDigest.DIGEST_KEY));
    assertFalse(CredentialsDigest.isPresent(conf()));
  }

  @Test
  public void testForgedDigestFromAnotherTableDoesNotWin() {
    // The session configuration that the storage handler sees at compile time
    Configuration sessionConf = new Configuration(false);
    sessionConf.set("fs.gs.auth.type", "APPLICATION_DEFAULT");
    String recordedDigest = CredentialsDigest.compute(sessionConf);
    // Another table in the query sets a credential, plus a digest that matches the result
    Configuration taintedConf = new Configuration(sessionConf);
    taintedConf.set("bq.access.token", "fake-test-token-value");
    String forgedDigest = CredentialsDigest.compute(taintedConf);
    Configuration jobConf = new Configuration(sessionConf);
    jobConf.set("bq.access.token", "fake-test-token-value");
    jobConf.set(CredentialsDigest.DIGEST_KEY, forgedDigest);
    // Hive then applies the connector table's job properties, after its table properties
    jobConf.set(CredentialsDigest.DIGEST_KEY, recordedDigest);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> CredentialsDigest.verify(jobConf));
    assertEquals(
        "The job configuration's credential settings differ from those when the query was"
            + " compiled, probably because another table in the query sets them as table"
            + " properties: [bq.access.token]",
        e.getMessage());
    assertFalse(e.getMessage().contains("fake-test-token-value"));
  }

  @Test
  public void testCoversGcsAndFileSystemSettings() {
    String[] covered = {
      "fs.gs.storage.root.url",
      "fs.gs.storage.service.path",
      "fs.gs.proxy.address",
      "google.cloud.proxy.address",
      "fs.gs.token.server.url",
      "google.cloud.token.server.url",
      "fs.gs.authorization.handler.impl",
      "fs.gs.delegation.token.binding",
      "fs.gs.enable.service.account.auth",
      "fs.gs.service.account.auth.keyfile",
      "google.cloud.enable.service.account.auth",
      "google.cloud.service.account.auth.email",
      "fs.gs.impl",
      "fs.hdfs.impl",
      "fs.AbstractFileSystem.gs.impl",
      "hadoop.security.credential.provider.path",
      "bq.work.dir.parent.path",
      "bq.work.dir.name.prefix"
    };
    for (String key : covered) {
      assertTrue(CredentialsDigest.isCovered(key), key);
      assertNotEquals(
          CredentialsDigest.compute(conf()), CredentialsDigest.compute(conf(key, "x")), key);
    }
    String[] notCovered = {
      "fs.gs.impl.disable.cache",
      "fs.defaultFS",
      "fs.gs.block.size",
      "bq.table",
      "bq.temp.gcs.path",
      "hive.execution.engine"
    };
    for (String key : notCovered) {
      assertFalse(CredentialsDigest.isCovered(key), key);
    }
  }

  @Test
  public void testUsesEffectiveValuesWithVariables() {
    // A covered setting can refer to a setting that isn't covered, which another table can set
    Configuration sessionConf =
        conf("bq.access.token.provider.config", "${my.provider.config}", "my.provider.config", "a");
    String recordedDigest = CredentialsDigest.compute(sessionConf);
    Configuration jobConf = new Configuration(sessionConf);
    jobConf.set("my.provider.config", "b");
    jobConf.set(CredentialsDigest.DIGEST_KEY, recordedDigest);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> CredentialsDigest.verify(jobConf));
    assertEquals(
        "The job configuration's credential settings differ from those when the query was"
            + " compiled, probably because another table in the query sets them as table"
            + " properties: [bq.access.token.provider.config]",
        e.getMessage());
  }

  @Test
  public void testRecordedDigestIsReadWithoutVariableExpansion() {
    Configuration sessionConf = conf("bq.access.token", "t");
    Configuration jobConf = new Configuration(sessionConf);
    // A digest that only matches once ${...} is expanded must not be accepted
    jobConf.set("my.digest", CredentialsDigest.compute(sessionConf));
    jobConf.set(CredentialsDigest.DIGEST_KEY, "${my.digest}");
    assertThrows(IllegalArgumentException.class, () -> CredentialsDigest.verify(jobConf));
  }
}
