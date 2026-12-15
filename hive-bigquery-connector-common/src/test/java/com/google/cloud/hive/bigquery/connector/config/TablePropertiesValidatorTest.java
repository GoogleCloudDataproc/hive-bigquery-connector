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

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;

import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

public class TablePropertiesValidatorTest {

  @Test
  public void testDeniedKeysAndPrefixes() {
    String[] deniedKeys = {
      "bq.credentials.key",
      "bq.credentials.file",
      "bq.access.token",
      "bq.access.token.provider.fqcn",
      "bq.access.token.provider.config",
      "bq.impersonation.service.account",
      "bq.impersonation.service.account.for.user.bob",
      "bq.impersonation.service.account.for.group.admins",
      "google.cloud.auth.service.account.json.keyfile",
      "fs.gs.auth.type",
      "fs.gs.auth.access.token.provider.impl",
      "mapreduce.lib.hcat.job.info",
      "mapreduce.lib.hcatoutput.info",
      "mapreduce.lib.hcatoutput.id",
      "hive.bq.connector.in.test",
      "hive.bq.connector.test.force.commit.failure",
      "bq.output.tables",
      "bq.create.tables",
      "...this.is.an.output.job...",
      "bq.connector.query.id",
      "hcat.output.schema",
      "bq.connector.credentials.digest",
      "bq.connector.read.digest",
      "bq.connector.split.claim",
      "bq.connector.split.digest",
      "bq.connector.hcat.input",
      "bq.connector.read.session.values",
      "bq.temp.gcs.path",
      "bq.write.method",
      "bq.write.at.least.once",
      "BQ.TEMP.GCS.PATH",
      " bq.write.method",
      // Serialized filters, query plans, JAR/code loading, hooks, committers, query IDs, security
      "hive.io.filter.expr.serialized",
      "hive.io.filter.text",
      "HIVE.IO.FILTER.EXPR.SERIALIZED",
      " hive.io.filter.expr.serialized",
      "hive.exec.plan",
      "hive.rpc.query.plan",
      "has.map.work",
      "has.reduce.work",
      "sarg.pushdown",
      "hive.added.jars",
      "hive.added.jars.path",
      "hive.added.files.path",
      "hive.added.archives.path",
      "hive.aux.jars.path",
      "hive.reloadable.aux.jars.path",
      "hive.jar.path",
      "hive.jar.directory",
      "hive.exec.pre.hooks",
      "hive.exec.post.hooks",
      "hive.exec.failure.hooks",
      "hive.exec.driver.run.hooks",
      "hive.query.lifetime.hooks",
      "hive.semantic.analyzer.hook",
      "hive.io.exception.handlers",
      "hive.execution.engine",
      "hive.security.authorization.manager",
      "hadoop.security.authentication",
      "mapred.output.committer.class",
      "mapreduce.outputcommitter.class",
      "hive.tez.mapreduce.output.committer.class",
      "hadoop.tmp.dir",
      "hive.query.id",
      "hive.tez.vertex.index",
      "mapred.task.id",
      "mapreduce.task.attempt.id",
      "pig.script.id",
      "pig.job.submitted.timestamp",
      "mapreduce.workflow.id",
      "io.serializations",
      "io.compression.codecs",
      // GCS endpoints, proxies, and handler classes, and file system implementation classes
      "fs.gs.storage.root.url",
      "fs.gs.proxy.address",
      "fs.gs.authorization.handler.impl",
      "fs.gs.impl",
      "fs.hdfs.impl",
      "fs.AbstractFileSystem.gs.impl",
      "google.cloud.proxy.address",
      "google.cloud.token.server.url",
      "bq.work.dir.parent.path",
      "bq.work.dir.name.prefix",
      "hadoop.security.credential.provider.path",
      "mapreduce.job.credentials.json",
      "mapreduce.job.credentials.binary",
      // Mixed case
      "BQ.Access.Token",
      "Bq.Impersonation.Service.Account.For.User.bob",
      "MapReduce.Lib.HCat.Job.Info",
      "BQ.OUTPUT.TABLES",
      // Leading or trailing whitespace and control characters, which Hadoop's Configuration.set()
      // trims from property names
      " bq.access.token",
      "bq.access.token\t",
      "\u0001bq.credentials.key",
      " BQ.Impersonation.service.account.for.user.bob",
      " mapreduce.lib.hcat.job.info",
      "\nbq.output.tables "
    };
    for (String key : deniedKeys) {
      assertWithMessage(key).that(TablePropertiesValidator.isDenied(key)).isTrue();
    }
  }

  @Test
  public void testAllowedKeys() {
    String[] allowedKeys = {
      "bq.table",
      "bq.time.partition.type",
      "bq.time.partition.field",
      "bq.time.partition.expiration.ms",
      "bq.time.partition.require.filter",
      "bq.clustered.fields",
      "bq.destination.table.kms.key.name",
      "viewsEnabled",
      "materializationProject",
      "viewMaterializationProject",
      "materializationDataset",
      "viewMaterializationDataset",
      "materializationExpirationTimeInMinutes",
      "comment",
      "EXTERNAL",
      "storage_handler",
      "columns",
      "name",
      "COLUMN_STATS_ACCURATE",
      "numRows",
      "transient_lastDdlTime",
      // Similar to, but not matching, a denied key or prefix
      "bq.credentials",
      "bq.impersonation",
      "bq.output.tables.extra",
      "hcat.output.schema.extra",
      "mapreduce.lib.other"
    };
    for (String key : allowedKeys) {
      assertWithMessage(key).that(TablePropertiesValidator.isDenied(key)).isFalse();
    }
    assertThat(TablePropertiesValidator.isDenied(null)).isFalse();
  }

  @Test
  public void testFindDeniedKeysInTableAndSerdeParameters() {
    Map<String, String> tableParameters =
        ImmutableMap.of(
            "bq.table",
            "p.d.t",
            "bq.impersonation.service.account",
            "sa@example.com",
            "EXTERNAL",
            "TRUE");
    Map<String, String> serdeParameters =
        ImmutableMap.of("serialization.format", "1", "bq.access.token", "secret-token");
    assertThat(TablePropertiesValidator.findDeniedKeys(tableParameters, serdeParameters))
        .containsExactly("bq.access.token", "bq.impersonation.service.account")
        .inOrder();
    assertThat(TablePropertiesValidator.findDeniedKeys(tableParameters, null))
        .containsExactly("bq.impersonation.service.account");
    assertThat(TablePropertiesValidator.findDeniedKeys(ImmutableMap.of("bq.table", "p.d.t")))
        .isEmpty();
  }

  @Test
  public void testFindDeniedKeysInProperties() {
    Properties properties = new Properties();
    properties.setProperty("bq.table", "p.d.t");
    properties.setProperty("name", "default.mytable");
    properties.setProperty("mapreduce.lib.hcat.job.info", "AAAA");
    properties.setProperty("bq.credentials.file", "/etc/secret.json");
    assertThat(TablePropertiesValidator.findDeniedKeys(properties))
        .containsExactly("bq.credentials.file", "mapreduce.lib.hcat.job.info")
        .inOrder();
  }

  @Test
  public void testFindDeniedKeysInPropertiesDefaults() {
    Properties defaults = new Properties();
    defaults.setProperty("bq.access.token", "fake-test-token-value");
    Properties properties = new Properties(defaults);
    properties.setProperty("bq.table", "p.d.t");
    assertThat(TablePropertiesValidator.findDeniedKeys(properties))
        .containsExactly("bq.access.token");
    assertThat(TablePropertiesValidator.findDeniedKeys((Properties) null)).isEmpty();
  }

  @Test
  public void testWithoutDeniedKeys() {
    Map<String, String> tableParameters = new HashMap<>();
    tableParameters.put("bq.table", "p.d.t");
    tableParameters.put("bq.clustered.fields", "a,b");
    tableParameters.put("bq.destination.table.kms.key.name", "mykey");
    tableParameters.put("comment", "hello");
    tableParameters.put("bq.credentials.key", "secret");
    tableParameters.put("BQ.ACCESS.TOKEN", "secret");
    tableParameters.put("hcat.output.schema", "schema");
    assertThat(TablePropertiesValidator.withoutDeniedKeys(tableParameters))
        .containsExactly(
            "bq.table", "p.d.t",
            "bq.clustered.fields", "a,b",
            "bq.destination.table.kms.key.name", "mykey",
            "comment", "hello");
    // The input map is left untouched
    assertThat(tableParameters).hasSize(7);
    assertThat(TablePropertiesValidator.withoutDeniedKeys(null)).isEmpty();
  }

  @Test
  public void testReadWriteErrorMessageOnlyEchoesSimpleTableNames() {
    TreeSet<String> deniedKeys = new TreeSet<>();
    deniedKeys.add("bq.access.token");
    assertThat(TablePropertiesValidator.readWriteErrorMessage("my_db.My_Table1", deniedKeys))
        .contains("ALTER TABLE my_db.My_Table1 UNSET TBLPROPERTIES ('bq.access.token')");
    assertThat(TablePropertiesValidator.readWriteErrorMessage("mytable", deniedKeys))
        .contains("ALTER TABLE mytable UNSET TBLPROPERTIES ('bq.access.token')");
    String[] unsafeNames = {
      "db.t; DROP TABLE x", "db.t SET TBLPROPERTIES ('a'='b')", "a.b.c", "db.", "", "db.t\n", null
    };
    for (String name : unsafeNames) {
      String message = TablePropertiesValidator.readWriteErrorMessage(name, deniedKeys);
      // The descriptive opening shows the raw name; only the suggested SQL uses a placeholder
      assertWithMessage(String.valueOf(name))
          .that(message)
          .startsWith("BigQuery table " + name + " has table or SerDe properties");
      assertWithMessage(String.valueOf(name))
          .that(message)
          .contains("ALTER TABLE <table> UNSET TBLPROPERTIES ('bq.access.token')");
      assertWithMessage(String.valueOf(name))
          .that(message)
          .contains("ALTER TABLE <table> SET TBLPROPERTIES ('EXTERNAL'='TRUE')");
    }
  }

  @Test
  public void testReadWriteErrorMessageOnlyEchoesSimpleKeys() {
    String[][] unsafeKeySets = {
      {"bq.access.token'); DROP TABLE prod; --"},
      {" bq.access.token"},
      {"bq.credentials.key", "bq.access.token\t"},
      {"bq.access.token x"}
    };
    for (String[] keys : unsafeKeySets) {
      TreeSet<String> deniedKeys = new TreeSet<>(Arrays.asList(keys));
      String message = TablePropertiesValidator.readWriteErrorMessage("db.t", deniedKeys);
      assertWithMessage(deniedKeys.toString())
          .that(message)
          .contains("reasons: " + deniedKeys + ".");
      assertWithMessage(deniedKeys.toString())
          .that(message)
          .contains("ALTER TABLE db.t UNSET TBLPROPERTIES (<the keys listed above>).");
    }
    TreeSet<String> safeKeys =
        new TreeSet<>(Arrays.asList("bq.access.token", "hive.bq.connector.test-force_1"));
    assertThat(TablePropertiesValidator.readWriteErrorMessage("db.t", safeKeys))
        .contains(
            "ALTER TABLE db.t UNSET TBLPROPERTIES ('bq.access.token',"
                + " 'hive.bq.connector.test-force_1').");
  }

  @Test
  public void testReadWriteErrorMessageWithoutAlterTable() {
    TreeSet<String> deniedKeys = new TreeSet<>(Arrays.asList("bq.access.token", " bq.x"));
    assertThat(TablePropertiesValidator.readWriteErrorMessageWithoutAlterTable("db.t", deniedKeys))
        .isEqualTo(
            "BigQuery table db.t has table or SerDe properties that are not allowed for security"
                + " reasons: [ bq.x, bq.access.token]. Credential and impersonation options must"
                + " be set in the cluster configuration. This version of Hive doesn't allow ALTER"
                + " TABLE on BigQuery tables, so ask an administrator to remove the properties"
                + " directly in the Hive metastore, or to drop and recreate the table (dropping a"
                + " managed table also deletes its BigQuery table).");
  }

  @Test
  public void testErrorMessagesListKeysButNotValues() {
    TreeSet<String> deniedKeys = new TreeSet<>();
    deniedKeys.add("bq.impersonation.service.account");
    deniedKeys.add("bq.access.token");
    assertThat(TablePropertiesValidator.createOrAlterErrorMessage(deniedKeys))
        .isEqualTo(
            "Table properties [bq.access.token, bq.impersonation.service.account] are not allowed"
                + " on BigQuery tables because they control credentials, impersonation, or"
                + " connector internals. Set credential and impersonation options in the cluster"
                + " configuration (hive-site.xml) instead.");
    assertThat(TablePropertiesValidator.readWriteErrorMessage("db.t", deniedKeys))
        .isEqualTo(
            "BigQuery table db.t has table or SerDe properties that are not allowed for security"
                + " reasons: [bq.access.token, bq.impersonation.service.account]. Ask an"
                + " administrator to remove them: ALTER TABLE db.t UNSET TBLPROPERTIES"
                + " ('bq.access.token', 'bq.impersonation.service.account'). Credential and"
                + " impersonation options must be set in the cluster configuration. For"
                + " SERDEPROPERTIES, drop and recreate the table (for a managed table, first run"
                + " ALTER TABLE db.t SET TBLPROPERTIES ('EXTERNAL'='TRUE') so that dropping it"
                + " doesn't delete the BigQuery data).");
  }
}
