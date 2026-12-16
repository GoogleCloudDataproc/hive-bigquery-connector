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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSortedSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TablePropertiesValidatorTest {

  @ParameterizedTest
  @ValueSource(
      strings = {
        "bq.credentials.key",
        "bq.credentials.file",
        "bq.access.token",
        "bq.access.token.provider.fqcn",
        "bq.access.token.provider.config",
        "bq.impersonation.service.account",
        "bq.impersonation.service.account.for.user.bob",
        "bq.impersonation.service.account.for.group.datascience",
        "google.cloud.auth.service.account.json.keyfile",
        "fs.gs.auth.type",
        "fs.gs.auth.access.token.provider.impl",
        "mapreduce.lib.hcat.job.info",
        "mapreduce.lib.hcatoutput.info",
        "mapreduce.lib.hcatoutput.id",
        "hive.bq.connector.in.test",
        "hive.bq.connector.test.force.something",
        "bq.output.tables",
        "bq.create.tables",
        "...this.is.an.output.job...",
        "bq.connector.query.id",
        "hcat.output.schema",
        "bq.connector.credentials.digest",
        "bq.connector.read.digest",
        "bq.connector.read.session.values",
        "bq.connector.split.claim",
        "bq.connector.gcs.token",
        "bq.work.dir.parent.path",
        "bq.work.dir.name.prefix",
        "fs.gs.storage.root.url",
        "fs.gs.proxy.address",
        "fs.gs.authorization.handler.impl",
        "fs.gs.impl",
        "fs.gs.impl.disable.cache",
        "fs.pwn.impl",
        "fs.AbstractFileSystem.gs.impl",
        "google.cloud.proxy.address",
        "google.cloud.token.server.url",
        "hadoop.security.credential.provider.path",
        "mapreduce.job.credentials.json",
        "mapreduce.job.credentials.binary",
        "hive.io.filter.expr.serialized",
        "hive.io.filter.text",
        "hive.io.filter.object",
        "hive.security.authorization.manager",
        "hive.security.authenticator.manager",
        "hadoop.security.authentication",
        "hive.added.jars",
        "hive.added.files",
        "hive.added.archives",
        "hive.exec.plan",
        "hive.rpc.query.plan",
        "has.map.work",
        "has.reduce.work",
        "sarg.pushdown",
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
        "mapred.output.committer.class",
        "mapreduce.outputcommitter.class",
        "hive.tez.mapreduce.output.committer.class",
        "hadoop.tmp.dir",
        "hive.query.id",
        "hive.tez.vertex.index",
        "mapred.task.id",
        "mapreduce.task.attempt.id",
        "io.serializations",
        "io.compression.codecs",
        // Mixed case
        "BQ.Credentials.Key",
        "Bq.Access.Token",
        "BQ.IMPERSONATION.SERVICE.ACCOUNT.FOR.USER.bob",
        "MapReduce.Lib.HCat.Job.Info",
        "BQ.OUTPUT.TABLES",
        "Hive.Io.Filter.Expr.Serialized",
        "Hive.Exec.Plan",
        "Hadoop.Tmp.Dir",
        "Hive.Tez.Vertex.Index",
        "MapRed.Task.Id",
        "MapReduce.Task.Attempt.Id"
      })
  public void testDeniedKeys(String key) {
    assertTrue(TablePropertiesValidator.isDenied(key));
    assertEquals(
        ImmutableSortedSet.of(key),
        TablePropertiesValidator.findDeniedKeys(ImmutableMap.of(key, "x")));
  }

  /**
   * Hadoop's Configuration.set() trims property names, so these would land in the job configuration
   * as the real keys.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        " bq.access.token",
        "bq.access.token\t",
        "\u0001bq.credentials.key",
        " BQ.Impersonation.service.account.for.user.bob",
        "\n bq.output.tables \r",
        " hive.io.filter.expr.serialized",
        "\thive.exec.plan ",
        " mapred.task.id "
      })
  public void testDeniedKeysWithSurroundingWhitespace(String key) {
    assertTrue(TablePropertiesValidator.isDenied(key));
    // The original key is reported
    assertEquals(
        ImmutableSortedSet.of(key),
        TablePropertiesValidator.findDeniedKeys(ImmutableMap.of(key, "x")));
    assertTrue(TablePropertiesValidator.withoutDeniedKeys(ImmutableMap.of(key, "x")).isEmpty());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "bq.table",
        "bq.time.partition.field",
        "bq.time.partition.type",
        "bq.clustered.fields",
        "bq.destination.table.kms.key.name",
        "bq.write.method",
        "bq.temp.gcs.path",
        "viewsEnabled",
        "materializationDataset",
        "comment",
        "EXTERNAL",
        "numRows",
        "serialization.lib",
        "name",
        "columns",
        "bq.output.tables.suffix",
        "hcat.output.schema.other"
      })
  public void testAllowedKeys(String key) {
    assertFalse(TablePropertiesValidator.isDenied(key));
    assertTrue(TablePropertiesValidator.findDeniedKeys(ImmutableMap.of(key, "x")).isEmpty());
  }

  @Test
  public void testFindDeniedKeysChecksAllMapsAndSorts() {
    Map<String, String> tableParams =
        ImmutableMap.of("bq.table", "p.d.t", "bq.impersonation.service.account", "sa");
    Map<String, String> serdeParams =
        ImmutableMap.of("serialization.format", "1", "bq.access.token", "secret");
    assertEquals(
        ImmutableSortedSet.of("bq.access.token", "bq.impersonation.service.account"),
        TablePropertiesValidator.findDeniedKeys(tableParams, serdeParams, null));
  }

  @Test
  public void testFindDeniedKeysInProperties() {
    Properties properties = new Properties();
    properties.setProperty("bq.table", "p.d.t");
    properties.setProperty("columns", "a,b");
    properties.setProperty("mapreduce.lib.hcat.job.info", "AAAA");
    properties.setProperty("bq.credentials.file", "/etc/key.json");
    assertEquals(
        ImmutableSortedSet.of("bq.credentials.file", "mapreduce.lib.hcat.job.info"),
        TablePropertiesValidator.findDeniedKeys(properties));
    assertTrue(TablePropertiesValidator.findDeniedKeys((Properties) null).isEmpty());
  }

  @Test
  public void testWithoutDeniedKeys() {
    Map<String, String> params = new HashMap<>();
    params.put("bq.table", "p.d.t");
    params.put("bq.clustered.fields", "a,b");
    params.put("comment", "hello");
    params.put("bq.credentials.key", "secret");
    params.put("bq.impersonation.service.account.for.user.bob", "sa2");
    assertEquals(
        ImmutableMap.of("bq.table", "p.d.t", "bq.clustered.fields", "a,b", "comment", "hello"),
        TablePropertiesValidator.withoutDeniedKeys(params));
    // The input is left untouched
    assertEquals(5, params.size());
    assertTrue(TablePropertiesValidator.withoutDeniedKeys(null).isEmpty());
  }

  @Test
  public void testCreateOrAlterErrorMessage() {
    assertEquals(
        "Table properties [bq.access.token, bq.impersonation.service.account] are not allowed on"
            + " BigQuery tables because they control credentials, impersonation, or connector"
            + " internals. Set credential and impersonation options in the cluster configuration"
            + " (hive-site.xml) instead.",
        TablePropertiesValidator.createOrAlterErrorMessage(
            ImmutableSortedSet.of("bq.impersonation.service.account", "bq.access.token")));
  }

  @Test
  public void testReadWriteErrorMessage() {
    assertEquals(
        "BigQuery table db.t has table or SerDe properties that are not allowed for security"
            + " reasons: [bq.access.token, bq.credentials.key]. Ask an administrator to remove"
            + " them: ALTER TABLE db.t UNSET TBLPROPERTIES ('bq.access.token',"
            + " 'bq.credentials.key'). Credential and impersonation options must be set in the"
            + " cluster configuration. For SERDEPROPERTIES, drop and recreate the table (for a"
            + " managed table, first run ALTER TABLE db.t SET TBLPROPERTIES ('EXTERNAL'='TRUE')"
            + " so that dropping it doesn't delete the BigQuery data).",
        TablePropertiesValidator.readWriteErrorMessage(
            "db.t", ImmutableSortedSet.of("bq.credentials.key", "bq.access.token")));
  }

  @Test
  public void testReadWriteErrorMessageDoesNotEmbedUnsafeTableNameInSql() {
    // The table name comes from the `name` table property, which a table owner can override.
    assertEquals(
        "BigQuery table x; DROP TABLE prod; -- has table or SerDe properties that are not allowed"
            + " for security reasons: [bq.access.token]. Ask an administrator to remove them:"
            + " ALTER TABLE <table> UNSET TBLPROPERTIES ('bq.access.token'). Credential and"
            + " impersonation options must be set in the cluster configuration. For"
            + " SERDEPROPERTIES, drop and recreate the table (for a managed table, first run ALTER"
            + " TABLE <table> SET TBLPROPERTIES ('EXTERNAL'='TRUE') so that dropping it doesn't"
            + " delete the BigQuery data).",
        TablePropertiesValidator.readWriteErrorMessage(
            "x; DROP TABLE prod; --", ImmutableSortedSet.of("bq.access.token")));
    assertTrue(
        TablePropertiesValidator.readWriteErrorMessage(
                null, ImmutableSortedSet.of("bq.access.token"))
            .contains("ALTER TABLE <table> UNSET"));
    assertTrue(
        TablePropertiesValidator.readWriteErrorMessage(
                "mytable", ImmutableSortedSet.of("bq.access.token"))
            .contains("ALTER TABLE mytable UNSET"));
  }

  @Test
  public void testReadWriteErrorMessageDoesNotEmbedUnsafeKeysInSql() {
    String unsafeKey = "bq.access.token'); DROP TABLE prod; --";
    String message =
        TablePropertiesValidator.readWriteErrorMessage(
            "db.t", ImmutableSortedSet.of(" bq.credentials.key", unsafeKey));
    assertTrue(
        message.contains(
            "reasons: [ bq.credentials.key, "
                + unsafeKey
                + "]. Ask an administrator to remove them: ALTER TABLE db.t UNSET TBLPROPERTIES"
                + " (<the keys listed above>)."),
        message);
  }
}
