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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HiveMetaHook;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;

public class BigQueryMetaHookTest {

  private static final String SECRET = "super-secret-value";

  private static Table createTable(
      Map<String, String> tableParams, Map<String, String> serdeParams) {
    Map<String, String> parameters = new HashMap<>();
    parameters.put("bq.table", "myproject.mydataset.mytable");
    parameters.putAll(tableParams);
    SerDeInfo serDeInfo = new SerDeInfo();
    serDeInfo.setParameters(new HashMap<>(serdeParams));
    StorageDescriptor sd = new StorageDescriptor();
    sd.setCols(new ArrayList<>());
    sd.addToCols(new FieldSchema("number", "bigint", null));
    sd.setSerdeInfo(serDeInfo);
    Table table = new Table();
    table.setDbName("default");
    table.setTableName("mytable");
    table.setParameters(parameters);
    table.setSd(sd);
    return table;
  }

  private static Map<String, String> params(String key) {
    Map<String, String> params = new HashMap<>();
    params.put(key, SECRET);
    return params;
  }

  private static EnvironmentContext alterContext(String opType) {
    EnvironmentContext context = new EnvironmentContext();
    context.putToProperties(HiveMetaHook.ALTER_TABLE_OPERATION_TYPE, opType);
    return context;
  }

  @Test
  public void testPreCreateTableRejectsDeniedTableProperty() {
    // A BigQuery client is never built, so this doesn't need GCP credentials.
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    MetaException e =
        assertThrows(
            MetaException.class,
            () ->
                hook.preCreateTable(
                    createTable(params("bq.impersonation.service.account"), new HashMap<>())));
    assertEquals(
        "Table properties [bq.impersonation.service.account] are not allowed on BigQuery tables"
            + " because they control credentials, impersonation, or connector internals. Set"
            + " credential and impersonation options in the cluster configuration (hive-site.xml)"
            + " instead.",
        e.getMessage());
  }

  @Test
  public void testPreCreateTableRejectsDeniedSerDeProperty() {
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    MetaException e =
        assertThrows(
            MetaException.class,
            () ->
                hook.preCreateTable(
                    createTable(new HashMap<>(), params("mapreduce.lib.hcat.job.info"))));
    assertTrue(
        e.getMessage().startsWith("Table properties [mapreduce.lib.hcat.job.info] are not allowed"),
        e.getMessage());
    assertFalse(e.getMessage().contains(SECRET));
  }

  @Test
  public void testPreCreateTableRejectsWhitespacePaddedKey() {
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    MetaException e =
        assertThrows(
            MetaException.class,
            () ->
                hook.preCreateTable(createTable(params("\tbq.credentials.key"), new HashMap<>())));
    assertTrue(
        e.getMessage().startsWith("Table properties [\tbq.credentials.key] are not allowed"),
        e.getMessage());
  }

  @Test
  public void testPreAlterTableRejectsDeniedTableProperty() {
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    MetaException e =
        assertThrows(
            MetaException.class,
            () ->
                hook.preAlterTable(
                    createTable(params("bq.credentials.key"), new HashMap<>()),
                    alterContext("ADDPROPS")));
    assertTrue(
        e.getMessage().startsWith("Table properties [bq.credentials.key] are not allowed"),
        e.getMessage());
    assertFalse(e.getMessage().contains(SECRET));
    // Same without an operation type (e.g. a direct metastore client call)
    assertThrows(
        MetaException.class,
        () -> hook.preAlterTable(createTable(params("bq.access.token"), new HashMap<>()), null));
  }

  @Test
  public void testPreAlterTableAllowsRegularProperties() throws MetaException {
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    hook.preAlterTable(createTable(params("comment"), new HashMap<>()), alterContext("ADDPROPS"));
  }

  @Test
  public void testPreAlterTableAllowsUnsetOnTableWithDeniedProperties() throws MetaException {
    // Lets owners remove denied keys one at a time from existing tables.
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    hook.preAlterTable(
        createTable(params("bq.credentials.key"), new HashMap<>()), alterContext("DROPPROPS"));
  }

  @Test
  public void testPreAlterTableAllowsSettingPropertiesWithDeniedSerDeProperty()
      throws MetaException {
    // So that a managed table with denied SerDe properties can be marked EXTERNAL and recreated.
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    hook.preAlterTable(
        createTable(params("EXTERNAL"), params("bq.access.token")), alterContext("ADDPROPS"));
  }

  @Test
  public void testPreAlterTableRejectsDeniedSerDePropertyWhenOpTypeIsNull() {
    // A direct metastore client call without ALTER_TABLE_OPERATION_TYPE can rewrite SerDe params.
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    MetaException e =
        assertThrows(
            MetaException.class,
            () ->
                hook.preAlterTable(createTable(new HashMap<>(), params("bq.access.token")), null));
    assertTrue(
        e.getMessage().startsWith("Table properties [bq.access.token] are not allowed"),
        e.getMessage());
    assertFalse(e.getMessage().contains(SECRET));
  }

  @Test
  public void testPreAlterTableAllowsRegularPropertiesWithEmptyEnvironmentContext()
      throws MetaException {
    // Hive 3.1.x's HiveMetaHook.preAlterTable dereferences context.getProperties() without a null
    // check; an EnvironmentContext with null properties must not throw NullPointerException.
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    hook.preAlterTable(createTable(params("comment"), new HashMap<>()), new EnvironmentContext());
  }

  @Test
  public void testPreAlterTableRejectsDeniedPropertiesWithEmptyEnvironmentContext() {
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    MetaException tableEx =
        assertThrows(
            MetaException.class,
            () ->
                hook.preAlterTable(
                    createTable(params("bq.credentials.key"), new HashMap<>()),
                    new EnvironmentContext()));
    assertTrue(
        tableEx.getMessage().startsWith("Table properties [bq.credentials.key] are not allowed"),
        tableEx.getMessage());
    assertFalse(tableEx.getMessage().contains(SECRET));

    MetaException serdeEx =
        assertThrows(
            MetaException.class,
            () ->
                hook.preAlterTable(
                    createTable(new HashMap<>(), params("bq.access.token")),
                    new EnvironmentContext()));
    assertTrue(
        serdeEx.getMessage().startsWith("Table properties [bq.access.token] are not allowed"),
        serdeEx.getMessage());
    assertFalse(serdeEx.getMessage().contains(SECRET));
  }

  @Test
  public void testPreAlterTableKeepsHiveRuleForNonNativeTables() {
    BigQueryMetaHook hook = new BigQueryMetaHook(new Configuration());
    MetaException e =
        assertThrows(
            MetaException.class,
            () ->
                hook.preAlterTable(
                    createTable(new HashMap<>(), new HashMap<>()), alterContext("ADDCOLS")));
    assertTrue(e.getMessage().contains("ALTER TABLE can not be used for ADDCOLS"), e.getMessage());
  }
}
