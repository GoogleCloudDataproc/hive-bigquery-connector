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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HiveMetaHook;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;

public abstract class BigQueryMetaHookTestBase {

  protected static final String SECRET_VALUE = "fake-test-token-value";

  /** Returns the Hive-version-specific metahook. */
  protected abstract HiveMetaHook createMetaHook(Configuration conf);

  protected static Table createTable(
      Map<String, String> tableParameters, Map<String, String> serdeParameters) {
    List<FieldSchema> columns = new ArrayList<>();
    columns.add(new FieldSchema("number", "bigint", null));
    columns.add(new FieldSchema("text", "string", null));
    StorageDescriptor sd = new StorageDescriptor();
    sd.setCols(columns);
    sd.setSerdeInfo(
        new SerDeInfo(null, BigQuerySerDe.class.getName(), new HashMap<>(serdeParameters)));
    Table table = new Table();
    table.setDbName("default");
    table.setTableName("mytable");
    table.setTableType("EXTERNAL_TABLE");
    table.setSd(sd);
    table.setPartitionKeys(new ArrayList<>());
    Map<String, String> parameters = new HashMap<>();
    parameters.put("bq.table", "myproject.mydataset.mytable");
    parameters.put("EXTERNAL", "TRUE");
    parameters.putAll(tableParameters);
    table.setParameters(parameters);
    return table;
  }

  protected static void assertCreateOrAlterMessage(MetaException exception, String keys) {
    assertThat(exception.getMessage())
        .isEqualTo(
            "Table properties "
                + keys
                + " are not allowed on BigQuery tables because they control credentials,"
                + " impersonation, or connector internals. Set credential and impersonation"
                + " options in the cluster configuration (hive-site.xml) instead.");
    assertThat(exception.getMessage()).doesNotContain(SECRET_VALUE);
  }

  // Note: These tests don't need GCP access because the check runs before any BigQuery client is
  // created.

  @Test
  public void testPreCreateTableRejectsDeniedTableProperties() {
    HiveMetaHook metaHook = createMetaHook(new Configuration());
    Map<String, String> tableParameters = new HashMap<>();
    tableParameters.put("bq.impersonation.service.account", SECRET_VALUE);
    tableParameters.put("bq.access.token", SECRET_VALUE);
    Table table = createTable(tableParameters, Collections.emptyMap());
    MetaException exception =
        assertThrows(MetaException.class, () -> metaHook.preCreateTable(table));
    assertCreateOrAlterMessage(exception, "[bq.access.token, bq.impersonation.service.account]");
  }

  @Test
  public void testPreCreateTableRejectsDeniedSerdeProperties() {
    HiveMetaHook metaHook = createMetaHook(new Configuration());
    Table table =
        createTable(
            Collections.emptyMap(), Collections.singletonMap("bq.credentials.key", SECRET_VALUE));
    MetaException exception =
        assertThrows(MetaException.class, () -> metaHook.preCreateTable(table));
    assertCreateOrAlterMessage(exception, "[bq.credentials.key]");
  }

  @Test
  public void testPreCreateTableRejectsHCatalogJobInfo() {
    HiveMetaHook metaHook = createMetaHook(new Configuration());
    Table table =
        createTable(
            Collections.singletonMap("mapreduce.lib.hcat.job.info", SECRET_VALUE),
            Collections.emptyMap());
    MetaException exception =
        assertThrows(MetaException.class, () -> metaHook.preCreateTable(table));
    assertCreateOrAlterMessage(exception, "[mapreduce.lib.hcat.job.info]");
  }
}
