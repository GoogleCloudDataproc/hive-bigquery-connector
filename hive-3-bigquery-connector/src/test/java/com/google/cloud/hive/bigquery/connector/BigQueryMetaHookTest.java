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

import java.util.Collections;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HiveMetaHook;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;

public class BigQueryMetaHookTest extends BigQueryMetaHookTestBase {

  @Override
  protected HiveMetaHook createMetaHook(Configuration conf) {
    return new Hive3BigQueryMetaHook(conf);
  }

  private static EnvironmentContext alterContext(String alterOpType) {
    return new EnvironmentContext(Collections.singletonMap("alterTableOpType", alterOpType));
  }

  @Test
  public void testPreAlterTableRejectsDeniedTableProperties() {
    HiveMetaHook metaHook = createMetaHook(new Configuration());
    Table table =
        createTable(
            Collections.singletonMap("bq.credentials.key", SECRET_VALUE), Collections.emptyMap());
    MetaException exception =
        assertThrows(
            MetaException.class, () -> metaHook.preAlterTable(table, alterContext("ADDPROPS")));
    assertCreateOrAlterMessage(exception, "[bq.credentials.key]");
    // Also for statistics updates, which have no operation type
    exception = assertThrows(MetaException.class, () -> metaHook.preAlterTable(table, null));
    assertCreateOrAlterMessage(exception, "[bq.credentials.key]");
  }

  @Test
  public void testPreAlterTableAllowsRegularProperties() throws MetaException {
    HiveMetaHook metaHook = createMetaHook(new Configuration());
    Table table = createTable(Collections.singletonMap("comment", "hello"), Collections.emptyMap());
    metaHook.preAlterTable(table, alterContext("ADDPROPS"));
    metaHook.preAlterTable(table, alterContext("DROPPROPS"));
    metaHook.preAlterTable(table, null);
  }

  @Test
  public void testPreAlterTableAllowsUnsetOnTableWithDeniedProperties() throws MetaException {
    // Lets owners remove denied properties one at a time
    HiveMetaHook metaHook = createMetaHook(new Configuration());
    Table table =
        createTable(
            Collections.singletonMap("bq.access.token", SECRET_VALUE), Collections.emptyMap());
    metaHook.preAlterTable(table, alterContext("DROPPROPS"));
  }

  @Test
  public void testPreAlterTableAllowsExistingDeniedSerdeProperties() throws MetaException {
    // Lets users set 'EXTERNAL'='TRUE' before dropping a table that has denied SerDe properties
    HiveMetaHook metaHook = createMetaHook(new Configuration());
    Table table =
        createTable(
            Collections.singletonMap("EXTERNAL", "TRUE"),
            Collections.singletonMap("bq.access.token", SECRET_VALUE));
    metaHook.preAlterTable(table, alterContext("ADDPROPS"));
  }

  @Test
  public void testPreAlterTableWithNullOpRejectsDeniedSerdeProperties() {
    // Direct Thrift alter_table calls (without alterTableOpType) can modify SerDe properties
    HiveMetaHook metaHook = createMetaHook(new Configuration());
    Table table =
        createTable(
            Collections.singletonMap("comment", "hello"),
            Collections.singletonMap("bq.access.token", SECRET_VALUE));
    MetaException exception =
        assertThrows(MetaException.class, () -> metaHook.preAlterTable(table, null));
    assertCreateOrAlterMessage(exception, "[bq.access.token]");
  }

  @Test
  public void testPreAlterTableWithContextWithoutProperties() throws MetaException {
    // Hive 3.1.2's default HiveMetaHook.preAlterTable dereferences context.getProperties()
    // without a null check.
    HiveMetaHook metaHook = createMetaHook(new Configuration());
    Table allowedTable =
        createTable(Collections.singletonMap("comment", "hello"), Collections.emptyMap());
    metaHook.preAlterTable(allowedTable, new EnvironmentContext());

    Table deniedTable =
        createTable(
            Collections.singletonMap("bq.credentials.key", SECRET_VALUE), Collections.emptyMap());
    MetaException exception =
        assertThrows(
            MetaException.class,
            () -> metaHook.preAlterTable(deniedTable, new EnvironmentContext()));
    assertCreateOrAlterMessage(exception, "[bq.credentials.key]");

    Table deniedSerdeTable =
        createTable(
            Collections.singletonMap("comment", "hello"),
            Collections.singletonMap("bq.access.token", SECRET_VALUE));
    exception =
        assertThrows(
            MetaException.class,
            () -> metaHook.preAlterTable(deniedSerdeTable, new EnvironmentContext()));
    assertCreateOrAlterMessage(exception, "[bq.access.token]");
  }

  @Test
  public void testPreAlterTableKeepsHiveRestrictions() {
    HiveMetaHook metaHook = createMetaHook(new Configuration());
    Table table = createTable(Collections.singletonMap("comment", "hello"), Collections.emptyMap());
    MetaException exception =
        assertThrows(
            MetaException.class,
            () -> metaHook.preAlterTable(table, alterContext("ADDSERDEPROPS")));
    assertThat(exception.getMessage())
        .isEqualTo("ALTER TABLE can not be used for ADDSERDEPROPS to a non-native table ");
  }
}
