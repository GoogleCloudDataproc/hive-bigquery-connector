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
package com.google.cloud.hive.bigquery.connector.integration;

import static com.google.cloud.hive.bigquery.connector.TestUtils.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Constructor;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hive.common.util.HiveVersionInfo;
import org.junit.jupiter.api.Test;

/**
 * Checks that table and SerDe properties can't override credentials, impersonation, or connector
 * internals.
 */
public abstract class TablePropertiesSecurityIntegrationTestsBase extends IntegrationTestsBase {

  private static final String SECRET_VALUE = "fake-test-token-value";

  private static final String CREATE_TABLE_ERROR =
      "are not allowed on BigQuery tables because they control credentials, impersonation, or"
          + " connector internals";

  /**
   * Returns the messages of the exception and its causes. Skips HiveRunner's top-level wrapper,
   * whose message repeats the query text, including the test's own property values.
   */
  private static String getFullMessage(Throwable exception) {
    StringBuilder message = new StringBuilder();
    for (Throwable t = exception; t != null; t = t.getCause()) {
      if (t == exception
          && t.getMessage() != null
          && t.getMessage().startsWith("Failed to executeQuery Hive query")) {
        continue;
      }
      message.append(t.getMessage()).append('\n');
    }
    return message.toString();
  }

  private static boolean isHive3OrLater() {
    return HiveVersionInfo.getVersion().charAt(0) >= '3';
  }

  private void assertCreateTableRejected(
      String serdeProperties, String tableProperties, String key) {
    Throwable exception =
        assertThrows(
            RuntimeException.class,
            () ->
                runHiveQuery(
                    String.join(
                        "\n",
                        "CREATE EXTERNAL TABLE " + TEST_TABLE_NAME + " (",
                        HIVE_TEST_TABLE_DDL,
                        ")",
                        "STORED BY 'com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler'",
                        serdeProperties == null
                            ? ""
                            : "WITH SERDEPROPERTIES (" + serdeProperties + ")",
                        "TBLPROPERTIES (",
                        "  'bq.table'='${project}.${dataset}." + TEST_TABLE_NAME + "'",
                        tableProperties == null ? "" : "," + tableProperties,
                        ")")));
    String message = getFullMessage(exception);
    assertTrue(message.contains(CREATE_TABLE_ERROR), message);
    assertTrue(message.contains("[" + key + "]"), message);
    assertFalse(message.contains(SECRET_VALUE), message);
    // The table must not have been created
    List<Object[]> tables = runHiveQuery("SHOW TABLES");
    assertTrue(tables.stream().noneMatch(row -> TEST_TABLE_NAME.equals(row[0])));
  }

  @Test
  public void testCreateTableWithDeniedTablePropertyIsRejected() {
    initHive();
    assertCreateTableRejected(
        null,
        "'bq.impersonation.service.account'='" + SECRET_VALUE + "'",
        "bq.impersonation.service.account");
  }

  @Test
  public void testCreateTableWithDeniedSerdePropertyIsRejected() {
    initHive();
    assertCreateTableRejected("'bq.access.token'='" + SECRET_VALUE + "'", null, "bq.access.token");
  }

  @Test
  public void testCreateTableWithHCatalogJobInfoIsRejected() {
    initHive();
    assertCreateTableRejected(
        null,
        "'mapreduce.lib.hcat.job.info'='" + SECRET_VALUE + "'",
        "mapreduce.lib.hcat.job.info");
  }

  /** Hadoop's Configuration.set() trims property names, so the space must not bypass the check. */
  @Test
  public void testCreateTableWithDeniedPropertyWithLeadingSpaceIsRejected() {
    initHive();
    assertCreateTableRejected(
        null, "' bq.access.token'='" + SECRET_VALUE + "'", " bq.access.token");
  }

  /**
   * Serialized Kryo filter, query plan, and cluster-only write keys must be rejected on BigQuery
   * tables at CREATE time.
   */
  @Test
  public void testCreateTableWithFilterPlanAndWriteKeysRejected() {
    initHive();
    for (String key :
        new String[] {
          "hive.io.filter.expr.serialized",
          "hive.exec.plan",
          "hive.rpc.query.plan",
          "bq.write.method",
          "bq.temp.gcs.path",
          "bq.write.at.least.once"
        }) {
      assertCreateTableRejected(null, "'" + key + "'='not-valid-kryo'", key);
    }
  }

  /**
   * Sets (or removes, if the value is null) a table property directly in the metastore, without
   * going through the storage handler's metahook. This simulates a table created before the fix, or
   * written by a client that doesn't run metahooks (for example Spark SQL or the metastore Thrift
   * API).
   */
  protected void setTablePropertyBypassingMetahook(String tableName, String key, String value)
      throws Exception {
    HiveConf hiveConf = hive.getHiveConf();
    // A client built without a hook loader doesn't call any metahook. The constructor takes a
    // HiveConf in Hive 1 and 2, and a Configuration in Hive 3.
    HiveMetaStoreClient client = null;
    for (Constructor<?> constructor : HiveMetaStoreClient.class.getConstructors()) {
      Class<?>[] parameterTypes = constructor.getParameterTypes();
      if (parameterTypes.length == 1 && parameterTypes[0].isAssignableFrom(HiveConf.class)) {
        client = (HiveMetaStoreClient) constructor.newInstance(hiveConf);
        break;
      }
    }
    if (client == null) {
      throw new IllegalStateException("No suitable HiveMetaStoreClient constructor found");
    }
    try {
      Table table = client.getTable("default", tableName);
      if (value == null) {
        table.getParameters().remove(key);
      } else {
        table.getParameters().put(key, value);
      }
      client.alter_table("default", tableName, table);
    } finally {
      client.close();
    }
  }

  @Test
  public void testExistingTableWithDeniedProperty() throws Exception {
    initHive();
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    runBqQuery("INSERT `${dataset}." + TEST_TABLE_NAME + "` VALUES (123, 'hello')");
    setTablePropertyBypassingMetahook(TEST_TABLE_NAME, "bq.access.token", SECRET_VALUE);

    // Reads and writes are rejected at query compile time. Hive 1 and 2 don't allow any ALTER TABLE
    // on non-native tables, so the error doesn't suggest one there.
    String expectedError =
        "BigQuery table default."
            + TEST_TABLE_NAME
            + " has table or SerDe properties that are not allowed for security reasons:"
            + " [bq.access.token]. "
            + (isHive3OrLater()
                ? "Ask an administrator to remove them: ALTER TABLE default."
                    + TEST_TABLE_NAME
                    + " UNSET TBLPROPERTIES ('bq.access.token')"
                : "Credential and impersonation options must be set in the cluster configuration."
                    + " This version of Hive doesn't allow ALTER TABLE on BigQuery tables");
    Throwable exception =
        assertThrows(
            RuntimeException.class, () -> runHiveQuery("SELECT * FROM " + TEST_TABLE_NAME));
    String message = getFullMessage(exception);
    assertTrue(message.contains(expectedError), message);
    assertFalse(message.contains(SECRET_VALUE), message);
    exception =
        assertThrows(
            RuntimeException.class,
            () -> runHiveQuery("INSERT INTO " + TEST_TABLE_NAME + " VALUES (456, 'world')"));
    message = getFullMessage(exception);
    assertTrue(message.contains(expectedError), message);
    assertFalse(message.contains(SECRET_VALUE), message);

    // Metadata operations still work, so the table can be fixed
    List<Object[]> describeRows = runHiveQuery("DESCRIBE " + TEST_TABLE_NAME);
    assertEquals(2, describeRows.size());
    List<Object[]> properties = runHiveQuery("SHOW TBLPROPERTIES " + TEST_TABLE_NAME);
    assertTrue(
        properties.stream().anyMatch(row -> String.valueOf(row[0]).contains("bq.access.token")),
        properties.stream().map(Arrays::toString).collect(Collectors.joining(", ")));
    String unset = "ALTER TABLE " + TEST_TABLE_NAME + " UNSET TBLPROPERTIES ('bq.access.token')";
    if (isHive3OrLater()) {
      runHiveQuery(unset);
    } else {
      exception = assertThrows(RuntimeException.class, () -> runHiveQuery(unset));
      message = getFullMessage(exception);
      assertTrue(
          message.contains("ALTER TABLE cannot be used for a non-native table " + TEST_TABLE_NAME),
          message);
      setTablePropertyBypassingMetahook(TEST_TABLE_NAME, "bq.access.token", null);
    }

    // Once the property is removed, the table can be read again
    List<Object[]> rows = runHiveQuery("SELECT * FROM " + TEST_TABLE_NAME);
    assertEquals(1, rows.size());
    assertEquals(123L, rows.get(0)[0]);
    assertEquals("hello", rows.get(0)[1]);
  }

  @Test
  public void testExistingTableWithHCatalogJobInfo() throws Exception {
    // Not a valid serialized object: the read must fail before anything tries to deserialize it
    assertReadRejectedForExistingTable(
        "mapreduce.lib.hcat.job.info", "AAAA", "[mapreduce.lib.hcat.job.info]");
  }

  /**
   * Hadoop's Configuration.set() trims property names, so Hive would copy these into the job
   * configuration as the real keys.
   */
  @Test
  public void testExistingTableWithDeniedPropertyWithLeadingSpace() throws Exception {
    assertReadRejectedForExistingTable(" bq.access.token", SECRET_VALUE, "[ bq.access.token]");
  }

  @Test
  public void testExistingTableWithHCatalogJobInfoWithLeadingSpace() throws Exception {
    assertReadRejectedForExistingTable(
        " mapreduce.lib.hcat.job.info", "AAAA", "[ mapreduce.lib.hcat.job.info]");
  }

  /**
   * Serialized Kryo filter keys must be rejected when reading an existing BigQuery table modified
   * directly in the metastore.
   */
  @Test
  public void testExistingTableWithFilterKeyRejected() throws Exception {
    assertReadRejectedForExistingTable(
        "hive.io.filter.expr.serialized", "not-valid-kryo", "[hive.io.filter.expr.serialized]");
  }

  private void assertReadRejectedForExistingTable(String key, String value, String expectedKeys)
      throws Exception {
    initHive();
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    setTablePropertyBypassingMetahook(TEST_TABLE_NAME, key, value);
    Throwable exception =
        assertThrows(
            RuntimeException.class, () -> runHiveQuery("SELECT * FROM " + TEST_TABLE_NAME));
    String message = getFullMessage(exception);
    assertTrue(
        message.contains(
            "has table or SerDe properties that are not allowed for security reasons: "
                + expectedKeys),
        message);
    assertFalse(message.contains(SECRET_VALUE), message);
    // Dropping the table still works
    runHiveQuery("DROP TABLE " + TEST_TABLE_NAME);
  }
}
