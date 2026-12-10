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
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.function.Consumer;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Credential, impersonation, and connector-internal options must not be accepted from table or
 * SerDe properties.
 */
public class TablePropertiesSecurityIntegrationTests extends IntegrationTestsBase {

  private static final String SECRET = "not-a-real-secret-value";

  private static final String CREATE_REJECTED =
      "are not allowed on BigQuery tables because they control credentials, impersonation, or"
          + " connector internals";

  private static final String READ_WRITE_REJECTED =
      "has table or SerDe properties that are not allowed for security reasons";

  /** Concatenates the messages of the whole cause chain. */
  static String allMessages(Throwable e) {
    StringBuilder messages = new StringBuilder();
    for (Throwable t = e; t != null; t = t.getCause()) {
      messages.append(t.getMessage()).append('\n');
    }
    return messages.toString();
  }

  /**
   * Changes table metadata without the BigQuery storage handler's metastore hook, the way a direct
   * metastore client (Spark SQL, raw Thrift, ...) would.
   */
  void alterTableWithoutHook(String tableName, Consumer<Table> change) throws Exception {
    HiveMetaStoreClient client = new HiveMetaStoreClient(hive.getHiveConf());
    try {
      Table table = client.getTable("default", tableName);
      change.accept(table);
      client.alter_table("default", tableName, table);
    } finally {
      client.close();
    }
  }

  @Test
  public void testCreateTableWithDeniedTblPropertiesIsRejected() {
    initHive();
    for (String key :
        new String[] {"bq.impersonation.service.account", "mapreduce.lib.hcat.job.info"}) {
      Throwable e =
          assertThrows(
              RuntimeException.class,
              () ->
                  createHiveTable(
                      TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, true, "'" + key + "'='AAAA'", null));
      String messages = allMessages(e);
      assertTrue(messages.contains(CREATE_REJECTED), messages);
      assertTrue(messages.contains("[" + key + "]"), messages);
    }
  }

  @Test
  public void testCreateTableWithDeniedSerdePropertiesIsRejected() {
    initHive();
    Throwable e =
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
                        "WITH SERDEPROPERTIES ('bq.access.token'='" + SECRET + "')",
                        "TBLPROPERTIES ('bq.table'='${project}.${dataset}."
                            + TEST_TABLE_NAME
                            + "')")));
    String messages = allMessages(e);
    assertTrue(messages.contains(CREATE_REJECTED), messages);
    assertTrue(messages.contains("[bq.access.token]"), messages);
  }

  /**
   * Hadoop's Configuration.set() trims property names, so a padded key would act as the real key
   * once Hive copies the table properties into the job configuration.
   */
  @Test
  public void testCreateTableWithWhitespacePaddedKeyIsRejected() {
    initHive();
    Throwable e =
        assertThrows(
            RuntimeException.class,
            () ->
                createHiveTable(
                    TEST_TABLE_NAME,
                    HIVE_TEST_TABLE_DDL,
                    true,
                    "' bq.access.token'='" + SECRET + "'",
                    null));
    String messages = allMessages(e);
    assertTrue(messages.contains(CREATE_REJECTED), messages);
    assertTrue(messages.contains("[ bq.access.token]"), messages);
  }

  /** Same as above, for a padded key written to the metastore directly. */
  @Test
  public void testExistingTableWithWhitespacePaddedKey() throws Exception {
    initHive();
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    alterTableWithoutHook(
        TEST_TABLE_NAME, table -> table.getParameters().put(" bq.access.token", SECRET));
    // The metastore keeps the leading space
    HiveMetaStoreClient client = new HiveMetaStoreClient(hive.getHiveConf());
    try {
      assertTrue(
          client
              .getTable("default", TEST_TABLE_NAME)
              .getParameters()
              .containsKey(" bq.access.token"));
    } finally {
      client.close();
    }
    Throwable e =
        assertThrows(
            RuntimeException.class, () -> runHiveQuery("SELECT * FROM " + TEST_TABLE_NAME));
    String messages = allMessages(e);
    assertTrue(messages.contains(READ_WRITE_REJECTED + ": [ bq.access.token]"), messages);
    assertFalse(messages.contains(SECRET), messages);
  }

  @Test
  public void testAlterTableSetDeniedPropertyIsRejected() {
    initHive();
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    Throwable e =
        assertThrows(
            RuntimeException.class,
            () ->
                runHiveQuery(
                    "ALTER TABLE "
                        + TEST_TABLE_NAME
                        + " SET TBLPROPERTIES ('bq.credentials.key'='"
                        + SECRET
                        + "')"));
    String messages = allMessages(e);
    assertTrue(messages.contains(CREATE_REJECTED), messages);
    assertTrue(messages.contains("[bq.credentials.key]"), messages);
    // Other properties can still be set
    runHiveQuery("ALTER TABLE " + TEST_TABLE_NAME + " SET TBLPROPERTIES ('comment'='hello')");
  }

  /**
   * A table that already has a denied table property (created by an older connector version, or
   * through a direct metastore write) can't be read or written, but can be inspected and fixed.
   */
  @Test
  public void testExistingTableWithDeniedTblProperty() throws Exception {
    initHive();
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    runBqQuery("INSERT `${dataset}." + TEST_TABLE_NAME + "` VALUES (123, 'hello')");
    alterTableWithoutHook(
        TEST_TABLE_NAME, table -> table.getParameters().put("bq.access.token", SECRET));

    String expected =
        READ_WRITE_REJECTED
            + ": [bq.access.token]. Ask an administrator to remove them: ALTER TABLE default."
            + TEST_TABLE_NAME
            + " UNSET TBLPROPERTIES ('bq.access.token')";
    Throwable e =
        assertThrows(
            RuntimeException.class, () -> runHiveQuery("SELECT * FROM " + TEST_TABLE_NAME));
    String messages = allMessages(e);
    assertTrue(messages.contains(expected), messages);
    assertFalse(messages.contains(SECRET), messages);

    e =
        assertThrows(
            RuntimeException.class,
            () -> runHiveQuery("SELECT COUNT(*) FROM " + TEST_TABLE_NAME + " WHERE number > 0"));
    assertTrue(allMessages(e).contains(expected), allMessages(e));

    e =
        assertThrows(
            RuntimeException.class,
            () -> runHiveQuery("INSERT INTO " + TEST_TABLE_NAME + " VALUES (456, 'world')"));
    messages = allMessages(e);
    assertTrue(messages.contains(expected), messages);

    // Inspecting and fixing the table still works
    runHiveQuery("DESCRIBE FORMATTED " + TEST_TABLE_NAME);
    List<Object[]> properties = runHiveQuery("SHOW TBLPROPERTIES " + TEST_TABLE_NAME);
    assertTrue(properties.stream().anyMatch(row -> row[0].equals("bq.access.token")));
    runHiveQuery("ALTER TABLE " + TEST_TABLE_NAME + " UNSET TBLPROPERTIES ('bq.access.token')");

    List<Object[]> rows = runHiveQuery("SELECT * FROM " + TEST_TABLE_NAME);
    assertEquals(1, rows.size());
    assertArrayEquals(new Object[] {123L, "hello"}, rows.get(0));
  }

  /** A table with a denied SerDe property can't be read, but can still be dropped. */
  @Test
  public void testExistingTableWithDeniedSerdeProperty() throws Exception {
    initHive();
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    alterTableWithoutHook(
        TEST_TABLE_NAME,
        table ->
            table
                .getSd()
                .getSerdeInfo()
                .getParameters()
                .put("mapreduce.lib.hcat.job.info", "AAAA"));
    Throwable e =
        assertThrows(
            RuntimeException.class, () -> runHiveQuery("SELECT * FROM " + TEST_TABLE_NAME));
    String messages = allMessages(e);
    assertTrue(
        messages.contains(READ_WRITE_REJECTED + ": [mapreduce.lib.hcat.job.info]"), messages);
    assertTrue(messages.contains("For SERDEPROPERTIES, drop and recreate the table"), messages);
    runHiveQuery("DESCRIBE FORMATTED " + TEST_TABLE_NAME);
    runHiveQuery("DROP TABLE " + TEST_TABLE_NAME);
    assertTrue(runHiveQuery("SHOW TABLES").isEmpty());
  }

  private static final String NATIVE_TABLE_NAME = "native_test";

  private static final String STORAGE_HANDLER_REQUIRED =
      "The BigQuery connector's input format, output format, and SerDe can only be used by tables"
          + " created with STORED BY"
          + " 'com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler'";

  /**
   * Creates a native table (no STORED BY) that names the connector's classes directly, so that none
   * of the storage handler's checks run. The token provider class doesn't exist: a
   * ClassNotFoundException for it would mean the connector used the table property.
   */
  void createNativeTable(String inputFormat, String outputFormat) {
    runHiveQuery(
        String.join(
            "\n",
            "CREATE TABLE " + NATIVE_TABLE_NAME + " (",
            HIVE_TEST_TABLE_DDL,
            ")",
            "ROW FORMAT SERDE 'com.google.cloud.hive.bigquery.connector.BigQuerySerDe'",
            "STORED AS INPUTFORMAT '" + inputFormat + "'",
            "OUTPUTFORMAT '" + outputFormat + "'",
            "TBLPROPERTIES (",
            "  'bq.table'='${project}.${dataset}." + TEST_TABLE_NAME + "',",
            "  'bq.access.token.provider.fqcn'='com.example.DoesNotExist'",
            ")"));
  }

  /** Hive skips reading a native table whose directory is empty, so add a file. */
  void addFileToNativeTable() throws Exception {
    HiveMetaStoreClient client = new HiveMetaStoreClient(hive.getHiveConf());
    try {
      Path location = new Path(client.getTable("default", NATIVE_TABLE_NAME).getSd().getLocation());
      try (java.io.OutputStream out =
          location.getFileSystem(hive.getHiveConf()).create(new Path(location, "data"))) {
        out.write("1\n".getBytes(java.nio.charset.StandardCharsets.UTF_8));
      }
    } finally {
      client.close();
    }
  }

  static void assertStorageHandlerRequired(Throwable e) {
    String messages = allMessages(e);
    assertTrue(messages.contains(STORAGE_HANDLER_REQUIRED), messages);
    assertFalse(messages.contains("com.example.DoesNotExist"), messages);
  }

  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testNativeTableCannotReadThroughConnector(String engine) throws Exception {
    initHive(engine);
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    createNativeTable(
        "com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat",
        "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat");
    addFileToNativeTable();
    // Fetch task
    assertStorageHandlerRequired(
        assertThrows(
            RuntimeException.class, () -> runHiveQuery("SELECT * FROM " + NATIVE_TABLE_NAME)));
    // Map-reduce or Tez job
    assertStorageHandlerRequired(
        assertThrows(
            RuntimeException.class,
            () ->
                runHiveQuery(
                    "SELECT number, COUNT(*) FROM " + NATIVE_TABLE_NAME + " GROUP BY number")));
  }

  @Test
  public void testNativeTableCannotWriteThroughConnector() {
    initHive();
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    createNativeTable(
        "org.apache.hadoop.mapred.TextInputFormat",
        "com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat");
    assertStorageHandlerRequired(
        assertThrows(
            RuntimeException.class,
            () -> runHiveQuery("INSERT INTO " + NATIVE_TABLE_NAME + " VALUES (123, 'hello')")));
  }
}
