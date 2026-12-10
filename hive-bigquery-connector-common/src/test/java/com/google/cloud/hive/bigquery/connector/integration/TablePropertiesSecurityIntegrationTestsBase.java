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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hive.common.util.HiveVersionInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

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

  private static final String NATIVE_TABLE_NAME = "native_table";

  private static final String TEXT_TABLE_NAME = "text_table";

  private static final String STORAGE_HANDLER_REQUIRED_ERROR =
      "The BigQuery connector's input format, output format, and SerDe can only be used by tables"
          + " created with STORED BY"
          + " 'com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler'. Recreate the table"
          + " with that clause.";

  private static final String CREDENTIALS_CHANGED_ERROR =
      "The job configuration's credential settings differ from those when the query was"
          + " compiled, probably because another table in the query sets them as table"
          + " properties: [bq.access.token.provider.fqcn]";

  /** A class that doesn't exist: an error naming it proves the connector used the property. */
  private static final String FAKE_TOKEN_PROVIDER = "com.example.DoesNotExist";

  private static final String HIVE_INPUT_FORMAT = "org.apache.hadoop.hive.ql.io.HiveInputFormat";

  private static final String COMBINE_HIVE_INPUT_FORMAT =
      "org.apache.hadoop.hive.ql.io.CombineHiveInputFormat";

  protected static Stream<Arguments> engineAndInputFormat() {
    return Stream.of(
        Arguments.of("mr", HIVE_INPUT_FORMAT),
        Arguments.of("mr", COMBINE_HIVE_INPUT_FORMAT),
        Arguments.of("tez", HIVE_INPUT_FORMAT),
        Arguments.of("tez", COMBINE_HIVE_INPUT_FORMAT));
  }

  private void initHiveWithInputFormat(String engine, String inputFormat) {
    System.getProperties().setProperty("hive.input.format", inputFormat);
    initHive(engine);
  }

  private static Path createDataDir() throws Exception {
    // A file in the table's directory keeps Hive from skipping the input format for an empty table
    Path location = Files.createTempDirectory("native-table");
    Files.write(location.resolve("data.txt"), "1,hello\n".getBytes(StandardCharsets.UTF_8));
    return location;
  }

  /**
   * Creates a regular (native) Hive table that names the connector's input or output format
   * directly instead of using the storage handler, so none of the storage handler's checks run.
   */
  private void createNativeTable(String inputFormat, String outputFormat) throws Exception {
    runHiveQuery(
        String.join(
            "\n",
            "CREATE EXTERNAL TABLE " + NATIVE_TABLE_NAME + " (",
            HIVE_TEST_TABLE_DDL,
            ")",
            "ROW FORMAT SERDE 'com.google.cloud.hive.bigquery.connector.BigQuerySerDe'",
            "STORED AS INPUTFORMAT '" + inputFormat + "'",
            "OUTPUTFORMAT '" + outputFormat + "'",
            "LOCATION '" + createDataDir().toUri() + "'",
            "TBLPROPERTIES (",
            "  'bq.table'='${project}.${dataset}." + TEST_TABLE_NAME + "',",
            "  'bq.access.token.provider.fqcn'='" + FAKE_TOKEN_PROVIDER + "'",
            ")"));
  }

  /** Creates a regular text table whose table properties set a credential option. */
  private void createTextTableWithCredentialProperty() throws Exception {
    runHiveQuery(
        String.join(
            "\n",
            "CREATE EXTERNAL TABLE " + TEXT_TABLE_NAME + " (",
            HIVE_TEST_TABLE_DDL,
            ")",
            "ROW FORMAT DELIMITED FIELDS TERMINATED BY ','",
            "LOCATION '" + createDataDir().toUri() + "'",
            "TBLPROPERTIES ('bq.access.token.provider.fqcn'='" + FAKE_TOKEN_PROVIDER + "')"));
  }

  /**
   * Hive 1 runs local MapReduce jobs in a child process, so the client only gets a generic error.
   * The connector's message is then only in that process's logs.
   */
  private static boolean isGenericHive1MapReduceError(String engine, String message) {
    return HiveVersionInfo.getVersion().startsWith("1.")
        && engine.equals("mr")
        && message.contains("return code 1 from org.apache.hadoop.hive.ql.exec.mr.MapRedTask")
        && !message.contains(FAKE_TOKEN_PROVIDER);
  }

  private void assertQueryRejected(String engine, String query, String expectedError) {
    Throwable exception = assertThrows(RuntimeException.class, () -> runHiveQuery(query));
    String message = getFullMessage(exception);
    assertTrue(
        message.contains(expectedError) || isGenericHive1MapReduceError(engine, message), message);
    assertFalse(message.contains(FAKE_TOKEN_PROVIDER), message);
  }

  /**
   * Runs a query that also reads a table whose properties set a credential option. The query may
   * succeed (if the other table's properties never reach the connector's configuration, as with
   * Tez, which uses one configuration per vertex) or fail with the connector's error, but the
   * connector must never use the other table's option.
   */
  private void assertQueryDoesNotUseOtherTableCredentials(
      String engine, String query, String expectedError) {
    try {
      runHiveQuery(query);
    } catch (RuntimeException exception) {
      String message = getFullMessage(exception);
      assertTrue(
          message.contains(expectedError) || isGenericHive1MapReduceError(engine, message),
          message);
      assertFalse(message.contains(FAKE_TOKEN_PROVIDER), message);
    }
  }

  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testNativeTableWithConnectorInputFormatIsRejected(String engine) throws Exception {
    initHive(engine);
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    createNativeTable(
        "com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat",
        "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat");
    // Simple fetch (no job)
    assertQueryRejected(
        engine, "SELECT * FROM " + NATIVE_TABLE_NAME, STORAGE_HANDLER_REQUIRED_ERROR);
    // With a job
    assertQueryRejected(
        engine, "SELECT DISTINCT number FROM " + NATIVE_TABLE_NAME, STORAGE_HANDLER_REQUIRED_ERROR);
  }

  /**
   * Reads a connector table and a native table that uses the connector's input format in the same
   * query. With MapReduce, both tables' properties end up in the same job configuration.
   */
  @ParameterizedTest
  @MethodSource("engineAndInputFormat")
  public void testNativeTableWithConnectorInputFormatInUnionIsRejected(
      String engine, String inputFormat) throws Exception {
    initHiveWithInputFormat(engine, inputFormat);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    createNativeTable(
        "com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat",
        "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat");
    String union = "SELECT * FROM (SELECT number FROM %s UNION ALL SELECT number FROM %s) u";
    assertQueryRejected(
        engine,
        String.format(union, TEST_TABLE_NAME, NATIVE_TABLE_NAME),
        STORAGE_HANDLER_REQUIRED_ERROR);
    assertQueryRejected(
        engine,
        String.format(union, NATIVE_TABLE_NAME, TEST_TABLE_NAME),
        STORAGE_HANDLER_REQUIRED_ERROR);
  }

  /**
   * Reads a connector table and a regular text table whose table properties set a credential option
   * in the same query.
   */
  @ParameterizedTest
  @MethodSource("engineAndInputFormat")
  public void testTextTableWithCredentialPropertyInUnion(String engine, String inputFormat)
      throws Exception {
    initHiveWithInputFormat(engine, inputFormat);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    createTextTableWithCredentialProperty();
    String union = "SELECT * FROM (SELECT number FROM %s UNION ALL SELECT number FROM %s) u";
    assertQueryDoesNotUseOtherTableCredentials(
        engine, String.format(union, TEST_TABLE_NAME, TEXT_TABLE_NAME), CREDENTIALS_CHANGED_ERROR);
    assertQueryDoesNotUseOtherTableCredentials(
        engine, String.format(union, TEXT_TABLE_NAME, TEST_TABLE_NAME), CREDENTIALS_CHANGED_ERROR);
  }

  /** Writes to a connector table from a text table whose properties set a credential option. */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testWriteFromTextTableWithCredentialProperty(String engine) throws Exception {
    initHive(engine);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    createTextTableWithCredentialProperty();
    assertQueryDoesNotUseOtherTableCredentials(
        engine,
        String.format(
            "INSERT INTO %s SELECT number, text FROM %s", TEST_TABLE_NAME, TEXT_TABLE_NAME),
        CREDENTIALS_CHANGED_ERROR);
  }

  @Test
  public void testNativeTableWithConnectorOutputFormatIsRejected() throws Exception {
    initHive();
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    createNativeTable(
        "org.apache.hadoop.mapred.TextInputFormat",
        "com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat");
    assertQueryRejected(
        getDefaultExecutionEngine(),
        "INSERT INTO " + NATIVE_TABLE_NAME + " VALUES (1, 'hello')",
        STORAGE_HANDLER_REQUIRED_ERROR);
  }
}
