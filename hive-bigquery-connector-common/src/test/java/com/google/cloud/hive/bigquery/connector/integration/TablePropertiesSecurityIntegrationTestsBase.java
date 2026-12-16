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

import com.google.cloud.bigquery.TableResult;
import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.reflect.Constructor;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hive.common.util.HiveVersionInfo;
import org.apache.log4j.Level;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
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

  private static boolean isHive2OrLater() {
    return HiveVersionInfo.getVersion().charAt(0) >= '2';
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
    assertFalse(message.contains(value), message);
    // Dropping the table still works
    runHiveQuery("DROP TABLE " + TEST_TABLE_NAME);
  }

  private static final String NATIVE_TABLE_NAME = "native_table";

  private static final String TEXT_TABLE_NAME = "text_table";

  private static final String STORAGE_HANDLER_REQUIRED_ERROR =
      "The BigQuery connector's input format and output format can only be used by tables"
          + " created with STORED BY"
          + " 'com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler'. Recreate the table"
          + " with that clause.";

  private static final String CREDENTIALS_CHANGED_ERROR =
      "The job configuration's credential settings differ from those when the query was"
          + " compiled. Another table in the query may set them as table properties, or the"
          + " HiveServer2 and worker configurations may differ (for example, because the"
          + " settings are in hive.conf.hidden.list). Credential settings in the job"
          + " configuration: [";

  /** A class that doesn't exist: an error naming it proves the connector used the property. */
  private static final String FAKE_TOKEN_PROVIDER = "com.example.DoesNotExist";

  private static final String HIVE_INPUT_FORMAT = "org.apache.hadoop.hive.ql.io.HiveInputFormat";

  private static final String COMBINE_HIVE_INPUT_FORMAT =
      "org.apache.hadoop.hive.ql.io.CombineHiveInputFormat";

  private static final Pattern MAP_RED_TASK_ERROR =
      Pattern.compile(
          "return code [0-9]+ from org\\.apache\\.hadoop\\.hive\\.ql\\.exec\\.mr\\.MapRedTask");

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

  /** Text table properties that set a credential option. */
  private static final String[] CREDENTIAL_PROPERTY = {
    "bq.access.token.provider.fqcn", FAKE_TOKEN_PROVIDER
  };

  /** Text table properties that point the GCS connector at another endpoint. */
  private static final String[] ENDPOINT_PROPERTY = {
    "fs.gs.storage.root.url", "https://example.invalid/"
  };

  private static final String[] CREDENTIAL_AND_ENDPOINT_PROPERTIES = {
    "bq.access.token.provider.fqcn",
    FAKE_TOKEN_PROVIDER,
    "fs.gs.storage.root.url",
    "https://example.invalid/"
  };

  protected static Stream<Arguments> engineInputFormatAndTextTableProperties() {
    return engineAndInputFormat()
        .flatMap(
            arguments ->
                Stream.of(ENDPOINT_PROPERTY, CREDENTIAL_AND_ENDPOINT_PROPERTIES)
                    .map(
                        properties ->
                            Arguments.of(arguments.get()[0], arguments.get()[1], properties)));
  }

  protected static Stream<Arguments> engineAndTextTableProperties() {
    return Stream.of("mr", "tez")
        .flatMap(
            engine ->
                Stream.of(ENDPOINT_PROPERTY, CREDENTIAL_AND_ENDPOINT_PROPERTIES)
                    .map(properties -> Arguments.of(engine, properties)));
  }

  /**
   * Creates a regular text table with one row (123, 'hello'). Its table properties set the given
   * options, plus a credentials digest property that matches the resulting settings. Its input
   * format isn't combined by CombineHiveInputFormat, so that with either input format, Hive passes
   * the same MapReduce job configuration to both tables of a UNION or JOIN.
   */
  private void createTextTable(String... properties) throws Exception {
    Configuration taintedConf = new Configuration(hive.getHiveConf());
    StringBuilder tableProperties = new StringBuilder();
    for (int i = 0; i < properties.length; i += 2) {
      taintedConf.set(properties[i], properties[i + 1]);
      tableProperties.append(String.format("'%s'='%s', ", properties[i], properties[i + 1]));
    }
    tableProperties.append(
        String.format(
            "'%s'='%s', '%s'='%s'",
            CredentialsDigest.DIGEST_KEY,
            CredentialsDigest.compute(taintedConf, CredentialsDigest.Scope.WRITE),
            CredentialsDigest.READ_DIGEST_KEY,
            CredentialsDigest.compute(taintedConf, CredentialsDigest.Scope.READ)));
    Path location = Files.createTempDirectory("text-table");
    Files.write(location.resolve("data.txt"), "123,hello\n".getBytes(StandardCharsets.UTF_8));
    runHiveQuery(
        String.join(
            "\n",
            "CREATE EXTERNAL TABLE " + TEXT_TABLE_NAME + " (",
            HIVE_TEST_TABLE_DDL,
            ")",
            "ROW FORMAT DELIMITED FIELDS TERMINATED BY ','",
            "STORED AS INPUTFORMAT '" + NonCombinableTextInputFormat.class.getName() + "'",
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'",
            "LOCATION '" + location.toUri() + "'",
            "TBLPROPERTIES (" + tableProperties + ")"));
  }

  private boolean logsContain(String s) {
    if (capturedErr != null && capturedErr.toString().contains(s)) {
      return true;
    }
    for (LoggingEvent event : testLogAppender.getLogs()) {
      if (String.valueOf(event.getRenderedMessage()).contains(s)) {
        return true;
      }
      String[] throwable = event.getThrowableStrRep();
      if (throwable != null && String.join("\n", throwable).contains(s)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Checks the error of a query that the connector must have rejected. With MapReduce on Hive 1,
   * the client only gets a generic "return code 1" error, so the connector's error is looked up in
   * the logs.
   */
  private void assertRejectedWith(String engine, Throwable exception, String expectedError) {
    String message = getFullMessage(exception);
    assertFalse(message.contains(FAKE_TOKEN_PROVIDER), message);
    assertFalse(logsContain(FAKE_TOKEN_PROVIDER), "The logs name " + FAKE_TOKEN_PROVIDER);
    if (engine.equals("mr")
        && !message.contains(expectedError)
        && MAP_RED_TASK_ERROR.matcher(message).find()) {
      // A failed MapReduce job submission or task only reaches the client as a return code. The
      // connector's error is in the logs.
      assertTrue(logsContain(expectedError), "The logs don't contain: " + expectedError);
    } else {
      assertTrue(message.contains(expectedError), message);
    }
  }

  // Some Hive versions print a failed MapReduce task's exception to stderr rather than through
  // log4j 1, so stderr is captured too while a query runs.
  private PrintStream originalErr;
  private ByteArrayOutputStream capturedErr;

  private void startLogCapture() {
    initLoggingCapture(Level.ERROR);
    clearLogs();
    if (originalErr == null) {
      originalErr = System.err;
    }
    capturedErr = new ByteArrayOutputStream();
    OutputStream tee =
        new OutputStream() {
          @Override
          public void write(int b) {
            originalErr.write(b);
            capturedErr.write(b);
          }

          @Override
          public void write(byte[] b, int off, int len) {
            originalErr.write(b, off, len);
            capturedErr.write(b, off, len);
          }
        };
    System.setErr(new PrintStream(tee, true));
  }

  @AfterEach
  public void restoreStderr() {
    if (originalErr != null) {
      System.setErr(originalErr);
      originalErr = null;
      capturedErr = null;
    }
  }

  /** Runs a query that must fail with the given connector error. */
  private void assertQueryRejected(String engine, String query, String expectedError) {
    startLogCapture();
    Throwable exception = assertThrows(RuntimeException.class, () -> runHiveQuery(query));
    assertRejectedWith(engine, exception, expectedError);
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
   * Runs a query that reads a connector table and the text table. The query must succeed with the
   * expected rows if the connector table comes first, or with Tez (one configuration per vertex).
   * With MapReduce and the text table first, HiveInputFormat processes the text table first with
   * the shared job configuration, so the connector must refuse to run.
   */
  private void assertTextTableQuery(
      String engine, String query, boolean textTableFirst, List<Long> expectedNumbers) {
    startLogCapture();
    if (engine.equals("mr") && textTableFirst) {
      Throwable exception = assertThrows(RuntimeException.class, () -> runHiveQuery(query));
      assertRejectedWith(engine, exception, CREDENTIALS_CHANGED_ERROR);
    } else {
      List<Object[]> rows = runHiveQuery(query);
      List<Long> numbers =
          rows.stream().map(row -> (Long) row[0]).sorted().collect(Collectors.toList());
      assertEquals(expectedNumbers, numbers, query);
      assertFalse(logsContain(FAKE_TOKEN_PROVIDER), "The logs name " + FAKE_TOKEN_PROVIDER);
    }
  }

  /**
   * Reads a connector table and a regular text table whose table properties change settings that
   * the connector or the GCS connector use (and forge the digest property) in the same query.
   */
  @ParameterizedTest
  @MethodSource("engineInputFormatAndTextTableProperties")
  public void testTextTableInUnionAndJoin(
      String engine, String inputFormat, String[] textTableProperties) throws Exception {
    // Without this, Hive reads the smaller table into a hash table for a map join instead of
    // reading both tables in the same map work
    System.getProperties().setProperty("hive.auto.convert.join", "false");
    initHiveWithInputFormat(engine, inputFormat);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    runBqQuery("INSERT `${dataset}." + TEST_TABLE_NAME + "` VALUES (123, 'hello')");
    createTextTable(textTableProperties);
    String union = "SELECT * FROM (SELECT number FROM %s UNION ALL SELECT number FROM %s) u";
    assertTextTableQuery(
        engine,
        String.format(union, TEST_TABLE_NAME, TEXT_TABLE_NAME),
        false,
        Arrays.asList(123L, 123L));
    assertTextTableQuery(
        engine,
        String.format(union, TEXT_TABLE_NAME, TEST_TABLE_NAME),
        true,
        Arrays.asList(123L, 123L));
    String join = "SELECT a.number FROM %s a JOIN %s b ON a.number = b.number";
    assertTextTableQuery(
        engine, String.format(join, TEST_TABLE_NAME, TEXT_TABLE_NAME), false, Arrays.asList(123L));
    assertTextTableQuery(
        engine, String.format(join, TEXT_TABLE_NAME, TEST_TABLE_NAME), true, Arrays.asList(123L));
  }

  /**
   * Writes to a connector table from such a text table. With MapReduce, Hive copies the input
   * table's properties into the write task's configuration (if not already set), so the connector
   * must refuse to write. Hive 1 doesn't copy them before the record writer is created, and Tez
   * doesn't either, so there the write must succeed.
   */
  @ParameterizedTest
  @MethodSource("engineAndTextTableProperties")
  public void testWriteFromTextTable(String engine, String[] textTableProperties) throws Exception {
    initHive(engine);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    createTextTable(textTableProperties);
    String insert =
        String.format(
            "INSERT INTO %s SELECT number, text FROM %s", TEST_TABLE_NAME, TEXT_TABLE_NAME);
    startLogCapture();
    if (engine.equals("mr") && isHive2OrLater()) {
      Throwable exception = assertThrows(RuntimeException.class, () -> runHiveQuery(insert));
      assertRejectedWith(engine, exception, CREDENTIALS_CHANGED_ERROR);
      TableResult result = runBqQuery("SELECT * FROM `${dataset}." + TEST_TABLE_NAME + "`");
      assertEquals(0, result.getTotalRows());
    } else {
      runHiveQuery(insert);
      assertFalse(logsContain(FAKE_TOKEN_PROVIDER), "The logs name " + FAKE_TOKEN_PROVIDER);
      TableResult result = runBqQuery("SELECT * FROM `${dataset}." + TEST_TABLE_NAME + "`");
      assertEquals(1, result.getTotalRows());
    }
  }

  /**
   * Writes to a connector table and to a text table whose properties change GCS connector and
   * credential settings, in one MapReduce job. When Hive submits the job, it copies every output
   * table's properties into the job configuration (where not set yet), which the write tasks and
   * the output committer then use. The connector must refuse to write, and the committer must not
   * clean up with those settings.
   */
  @Test
  public void testMultiInsertWithOtherOutputTableIsRejectedOnMapReduce() throws Exception {
    initHive("mr");
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    createTextTable(CREDENTIAL_AND_ENDPOINT_PROPERTIES);
    String multiInsert =
        String.join(
            "\n",
            // A source without table properties, so only the output table can set them
            "FROM (SELECT CAST(123 AS BIGINT) AS number, 'hello' AS text) s",
            "INSERT INTO TABLE " + TEST_TABLE_NAME + " SELECT number, text",
            "INSERT INTO TABLE " + TEXT_TABLE_NAME + " SELECT number, text");
    startLogCapture();
    Throwable exception = assertThrows(RuntimeException.class, () -> runHiveQuery(multiInsert));
    assertRejectedWith("mr", exception, CREDENTIALS_CHANGED_ERROR);
    TableResult result = runBqQuery("SELECT * FROM `${dataset}." + TEST_TABLE_NAME + "`");
    assertEquals(0, result.getTotalRows());
  }

  /**
   * Creates a native table that uses the connector's input format and sets " storage_handler" (with
   * a space): Hive then doesn't call the storage handler, but Hadoop's Configuration.set() trims
   * the name when Hive copies it into the job configuration.
   */
  private void createNativeTableWithSpaceInStorageHandlerKey(String... extraProperties)
      throws Exception {
    StringBuilder properties = new StringBuilder();
    for (int i = 0; i < extraProperties.length; i += 2) {
      properties.append(
          String.format("  '%s'='%s',\n", extraProperties[i], extraProperties[i + 1]));
    }
    runHiveQuery(
        String.join(
            "\n",
            "CREATE EXTERNAL TABLE " + NATIVE_TABLE_NAME + " (",
            HIVE_TEST_TABLE_DDL,
            ")",
            "ROW FORMAT SERDE 'com.google.cloud.hive.bigquery.connector.BigQuerySerDe'",
            "STORED AS INPUTFORMAT"
                + " 'com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat'",
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'",
            "LOCATION '" + createDataDir().toUri() + "'",
            "TBLPROPERTIES (",
            properties.toString()
                + "  ' storage_handler'="
                + "'com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler',",
            "  'bq.table'='${project}.${dataset}." + TEST_TABLE_NAME + "',",
            "  'bq.access.token.provider.fqcn'='" + FAKE_TOKEN_PROVIDER + "'",
            ")"));
  }

  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testNativeTableWithSpaceInStorageHandlerKeyIsRejected(String engine)
      throws Exception {
    initHive(engine);
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    createNativeTableWithSpaceInStorageHandlerKey();
    assertQueryRejected(
        engine, "SELECT DISTINCT number FROM " + NATIVE_TABLE_NAME, STORAGE_HANDLER_REQUIRED_ERROR);
  }

  /**
   * Same, after a query on a connector table in the same session: Hive 3 also adds job secrets to
   * the current user's credentials, which must not make the later native table pass.
   */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testNativeTableAfterConnectorTableQueryIsRejected(String engine) throws Exception {
    initHive(engine);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    runBqQuery("INSERT `${dataset}." + TEST_TABLE_NAME + "` VALUES (123, 'hello')");
    // A fetch task and a job on the connector table
    assertEquals(1, runHiveQuery("SELECT * FROM " + TEST_TABLE_NAME).size());
    assertEquals(1, runHiveQuery("SELECT DISTINCT number FROM " + TEST_TABLE_NAME).size());
    createNativeTableWithSpaceInStorageHandlerKey();
    assertQueryRejected(
        engine, "SELECT DISTINCT number FROM " + NATIVE_TABLE_NAME, STORAGE_HANDLER_REQUIRED_ERROR);
    assertQueryRejected(
        engine, "SELECT * FROM " + NATIVE_TABLE_NAME, STORAGE_HANDLER_REQUIRED_ERROR);
  }

  /**
   * A native table can also copy the job properties that the storage handler records, including a
   * digest it computes itself. On Hive 3, the connector relies on job secrets, which table
   * properties can't set. Hive 1 and 2 have no job secrets, so this remains possible there (see the
   * README).
   */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testNativeTableWithForgedJobPropertiesIsRejectedOnHive3(String engine)
      throws Exception {
    Assumptions.assumeTrue(isHive3OrLater(), "Hive 1 and 2 have no job secrets");
    initHive(engine);
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    Configuration taintedConf = new Configuration(hive.getHiveConf());
    taintedConf.set("bq.access.token.provider.fqcn", FAKE_TOKEN_PROVIDER);
    createNativeTableWithSpaceInStorageHandlerKey(
        " bq.connector.credentials.digest",
        CredentialsDigest.compute(taintedConf, CredentialsDigest.Scope.WRITE),
        " bq.connector.read.digest",
        CredentialsDigest.compute(taintedConf, CredentialsDigest.Scope.READ),
        " bq.connector.split.claim",
        "true");
    assertQueryRejected(
        engine, "SELECT DISTINCT number FROM " + NATIVE_TABLE_NAME, STORAGE_HANDLER_REQUIRED_ERROR);
  }

  /** Two connector tables in one map work must both be readable. */
  @ParameterizedTest
  @MethodSource("engineAndInputFormat")
  public void testTwoConnectorTablesInUnion(String engine, String inputFormat) throws Exception {
    initHiveWithInputFormat(engine, inputFormat);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    createExternalTable(
        ANOTHER_TEST_TABLE_NAME, HIVE_ANOTHER_TEST_TABLE_DDL, BIGQUERY_ANOTHER_TEST_TABLE_DDL);
    runBqQuery("INSERT `${dataset}." + TEST_TABLE_NAME + "` VALUES (123, 'hello')");
    runBqQuery(
        "INSERT `${dataset}." + ANOTHER_TEST_TABLE_NAME + "` VALUES (456, 'world'), (789, 'x')");
    List<Object[]> rows =
        runHiveQuery(
            String.format(
                "SELECT * FROM (SELECT number FROM %s UNION ALL SELECT num FROM %s) u",
                TEST_TABLE_NAME, ANOTHER_TEST_TABLE_NAME));
    assertEquals(3, rows.size());
    // The same table twice
    rows =
        runHiveQuery(
            String.format(
                "SELECT * FROM (SELECT number FROM %s UNION ALL SELECT number FROM %s) u",
                TEST_TABLE_NAME, TEST_TABLE_NAME));
    assertEquals(2, rows.size());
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
      assertCreateTableRejected(null, "'" + key + "'='" + SECRET_VALUE + "'", key);
    }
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

  /**
   * Another table in a MapReduce query can place hive.io.filter.expr.serialized, query plan keys,
   * HCatalog job info keys, or a traversal bq.connector.query.id into the shared JobConf. None of
   * these may trigger deserialization or work-dir hijacking (including on a self-join where Hive
   * skips pushFilters).
   */
  @Test
  public void testCrossTableSelfJoinAndWriteIgnoreInjectedFilterPlanHCatAndQueryId()
      throws Exception {
    System.getProperties().setProperty("hive.auto.convert.join", "false");
    initHive("mr");
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    runBqQuery("INSERT `${dataset}." + TEST_TABLE_NAME + "` VALUES (123, 'hello')");

    Path location = Files.createTempDirectory("tainting-text-table");
    Files.write(location.resolve("data.txt"), "123,hello\n".getBytes(StandardCharsets.UTF_8));
    runHiveQuery(
        String.join(
            "\n",
            "CREATE EXTERNAL TABLE " + TEXT_TABLE_NAME + " (",
            HIVE_TEST_TABLE_DDL,
            ")",
            "ROW FORMAT DELIMITED FIELDS TERMINATED BY ','",
            "STORED AS INPUTFORMAT '" + NonCombinableTextInputFormat.class.getName() + "'",
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'",
            "LOCATION '" + location.toUri() + "'",
            "TBLPROPERTIES (",
            "  'hive.io.filter.expr.serialized'='not-valid-kryo',",
            "  'hive.rpc.query.plan'='true',",
            "  'hive.exec.plan'='/nonexistent-evil-plan',",
            "  'has.map.work'='true',",
            "  'mapreduce.lib.hcat.job.info'='not-valid-hcat-input',",
            "  'mapreduce.lib.hcatoutput.info'='not-valid-hcat-output',",
            "  'bq.connector.query.id'='../../evil'",
            ")"));

    // Self-join writing into the tainting text table: checkOutputSpecs copies the text table's
    // filter, plan, and HCatalog keys into the job conf before getSplits runs with tableScan==null.
    runHiveQuery(
        String.join(
            "\n",
            "INSERT INTO " + TEXT_TABLE_NAME,
            "SELECT a.number, b.text FROM " + TEST_TABLE_NAME + " a",
            "JOIN " + TEST_TABLE_NAME + " b ON a.number = b.number"));

    // Common join reading the tainting text table first in the same MR map work
    List<Object[]> rows =
        runHiveQuery(
            String.format(
                "SELECT a.number FROM %s a JOIN %s b ON a.number = b.number",
                TEXT_TABLE_NAME, TEST_TABLE_NAME));
    assertFalse(rows.isEmpty());

    // Writing to the BigQuery table from the tainting text table: getHiveRecordWriter must ignore
    // mapreduce.lib.hcatoutput.info, and HiveUtils.getQueryId must prefer hive.query.id over
    // bq.connector.query.id.
    runHiveQuery(
        String.format(
            "INSERT INTO %s SELECT number, text FROM %s", TEST_TABLE_NAME, TEXT_TABLE_NAME));
    TableResult result = runBqQuery("SELECT * FROM `${dataset}." + TEST_TABLE_NAME + "`");
    assertTrue(result.getTotalRows() >= 2);
  }

  /**
   * A BigQuery view table with table-level viewsEnabled/materialization* properties must work on
   * both MR and Tez across FetchTask, aggregate job, multi-table UNION with a regular BigQuery
   * table, map-only INSERT, and reduce-stage ORDER BY INSERT.
   */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testViewTableWithMaterializationProperties(String engine) {
    System.getProperties().setProperty("viewsEnabled", "false");
    initHive(engine);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    runBqQuery("INSERT `${dataset}." + TEST_TABLE_NAME + "` VALUES (123, 'hello')");
    createOrReplaceLogicalView(dataset, TEST_TABLE_NAME, TEST_VIEW_NAME);
    createHiveTable(
        TEST_VIEW_NAME,
        HIVE_TEST_VIEW_DDL,
        true,
        "'viewsEnabled'='true',"
            + " 'materializationProject'='${project}',"
            + " 'materializationDataset'='${dataset}'",
        null);

    // FetchTask
    List<Object[]> rows = runHiveQuery("SELECT * FROM " + TEST_VIEW_NAME);
    assertArrayEquals(new Object[] {new Object[] {123L, "hello"}}, rows.toArray());

    // MR / Tez job
    rows = runHiveQuery("SELECT number, COUNT(*) FROM " + TEST_VIEW_NAME + " GROUP BY number");
    assertArrayEquals(new Object[] {new Object[] {123L, 1L}}, rows.toArray());

    // Multi-table UNION of a BigQuery view (with table-level view properties) and a regular
    // BigQuery table: MR restores HS2 session read values between tables in the same map work.
    rows =
        runHiveQuery(
            String.format(
                "SELECT * FROM (SELECT number FROM %s UNION ALL SELECT number FROM %s) u",
                TEST_VIEW_NAME, TEST_TABLE_NAME));
    assertEquals(2, rows.size());

    // Destination BigQuery table (write/staging properties must come from cluster/session conf)
    createExternalTable(
        ANOTHER_TEST_TABLE_NAME, HIVE_ANOTHER_TEST_TABLE_DDL, BIGQUERY_ANOTHER_TEST_TABLE_DDL);

    // Map-only INSERT INTO bq_dest SELECT ... FROM bq_view (read and write share MR task conf)
    runHiveQuery(
        String.format(
            "INSERT INTO %s SELECT number, text FROM %s", ANOTHER_TEST_TABLE_NAME, TEST_VIEW_NAME));
    // Reduce-stage INSERT INTO bq_dest SELECT ... FROM bq_view ORDER BY ...
    runHiveQuery(
        String.format(
            "INSERT INTO %s SELECT number, text FROM %s ORDER BY number",
            ANOTHER_TEST_TABLE_NAME, TEST_VIEW_NAME));
    // INSERT INTO bq_dest SELECT ... FROM bq_src
    runHiveQuery(
        String.format(
            "INSERT INTO %s SELECT number, text FROM %s",
            ANOTHER_TEST_TABLE_NAME, TEST_TABLE_NAME));

    TableResult result = runBqQuery("SELECT * FROM `${dataset}." + ANOTHER_TEST_TABLE_NAME + "`");
    assertEquals(3L, result.getTotalRows());
  }

  /**
   * Another table in the query must not inject view/materialization properties into a BigQuery
   * read, nor write-mode or connector hook properties into a BigQuery write.
   */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testOtherTableCannotInjectReadMaterializationOrWriteProperties(String engine)
      throws Exception {
    System.getProperties().setProperty("hive.auto.convert.join", "false");
    initHive(engine);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    runBqQuery("INSERT `${dataset}." + TEST_TABLE_NAME + "` VALUES (123, 'hello')");

    // Tainting text table tries to inject read-only materialization properties
    createTextTable(
        "viewsEnabled",
        "true",
        "materializationProject",
        "attacker-project",
        "materializationDataset",
        "attacker_dataset");
    String union =
        String.format(
            "SELECT * FROM (SELECT number FROM %s UNION ALL SELECT number FROM %s) u",
            TEXT_TABLE_NAME, TEST_TABLE_NAME);
    if (engine.equals("mr")) {
      assertQueryRejected(engine, union, CREDENTIALS_CHANGED_ERROR);
    } else {
      // Tez isolates each UNION branch into its own vertex configuration, so the BigQuery read
      // succeeds without picking up the text table's injected view/materialization properties.
      List<Object[]> rows = runHiveQuery(union);
      List<Long> numbers =
          rows.stream().map(row -> (Long) row[0]).sorted().collect(Collectors.toList());
      assertEquals(Arrays.asList(123L, 123L), numbers);
    }

    String insertIntoText =
        String.format(
            "INSERT INTO %s SELECT number, text FROM %s", TEXT_TABLE_NAME, TEST_TABLE_NAME);
    if (engine.equals("mr") || isHive2OrLater()) {
      // On MR (Hive 1-3), HiveOutputFormatImpl.checkOutputSpecs copies the output text table's
      // properties into the job configuration before split computation. On Hive 2+ Tez,
      // TezTask.build calls checkOutputSpec on the map vertex's JobConf before creating the
      // vertex, so the output text table's properties reach BigQueryInputFormat.getSplits there
      // too.
      assertQueryRejected(engine, insertIntoText, CREDENTIALS_CHANGED_ERROR);
    } else {
      // Hive 1's TezTask.build doesn't call checkOutputSpec, so BigQueryInputFormat never sees
      // the output text table's properties and the insert succeeds.
      runHiveQuery(insertIntoText);
      List<Object[]> rows = runHiveQuery("SELECT number FROM " + TEXT_TABLE_NAME);
      List<Long> numbers =
          rows.stream().map(row -> (Long) row[0]).sorted().collect(Collectors.toList());
      assertEquals(Arrays.asList(123L, 123L), numbers);
    }

    // Tainting text table tries to inject write-only and connector hook properties
    runHiveQuery("DROP TABLE " + TEXT_TABLE_NAME);
    createTextTable(
        "bq.write.method",
        "indirect",
        "bq.temp.gcs.path",
        "gs://attacker-bucket/tmp",
        "bq.write.at.least.once",
        "true",
        "hive.bq.connector.injected.hook",
        "true");
    String insert =
        String.format(
            "INSERT INTO %s SELECT number, text FROM %s", TEST_TABLE_NAME, TEXT_TABLE_NAME);
    if (engine.equals("mr") && isHive2OrLater()) {
      assertQueryRejected(engine, insert, CREDENTIALS_CHANGED_ERROR);
      TableResult result = runBqQuery("SELECT * FROM `${dataset}." + TEST_TABLE_NAME + "`");
      assertEquals(1L, result.getTotalRows());
    } else {
      runHiveQuery(insert);
      TableResult result = runBqQuery("SELECT * FROM `${dataset}." + TEST_TABLE_NAME + "`");
      assertEquals(2L, result.getTotalRows());
    }
  }
}
