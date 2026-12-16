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

  private static final Pattern MAP_RED_TASK_ERROR =
      Pattern.compile(
          "return code [0-9]+ from org\\.apache\\.hadoop\\.hive\\.ql\\.exec\\.mr\\.MapRedTask");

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
   * the same MapReduce job configuration to both tables.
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
            "'%s'='%s'",
            CredentialsDigest.DIGEST_KEY,
            CredentialsDigest.compute(taintedConf, CredentialsDigest.Scope.WRITE)));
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
   * Another table in a MapReduce write query can place HCatalog output job info or a traversal
   * bq.connector.query.id into the shared JobConf. Writing to a BigQuery table must ignore
   * mapreduce.lib.hcatoutput.info in getHiveRecordWriter and prefer hive.query.id over
   * bq.connector.query.id.
   */
  @Test
  public void testWriteFromTaintingTextTableIgnoresInjectedHCatAndQueryId() throws Exception {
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

    runHiveQuery(
        String.format(
            "INSERT INTO %s SELECT number, text FROM %s", TEST_TABLE_NAME, TEXT_TABLE_NAME));
    TableResult result = runBqQuery("SELECT * FROM `${dataset}." + TEST_TABLE_NAME + "`");
    assertTrue(result.getTotalRows() >= 2);
  }

  /**
   * Another table in the query must not inject write-mode, staging, or connector hook properties
   * into a BigQuery write.
   */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testOtherTableCannotInjectWriteProperties(String engine) throws Exception {
    initHive(engine);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    runBqQuery("INSERT `${dataset}." + TEST_TABLE_NAME + "` VALUES (123, 'hello')");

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
