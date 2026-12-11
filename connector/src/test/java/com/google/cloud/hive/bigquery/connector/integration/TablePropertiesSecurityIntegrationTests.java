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
import java.util.stream.Stream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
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
      "The BigQuery connector's input format and output format can only be used by tables"
          + " created with STORED BY"
          + " 'com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler'. Recreate the table"
          + " with that clause.";

  private static final String CREDENTIALS_CHANGED =
      "The job configuration's credential settings differ from those when the query was"
          + " compiled. Another table in the query may set them as table properties, or the"
          + " HiveServer2 and worker configurations may differ (for example, because the settings"
          + " are in hive.conf.hidden.list). Credential settings in the job configuration: [";

  /**
   * Creates a native table (no STORED BY) that names the connector's classes directly, so that none
   * of the storage handler's checks run. The token provider class doesn't exist: a
   * ClassNotFoundException for it would mean the connector used the table property.
   */
  void createNativeTable(String inputFormat, String outputFormat, String extraProperties) {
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
            extraProperties,
            "  'bq.access.token.provider.fqcn'='com.example.DoesNotExist'",
            ")"));
  }

  void createNativeTable(String inputFormat, String outputFormat) {
    createNativeTable(inputFormat, outputFormat, "");
  }

  /** Hive skips reading a native table whose directory is empty, so add a file. */
  void addFileToNativeTable() throws Exception {
    addFileToTable(NATIVE_TABLE_NAME, "1\n");
  }

  void addFileToTable(String tableName, String content) throws Exception {
    HiveMetaStoreClient client = new HiveMetaStoreClient(hive.getHiveConf());
    try {
      Path location = new Path(client.getTable("default", tableName).getSd().getLocation());
      try (java.io.OutputStream out =
          location.getFileSystem(hive.getHiveConf()).create(new Path(location, "data"))) {
        out.write(content.getBytes(java.nio.charset.StandardCharsets.UTF_8));
      }
    } finally {
      client.close();
    }
  }

  /**
   * Asserts that the query fails with exactly the given connector error (and nothing else). On
   * MapReduce, Hive doesn't include task errors in the query's exception, so the logs are checked
   * too.
   */
  void assertQueryFails(String query, String expectedMessage) {
    List<String> logs = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
    // Hadoop and Hive log task errors through log4j 1 in these tests (see log4j.xml).
    org.apache.log4j.AppenderSkeleton appender =
        new org.apache.log4j.AppenderSkeleton() {
          @Override
          protected void append(org.apache.log4j.spi.LoggingEvent event) {
            StringBuilder entry = new StringBuilder(String.valueOf(event.getMessage()));
            if (event.getThrowableInformation() != null) {
              entry
                  .append('\n')
                  .append(allMessages(event.getThrowableInformation().getThrowable()));
            }
            logs.add(entry.toString());
          }

          @Override
          public void close() {}

          @Override
          public boolean requiresLayout() {
            return false;
          }
        };
    org.apache.log4j.Logger.getRootLogger().addAppender(appender);
    // Some task errors are only printed with printStackTrace, so capture stdout and stderr too.
    java.io.PrintStream originalOut = System.out;
    java.io.PrintStream originalErr = System.err;
    java.io.ByteArrayOutputStream printed = new java.io.ByteArrayOutputStream();
    System.setOut(teeTo(originalOut, printed));
    System.setErr(teeTo(originalErr, printed));
    Throwable e;
    try {
      e = assertThrows(RuntimeException.class, () -> runHiveQuery(query));
    } finally {
      System.setOut(originalOut);
      System.setErr(originalErr);
      org.apache.log4j.Logger.getRootLogger().removeAppender(appender);
    }
    synchronized (printed) {
      logs.add(new String(printed.toByteArray(), java.nio.charset.StandardCharsets.UTF_8));
    }
    String messages = allMessages(e) + String.join("\n", logs);
    assertTrue(messages.contains(expectedMessage), query + "\n" + messages);
    assertFalse(messages.contains("com.example.DoesNotExist"), query + "\n" + messages);
  }

  private static java.io.PrintStream teeTo(
      java.io.PrintStream original, java.io.ByteArrayOutputStream copy) {
    return new java.io.PrintStream(
        new java.io.OutputStream() {
          @Override
          public void write(int b) {
            original.write(b);
            synchronized (copy) {
              copy.write(b);
            }
          }
        },
        true);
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
    assertQueryFails("SELECT * FROM " + NATIVE_TABLE_NAME, STORAGE_HANDLER_REQUIRED);
    // Map-reduce or Tez job
    assertQueryFails(
        "SELECT number, COUNT(*) FROM " + NATIVE_TABLE_NAME + " GROUP BY number",
        STORAGE_HANDLER_REQUIRED);
  }

  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testNativeTableCannotWriteThroughConnector(String engine) {
    initHive(engine);
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    createNativeTable(
        "org.apache.hadoop.mapred.TextInputFormat",
        "com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat");
    assertQueryFails(
        "INSERT INTO " + NATIVE_TABLE_NAME + " VALUES (123, 'hello')", STORAGE_HANDLER_REQUIRED);
  }

  /**
   * A native table with a " storage_handler" table property: Hive checks the untrimmed key, so it
   * treats the table as native and never calls the storage handler, but Hadoop trims the key when
   * Hive copies the table properties into the job configuration.
   */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testNativeTableWithPaddedStorageHandlerProperty(String engine) throws Exception {
    initHive(engine);
    createConnectorTableWithData();
    createNativeTable(
        "com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat",
        "com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat",
        "  ' storage_handler'='com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler',");
    addFileToNativeTable();
    assertQueryFails("SELECT * FROM " + NATIVE_TABLE_NAME, STORAGE_HANDLER_REQUIRED);
    assertQueryFails(
        "SELECT number, COUNT(*) FROM " + NATIVE_TABLE_NAME + " GROUP BY number",
        STORAGE_HANDLER_REQUIRED);
    assertQueryFails(union(TEST_TABLE_NAME, NATIVE_TABLE_NAME), STORAGE_HANDLER_REQUIRED);
    assertQueryFails(union(NATIVE_TABLE_NAME, TEST_TABLE_NAME), STORAGE_HANDLER_REQUIRED);
    assertQueryFails(
        "INSERT INTO " + NATIVE_TABLE_NAME + " VALUES (123, 'hello')", STORAGE_HANDLER_REQUIRED);
  }

  private static final String TEXT_TABLE_NAME = "text_test";

  protected static Stream<Arguments> engineAndInputFormat() {
    return Stream.of(
        Arguments.of("mr", "org.apache.hadoop.hive.ql.io.CombineHiveInputFormat"),
        Arguments.of("mr", "org.apache.hadoop.hive.ql.io.HiveInputFormat"),
        Arguments.of("tez", "org.apache.hadoop.hive.ql.io.HiveInputFormat"));
  }

  void initHiveWithInputFormat(String engine, String inputFormat) {
    hive.setHiveConfValue("hive.input.format", inputFormat);
    hive.setHiveConfValue("hive.tez.input.format", inputFormat);
    initHive(engine);
  }

  /** A legitimate connector table with one row. */
  void createConnectorTableWithData() {
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    runBqQuery("INSERT `${dataset}." + TEST_TABLE_NAME + "` VALUES (123, 'hello')");
  }

  static String union(String first, String second) {
    return String.format(
        "SELECT number, text FROM (SELECT number, text FROM %s UNION ALL"
            + " SELECT number, text FROM %s) u",
        first, second);
  }

  static String join(String first, String second) {
    return String.format(
        "SELECT a.number, b.text FROM %s a JOIN %s b ON a.number = b.number", first, second);
  }

  /**
   * Hive reuses one job configuration for all the tables a map work reads, and only ever adds
   * properties to it. A connector table read in the same query must not lend its proof of the
   * storage handler to a native table that uses the connector's input format.
   */
  @ParameterizedTest
  @MethodSource("engineAndInputFormat")
  public void testNativeTableCannotReadThroughConnectorInUnion(String engine, String inputFormat)
      throws Exception {
    initHiveWithInputFormat(engine, inputFormat);
    createConnectorTableWithData();
    createNativeTable(
        "com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat",
        "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat");
    addFileToNativeTable();
    assertQueryFails(union(TEST_TABLE_NAME, NATIVE_TABLE_NAME), STORAGE_HANDLER_REQUIRED);
    assertQueryFails(union(NATIVE_TABLE_NAME, TEST_TABLE_NAME), STORAGE_HANDLER_REQUIRED);
  }

  /**
   * Text table properties that other tables in a query could use to change the connector's
   * settings. One variant only sets a GCS connector endpoint (which the connector didn't check
   * before), the other also sets a credential option.
   */
  private static final String[][] TAINTING_PROPERTIES = {
    {"fs.gs.storage.root.url", "http://127.0.0.1:1/"},
    {
      "bq.access.token.provider.fqcn",
      "com.example.DoesNotExist",
      "fs.gs.storage.root.url",
      "http://127.0.0.1:1/"
    }
  };

  /**
   * Creates a plain text table with the given table properties, and tries to forge the digest the
   * connector records at compile time. Its input format isn't combinable, so with
   * CombineHiveInputFormat it still shares the job configuration with the connector table during
   * split computation.
   */
  void createTaintingTextTable(String[] keyValues) throws Exception {
    runHiveQuery("DROP TABLE IF EXISTS " + TEXT_TABLE_NAME);
    org.apache.hadoop.hive.conf.HiveConf forgedConf =
        new org.apache.hadoop.hive.conf.HiveConf(hive.getHiveConf());
    StringBuilder properties = new StringBuilder();
    for (int i = 0; i < keyValues.length; i += 2) {
      forgedConf.set(keyValues[i], keyValues[i + 1]);
      properties.append(String.format("'%s'='%s', ", keyValues[i], keyValues[i + 1]));
    }
    String forgedDigest =
        com.google.cloud.hive.bigquery.connector.config.CredentialsDigest.compute(
            forgedConf,
            com.google.cloud.hive.bigquery.connector.config.CredentialsDigest.Scope.CREDENTIALS);
    runHiveQuery(
        String.join(
            "\n",
            "CREATE TABLE " + TEXT_TABLE_NAME + " (",
            HIVE_TEST_TABLE_DDL,
            ")",
            "STORED AS INPUTFORMAT '" + NonCombinableTextInputFormat.class.getName() + "'",
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'",
            "TBLPROPERTIES (",
            properties + "'bq.connector.credentials.digest'='" + forgedDigest + "'",
            ")"));
    addFileToTable(TEXT_TABLE_NAME, "123\u0001hello\n");
  }

  /**
   * Same as above, for a plain text table whose properties change settings for the connector's
   * table in the same query. Each query either fails with the connector's error, or succeeds
   * because the text table's properties never reached the connector (in which case it returns the
   * expected rows).
   */
  @ParameterizedTest
  @MethodSource("engineAndInputFormat")
  public void testOtherTableCannotSetCredentialsForReads(String engine, String inputFormat)
      throws Exception {
    // Also covers a common (reduce-side) join, where both tables are read by the same map work.
    hive.setHiveConfValue("hive.auto.convert.join", "false");
    initHiveWithInputFormat(engine, inputFormat);
    createConnectorTableWithData();
    // On MapReduce, the text table taints the shared job configuration when its split group is
    // computed before the connector table's. Tez computes each table's splits separately.
    boolean taintsWhenFirst = engine.equals("mr");
    String[][] queries = {
      {union(TEST_TABLE_NAME, TEXT_TABLE_NAME), "false", "2"},
      {union(TEXT_TABLE_NAME, TEST_TABLE_NAME), "true", "2"},
      {join(TEST_TABLE_NAME, TEXT_TABLE_NAME), "false", "1"},
      {join(TEXT_TABLE_NAME, TEST_TABLE_NAME), "true", "1"}
    };
    for (String[] tainting : TAINTING_PROPERTIES) {
      createTaintingTextTable(tainting);
      for (String[] query : queries) {
        if (taintsWhenFirst && Boolean.parseBoolean(query[1])) {
          assertQueryFails(query[0], CREDENTIALS_CHANGED);
        } else {
          assertEquals(Integer.parseInt(query[2]), runHiveQuery(query[0]).size(), query[0]);
        }
      }
    }
  }

  /** Writes to a connector table must not use settings from a table being read. */
  @ParameterizedTest
  @MethodSource("engineAndInputFormat")
  public void testOtherTableCannotSetCredentialsForWrites(String engine, String inputFormat)
      throws Exception {
    initHiveWithInputFormat(engine, inputFormat);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    String insert =
        "INSERT INTO "
            + TEST_TABLE_NAME
            + " SELECT number, text FROM "
            + TEXT_TABLE_NAME
            + " WHERE number > 0";
    long expectedRows = 0;
    for (String[] tainting : TAINTING_PROPERTIES) {
      createTaintingTextTable(tainting);
      // The text table can only fill in settings missing from the write task's configuration,
      // and the output table's digest (a job property) overrides the forged one. On MapReduce,
      // the text table's settings reach the write task, so the write fails. On Tez they don't, so
      // it succeeds with the cluster's settings.
      if (engine.equals("mr")) {
        assertQueryFails(insert, CREDENTIALS_CHANGED);
      } else {
        runHiveQuery(insert);
        expectedRows++;
      }
      assertEquals(
          expectedRows,
          runBqQuery("SELECT COUNT(*) FROM `${dataset}." + TEST_TABLE_NAME + "`")
              .getValues()
              .iterator()
              .next()
              .get(0)
              .getLongValue());
    }
  }

  /**
   * A native table with a " storage_handler" table property that also forges the digest of its own
   * credential settings, which the connector used to keep in the job configuration.
   */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testNativeTableWithPaddedStorageHandlerPropertyAndForgedDigest(String engine)
      throws Exception {
    initHive(engine);
    createConnectorTableWithData();
    org.apache.hadoop.hive.conf.HiveConf forgedConf =
        new org.apache.hadoop.hive.conf.HiveConf(hive.getHiveConf());
    com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler.setGCSAccessTokenProvider(
        forgedConf);
    forgedConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    String forgedDigest =
        com.google.cloud.hive.bigquery.connector.config.CredentialsDigest.compute(
            forgedConf,
            com.google.cloud.hive.bigquery.connector.config.CredentialsDigest.Scope.CREDENTIALS);
    createNativeTable(
        "com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat",
        "com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat",
        "  ' storage_handler'='com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler',"
            + " 'bq.connector.credentials.digest'='"
            + forgedDigest
            + "',");
    addFileToNativeTable();
    assertQueryFails("SELECT * FROM " + NATIVE_TABLE_NAME, STORAGE_HANDLER_REQUIRED);
    assertQueryFails(
        "SELECT number, COUNT(*) FROM " + NATIVE_TABLE_NAME + " GROUP BY number",
        STORAGE_HANDLER_REQUIRED);
  }

  /**
   * On MapReduce, the storage handler also sets its committer for stages that only read BigQuery
   * tables (here, the join stage before the final sort and write). Those stages have no write
   * digest and must still commit.
   */
  @Test
  public void testMultiStageMapReduceWrite() {
    hive.setHiveConfValue("hive.auto.convert.join", "false");
    initHive("mr");
    createConnectorTableWithData();
    createExternalTable(
        ANOTHER_TEST_TABLE_NAME, HIVE_ANOTHER_TEST_TABLE_DDL, BIGQUERY_ANOTHER_TEST_TABLE_DDL);
    runHiveQuery(
        String.join(
            "\n",
            "INSERT INTO " + ANOTHER_TEST_TABLE_NAME,
            "SELECT a.number, b.text FROM " + TEST_TABLE_NAME + " a",
            "JOIN " + TEST_TABLE_NAME + " b ON a.number = b.number",
            "ORDER BY a.number"));
    assertEquals(
        1L,
        runBqQuery("SELECT COUNT(*) FROM `${dataset}." + ANOTHER_TEST_TABLE_NAME + "`")
            .getValues()
            .iterator()
            .next()
            .get(0)
            .getLongValue());
  }

  /**
   * Serialized Kryo filter and query plan keys must be rejected on BigQuery tables both at CREATE
   * time and when reading an existing table modified directly in the metastore.
   */
  @Test
  public void testCreateAndReadTableWithFilterAndPlanKeysRejected() throws Exception {
    initHive();
    for (String key :
        new String[] {"hive.io.filter.expr.serialized", "hive.exec.plan", "hive.rpc.query.plan"}) {
      Throwable e =
          assertThrows(
              RuntimeException.class,
              () ->
                  createHiveTable(
                      TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, true, "'" + key + "'='payload'", null));
      String messages = allMessages(e);
      assertTrue(messages.contains(CREATE_REJECTED), messages);
      assertTrue(messages.contains("[" + key + "]"), messages);
    }

    // Direct metastore write bypassing the MetaHook: FetchTask must reject before deserializing
    createConnectorTableWithData();
    alterTableWithoutHook(
        TEST_TABLE_NAME,
        table -> table.getParameters().put("hive.io.filter.expr.serialized", "not-valid-kryo"));
    Throwable e =
        assertThrows(
            RuntimeException.class, () -> runHiveQuery("SELECT * FROM " + TEST_TABLE_NAME));
    String messages = allMessages(e);
    assertTrue(
        messages.contains(READ_WRITE_REJECTED + ": [hive.io.filter.expr.serialized]"), messages);
  }

  /**
   * On MapReduce, another table in the same query can place hive.io.filter.expr.serialized or plan
   * keys into the shared JobConf (via checkOutputSpecs or earlier split computation). On a
   * self-join Hive skips pushFilters, so BigQueryStorageHandler must clear the filter key and
   * BigQueryInputSplit must not deserialize plans via Utilities.getMapWork.
   */
  @Test
  public void testCrossTableSelfJoinFilterAndPlanKeysDoNotDeserialize() throws Exception {
    hive.setHiveConfValue("hive.auto.convert.join", "false");
    initHive("mr");
    createConnectorTableWithData();
    runHiveQuery(
        String.join(
            "\n",
            "CREATE TABLE " + TEXT_TABLE_NAME + " (",
            HIVE_TEST_TABLE_DDL,
            ")",
            "STORED AS INPUTFORMAT '" + NonCombinableTextInputFormat.class.getName() + "'",
            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'",
            "TBLPROPERTIES (",
            "  'hive.io.filter.expr.serialized'='not-valid-kryo',",
            "  'hive.rpc.query.plan'='true',",
            "  'hive.exec.plan'='/nonexistent-evil-plan',",
            "  'has.map.work'='true'",
            ")"));
    addFileToTable(TEXT_TABLE_NAME, "123\u0001hello\n");

    // Self-join writing into the tainting text table: checkOutputSpecs copies the text table's
    // filter & plan keys into the job conf before getSplits runs with tableScan == null.
    runHiveQuery(
        String.join(
            "\n",
            "INSERT INTO " + TEXT_TABLE_NAME,
            "SELECT a.number, b.text FROM " + TEST_TABLE_NAME + " a",
            "JOIN " + TEST_TABLE_NAME + " b ON a.number = b.number"));

    // Common join reading the tainting text table first in the same MR map work
    List<Object[]> rows = runHiveQuery(join(TEXT_TABLE_NAME, TEST_TABLE_NAME));
    assertFalse(rows.isEmpty());
  }

  /**
   * A BigQuery view table with its own viewsEnabled/materialization* table properties and a
   * destination BigQuery table with table-level write properties must work on both MR and Tez
   * (including FetchTask, aggregate jobs, and reduce-side indirect writes).
   */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testViewTableWithMaterializationPropertiesAndIndirectWrite(String engine) {
    hive.setHiveConfValue("viewsEnabled", "false");
    initHive(engine);
    createConnectorTableWithData();
    createOrReplaceLogicalView(dataset, TEST_TABLE_NAME, TEST_VIEW_NAME);
    createHiveTable(
        TEST_VIEW_NAME,
        HIVE_TEST_VIEW_DDL,
        true,
        "'viewsEnabled'='true',"
            + " 'materializationProject'='${project}',"
            + " 'materializationDataset'='${dataset}'",
        null);

    // Fetch task (copyTableJobPropertiesToConf)
    List<Object[]> rows = runHiveQuery("SELECT * FROM " + TEST_VIEW_NAME);
    assertArrayEquals(new Object[] {new Object[] {123L, "hello"}}, rows.toArray());

    // Full MR / Tez job (copyTablePropertiesToConf + getRecordReader)
    rows = runHiveQuery("SELECT number, COUNT(*) FROM " + TEST_VIEW_NAME + " GROUP BY number");
    assertArrayEquals(new Object[] {new Object[] {123L, 1L}}, rows.toArray());

    // Write from the view table into a BigQuery table that sets bq.write.method=indirect and a
    // table-level bq.temp.gcs.path (session bq.temp.gcs.path wins on fill-only write overlay).
    // ORDER BY forces a reduce stage on MR to exercise GCSConnectorAccessTokenProvider there too.
    createBqTable(ANOTHER_TEST_TABLE_NAME, BIGQUERY_ANOTHER_TEST_TABLE_DDL);
    createHiveTable(
        ANOTHER_TEST_TABLE_NAME,
        HIVE_ANOTHER_TEST_TABLE_DDL,
        true,
        "'bq.write.method'='indirect', 'bq.temp.gcs.path'='gs://unused-table-bucket/tmp'",
        null);
    runHiveQuery(
        "INSERT INTO "
            + ANOTHER_TEST_TABLE_NAME
            + " SELECT number, text FROM "
            + TEST_VIEW_NAME
            + " ORDER BY number");
    assertEquals(
        1L,
        runBqQuery("SELECT COUNT(*) FROM `${dataset}." + ANOTHER_TEST_TABLE_NAME + "`")
            .getValues()
            .iterator()
            .next()
            .get(0)
            .getLongValue());
  }

  /**
   * Another table in the query must not inject materialization properties into a BigQuery read on
   * either MapReduce or Tez.
   */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testOtherTableCannotInjectMaterializationProperties(String engine) throws Exception {
    hive.setHiveConfValue("hive.auto.convert.join", "false");
    initHive(engine);
    createConnectorTableWithData();
    createTaintingTextTable(
        new String[] {
          "viewsEnabled",
          "true",
          "materializationProject",
          "attacker-project",
          "materializationDataset",
          "attacker_dataset"
        });

    // Map-only INSERT INTO text_table SELECT ... FROM bq_table: checkOutputSpecs (MR) and
    // TezTask.checkOutputSpec (Tez) copy text_table's properties before BigQuery splits/readers.
    assertQueryFails(
        "INSERT INTO " + TEXT_TABLE_NAME + " SELECT number, text FROM " + TEST_TABLE_NAME,
        CREDENTIALS_CHANGED);

    // On MR, reading text_table before bq_table in the same map work also taints newjob.
    if (engine.equals("mr")) {
      assertQueryFails(union(TEXT_TABLE_NAME, TEST_TABLE_NAME), CREDENTIALS_CHANGED);
    }
  }

  /**
   * Another table in the query must not inject connector hook properties (rejected by digest) or
   * divert the write method / temp GCS path (ignored because writers and committers use the
   * HiveServer2-resolved values in JobDetails).
   */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE)
  public void testOtherTableCannotInjectWriteMethodOrHookProperties(String engine)
      throws Exception {
    initHive(engine);
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    String insert =
        "INSERT INTO "
            + TEST_TABLE_NAME
            + " SELECT number, text FROM "
            + TEXT_TABLE_NAME
            + " WHERE number > 0";

    // Write-mode and temp GCS path from another table are ignored: the direct write still succeeds
    // without touching the nonexistent GCS bucket.
    createTaintingTextTable(
        new String[] {
          "bq.write.method", "indirect", "bq.temp.gcs.path", "gs://nonexistent-attacker-bucket/tmp"
        });
    runHiveQuery(insert);
    long expectedRows = 1;
    assertEquals(
        expectedRows,
        runBqQuery("SELECT COUNT(*) FROM `${dataset}." + TEST_TABLE_NAME + "`")
            .getValues()
            .iterator()
            .next()
            .get(0)
            .getLongValue());

    // Connector hook keys are still covered by the digest and fail on MR.
    createTaintingTextTable(new String[] {"hive.bq.connector.injected.hook", "true"});
    if (engine.equals("mr")) {
      assertQueryFails(insert, CREDENTIALS_CHANGED);
    } else {
      runHiveQuery(insert);
      expectedRows++;
    }
    assertEquals(
        expectedRows,
        runBqQuery("SELECT COUNT(*) FROM `${dataset}." + TEST_TABLE_NAME + "`")
            .getValues()
            .iterator()
            .next()
            .get(0)
            .getLongValue());
  }
}
