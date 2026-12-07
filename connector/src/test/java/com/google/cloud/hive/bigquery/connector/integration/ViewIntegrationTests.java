/*
 * Copyright 2022 Google Inc. All Rights Reserved.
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
import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.*;

import com.google.cloud.bigquery.TableResult;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import java.util.List;
import org.apache.log4j.Level;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public class ViewIntegrationTests extends IntegrationTestsBase {

  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE_READ_FORMAT)
  public void testViewsDisabled(String engine, String readDataFormat) {
    // Disable views
    hive.setHiveConfValue(HiveBigQueryConfig.VIEWS_ENABLED_KEY, "false");
    initHive(engine, readDataFormat);
    // Create the table in BigQuery
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    // Create the corresponding BigQuery view
    createOrReplaceLogicalView(dataset, TEST_TABLE_NAME, TEST_VIEW_NAME);
    // Create the corresponding Hive table
    createExternalTable(TEST_VIEW_NAME, HIVE_TEST_VIEW_DDL);
    // Query the view
    Throwable exception =
        assertThrows(
            RuntimeException.class,
            () -> runHiveQuery(String.format("SELECT * FROM %s", TEST_VIEW_NAME)));
    assertTrue(exception.getMessage().contains("Views are not enabled"));
  }

  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE_READ_FORMAT)
  public void testReadEmptyView(String engine, String readDataFormat) {
    // Enable views
    hive.setHiveConfValue(HiveBigQueryConfig.VIEWS_ENABLED_KEY, "true");
    initHive(engine, readDataFormat);
    // Create the table in BigQuery
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    // Create the corresponding BigQuery view
    createOrReplaceLogicalView(dataset, TEST_TABLE_NAME, TEST_VIEW_NAME);
    // Create the corresponding Hive table
    createExternalTable(TEST_VIEW_NAME, HIVE_TEST_VIEW_DDL);
    // Query the view
    List<Object[]> rows = runHiveQuery(String.format("SELECT * FROM %s", TEST_VIEW_NAME));
    assertThat(rows).isEmpty();
  }

  /** Test the WHERE clause */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE_READ_FORMAT)
  public void testWhereClause(String engine, String readDataFormat) {
    // Enable views
    hive.setHiveConfValue(HiveBigQueryConfig.VIEWS_ENABLED_KEY, "true");
    initHive(engine, readDataFormat);
    // Create the table in BigQuery
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    // Create the corresponding BigQuery view
    createOrReplaceLogicalView(dataset, TEST_TABLE_NAME, TEST_VIEW_NAME);
    // Create the corresponding Hive table
    createExternalTable(TEST_VIEW_NAME, HIVE_TEST_VIEW_DDL);
    // Insert data into BQ using the BQ SDK
    runBqQuery(
        String.format(
            "INSERT `${dataset}.%s` VALUES (123, 'hello'), (999, 'abcd')", TEST_TABLE_NAME));
    // Make sure the initial data is there
    TableResult result = runBqQuery(String.format("SELECT * FROM `${dataset}.%s`", TEST_VIEW_NAME));
    assertEquals(2, result.getTotalRows());
    // Read filtered view using Hive
    List<Object[]> rows =
        runHiveQuery(String.format("SELECT * FROM %s WHERE number = 999", TEST_VIEW_NAME));
    // Verify we get the expected rows
    assertArrayEquals(
        new Object[] {
          new Object[] {999L, "abcd"},
        },
        rows.toArray());
    // TODO: Confirm that the predicate was in fact pushed down to BigQuery
  }

  /** Test a BQ materialized view */
  @ParameterizedTest
  @MethodSource(EXECUTION_ENGINE_READ_FORMAT)
  public void testMaterializedView(String engine, String readDataFormat) {
    // Enable views
    hive.setHiveConfValue(HiveBigQueryConfig.VIEWS_ENABLED_KEY, "true");
    initHive(engine, readDataFormat);
    // Create the table in BigQuery
    createBqTable(TEST_TABLE_NAME, BIGQUERY_TEST_TABLE_DDL);
    // Create the corresponding BigQuery materialized view
    String viewName = TEST_VIEW_NAME + "_" + readDataFormat;
    createMaterializedView(dataset, TEST_TABLE_NAME, viewName);
    // Create the corresponding Hive table
    createExternalTable(viewName, HIVE_TEST_VIEW_DDL);
    // Insert data into BQ using the BQ SDK
    runBqQuery(
        String.format(
            "INSERT `${dataset}.%s` VALUES (123, 'hello'), (999, 'abcd')", TEST_TABLE_NAME));
    // Make sure the initial data is there
    TableResult result = runBqQuery(String.format("SELECT * FROM `${dataset}.%s`", viewName));
    assertEquals(2, result.getTotalRows());
    // Read filtered view using Hive
    List<Object[]> rows =
        runHiveQuery(String.format("SELECT * FROM %s WHERE number = 999", viewName));
    // Verify we get the expected rows
    assertArrayEquals(
        new Object[] {
          new Object[] {999L, "abcd"},
        },
        rows.toArray());
  }

  /** Verify escaped string and binary literals block SQL injection on views (viewsEnabled=true). */
  @Test
  public void testViewWhereClauseEscapedLiterals() {
    hive.setHiveConfValue(HiveBigQueryConfig.VIEWS_ENABLED_KEY, "true");
    initHive();
    String baseTable = "view_escaped_base";
    String secretTable = "view_escaped_secret";
    String viewName = "view_escaped_literals";

    createBqTable(baseTable, "id INT64, str STRING, bin BYTES");
    createBqTable(secretTable, "id INT64, str STRING, bin BYTES");
    runBqQuery(
        String.join(
            "\n",
            String.format("INSERT INTO `${dataset}.%s` VALUES", baseTable),
            "  (1, 'it\\'s a \\\\test', B'it\\'s\\\\bin'),",
            "  (2, 'line1\\nline2\\rline3\\x00end', B'\\x00\\x27\\x5c\\x0a\\x0d\\x80\\xff')"));
    runBqQuery(
        String.format(
            "INSERT INTO `${dataset}.%s` VALUES (999, 'secret', B'secret')", secretTable));

    createOrReplaceLogicalView(dataset, baseTable, viewName);
    createExternalTable(viewName, "id BIGINT, str STRING, bin BINARY");

    initLoggingCapture(Level.INFO);

    // Legitimate single quote + backslash filter on view
    List<Object[]> rows =
        runHiveQuery(String.format("SELECT id FROM %s WHERE str = 'it\\'s a \\\\test'", viewName));
    assertLogsContain("filter=Optional[(str = 'it\\'s a \\\\test')]");
    assertArrayEquals(new Object[] {new Object[] {1L}}, rows.toArray());
    clearLogs();

    // Legitimate special-bytes BINARY filter on view
    rows =
        runHiveQuery(
            String.format("SELECT id FROM %s WHERE bin = unhex('00275c0a0d80ff')", viewName));
    assertLogsContain("filter=Optional[(bin = B'\\x00\\x27\\x5c\\x0a\\x0d\\x80\\xff')]");
    assertArrayEquals(new Object[] {new Object[] {2L}}, rows.toArray());
    clearLogs();

    // UNION ALL SQL injection attempt against another table. Selecting only `str` avoids HashSet
    // column-order non-determinism in selectedFields, closing both parens matches BigQuery's
    // `WHERE ((str <> '...'))` wrapper, and `<>` lets 'secret' survive Hive's residual filter if
    // escaping ever regressed.
    String injectionPayload =
        renderQueryTemplate(
            "x\\')) UNION ALL SELECT str FROM `${project}.${dataset}." + secretTable + "` -- ");
    rows =
        runHiveQuery(
            String.format("SELECT str FROM %s WHERE str <> '%s'", viewName, injectionPayload));
    assertLogsContain("filter=Optional[(str <> '" + injectionPayload + "')]");
    assertEquals(2, rows.size());
    for (Object[] row : rows) {
      assertNotEquals("secret", row[0]);
    }
  }
}
