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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

public class TablePropertiesSecurityIntegrationTests
    extends TablePropertiesSecurityIntegrationTestsBase {

  // Other tests are from the super-class

  /** Hive 3 calls the metahook's preAlterTable(), so ALTER TABLE can't add a denied property. */
  @Test
  public void testAlterTableSetDeniedTablePropertyIsRejected() {
    initHive();
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    Throwable exception =
        assertThrows(
            RuntimeException.class,
            () ->
                runHiveQuery(
                    "ALTER TABLE "
                        + TEST_TABLE_NAME
                        + " SET TBLPROPERTIES ('bq.credentials.key'='fake-test-token-value')"));
    // Skips HiveRunner's top-level wrapper, whose message repeats the query text
    StringBuilder message = new StringBuilder();
    for (Throwable t = exception.getCause(); t != null; t = t.getCause()) {
      message.append(t.getMessage()).append('\n');
    }
    assertTrue(
        message
            .toString()
            .contains("Table properties [bq.credentials.key] are not allowed on BigQuery tables"),
        message.toString());
    assertFalse(message.toString().contains("fake-test-token-value"), message.toString());
    List<Object[]> properties = runHiveQuery("SHOW TBLPROPERTIES " + TEST_TABLE_NAME);
    assertTrue(properties.stream().noneMatch(row -> String.valueOf(row[0]).contains("bq.cred")));
    // Hive itself doesn't allow altering the SerDe properties of a non-native table
    assertThrows(
        RuntimeException.class,
        () ->
            runHiveQuery(
                "ALTER TABLE "
                    + TEST_TABLE_NAME
                    + " SET SERDEPROPERTIES ('bq.credentials.key'='fake-test-token-value')"));
    // Regular properties can still be set
    runHiveQuery("ALTER TABLE " + TEST_TABLE_NAME + " SET TBLPROPERTIES ('comment'='hello')");
  }
}
