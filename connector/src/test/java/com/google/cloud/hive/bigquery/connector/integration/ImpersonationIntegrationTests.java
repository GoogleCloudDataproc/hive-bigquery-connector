/*
 * Copyright 2023 Google Inc. All Rights Reserved.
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

import static com.google.cloud.hive.bigquery.connector.TestUtils.BIGQUERY_TEST_TABLE_DDL;
import static com.google.cloud.hive.bigquery.connector.TestUtils.HIVE_ALL_TYPES_TABLE_DDL;
import static com.google.cloud.hive.bigquery.connector.TestUtils.HIVE_TEST_TABLE_DDL;
import static com.google.cloud.hive.bigquery.connector.TestUtils.TEST_TABLE_NAME;
import static com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.api.client.http.HttpResponseException;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import test.hivebqcon.com.google.gson.Gson;
import test.hivebqcon.com.google.gson.JsonObject;
import test.hivebqcon.com.google.gson.reflect.TypeToken;

public class ImpersonationIntegrationTests extends IntegrationTestsBase {

  public static JsonObject getErrorJsonFromHttpResponseException(
      Throwable e, String stackTraceClassName, String stackTraceMethodName) {
    StackTraceElement[] stackTrace = e.getStackTrace();
    for (StackTraceElement element : stackTrace) {
      if (e instanceof HttpResponseException
          && element.getClassName().equals(stackTraceClassName)
          && element.getMethodName().equals(stackTraceMethodName)) {
        HttpResponseException httpError = (HttpResponseException) e;
        Gson gson = new Gson();
        TypeToken<JsonObject> token = new TypeToken<JsonObject>() {};
        return gson.fromJson(httpError.getContent(), token.getType());
      }
    }
    if (e.getCause() != null) {
      return getErrorJsonFromHttpResponseException(
          e.getCause(), stackTraceClassName, stackTraceMethodName);
    }
    return null;
  }

  @Test
  public void testGlobalImpersonation() {
    String sa = "abc@example.iam.gserviceaccount.com";
    hive.setHiveConfValue("bq.impersonation.service.account", sa);
    initHive();
    Throwable exception =
        assertThrows(
            RuntimeException.class, () -> createManagedTable("abcd", HIVE_ALL_TYPES_TABLE_DDL));
    JsonObject error =
        getErrorJsonFromHttpResponseException(
            exception, "com.google.auth.oauth2.ImpersonatedCredentials", "refreshAccessToken");
    assertEquals(
        error.getAsJsonObject("error").get("message").getAsString(),
        "Not found; Gaia id not found for email " + sa);
  }

  @Test
  public void testImpersonationForUser() {
    String user = "bob";
    String sa = "bob@example.iam.gserviceaccount.com";
    hive.setHiveConfValue("bq.impersonation.service.account.for.user." + user, sa);
    initHive();
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser(user);
    ugi.doAs(
        (java.security.PrivilegedAction<Void>)
            () -> {
              Throwable exception =
                  assertThrows(
                      RuntimeException.class,
                      () -> createManagedTable("abcd", HIVE_ALL_TYPES_TABLE_DDL));
              JsonObject error =
                  getErrorJsonFromHttpResponseException(
                      exception,
                      "com.google.auth.oauth2.ImpersonatedCredentials",
                      "refreshAccessToken");
              assertEquals(
                  error.getAsJsonObject("error").get("message").getAsString(),
                  "Not found; Gaia id not found for email " + sa);
              return null;
            });
  }

  /** A table property must not override the cluster's per-user impersonation mapping. */
  @Test
  public void testTablePropertyCannotOverrideImpersonationForUser() {
    String user = "bob";
    String clusterSa = "bob@example.iam.gserviceaccount.com";
    String tableSa = "bob-escalated@example.iam.gserviceaccount.com";
    hive.setHiveConfValue(IMPERSONATE_FOR_USER_PREFIX + user, clusterSa);
    initHive();
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser(user);
    ugi.doAs(
        (java.security.PrivilegedAction<Void>)
            () -> {
              Throwable exception =
                  assertThrows(
                      RuntimeException.class,
                      () ->
                          createManagedTable(
                              "abcd",
                              HIVE_ALL_TYPES_TABLE_DDL,
                              "'" + IMPERSONATE_FOR_USER_PREFIX + user + "'='" + tableSa + "'",
                              null));
              String messages = TablePropertiesSecurityIntegrationTests.allMessages(exception);
              assertTrue(
                  messages.contains(
                      "Table properties ["
                          + IMPERSONATE_FOR_USER_PREFIX
                          + user
                          + "] are not allowed on BigQuery tables"),
                  messages);
              assertFalse(messages.contains("Gaia id not found for email " + tableSa), messages);
              return null;
            });
  }

  /**
   * Reading an existing table whose properties try to override the cluster's per-user impersonation
   * mapping fails before any credentials are created.
   */
  @Test
  public void testExistingTableCannotOverrideImpersonationForUser() throws Exception {
    String user = "bob";
    String clusterSa = "bob@example.iam.gserviceaccount.com";
    String tableSa = "bob-escalated@example.iam.gserviceaccount.com";
    hive.setHiveConfValue(IMPERSONATE_FOR_USER_PREFIX + user, clusterSa);
    initHive();
    // Created as the current user, who isn't impersonated
    createExternalTable(TEST_TABLE_NAME, HIVE_TEST_TABLE_DDL, BIGQUERY_TEST_TABLE_DDL);
    HiveMetaStoreClient client = new HiveMetaStoreClient(hive.getHiveConf());
    try {
      // Bypasses the storage handler's metastore hook, like a direct metastore write would.
      Table table = client.getTable("default", TEST_TABLE_NAME);
      table.getParameters().put(IMPERSONATE_FOR_USER_PREFIX + user, tableSa);
      client.alter_table("default", TEST_TABLE_NAME, table);
    } finally {
      client.close();
    }
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser(user);
    ugi.doAs(
        (java.security.PrivilegedAction<Void>)
            () -> {
              Throwable exception =
                  assertThrows(
                      RuntimeException.class,
                      () -> runHiveQuery("SELECT * FROM " + TEST_TABLE_NAME));
              String messages = TablePropertiesSecurityIntegrationTests.allMessages(exception);
              assertTrue(
                  messages.contains(
                      "has table or SerDe properties that are not allowed for security reasons: ["
                          + IMPERSONATE_FOR_USER_PREFIX
                          + user
                          + "]"),
                  messages);
              assertFalse(messages.contains(tableSa), messages);
              return null;
            });
  }

  @Test
  public void testImpersonationForGroup() {
    String user = "bob";
    String[] groups = new String[] {"datascience"};
    String sa = "datascience-team@example.iam.gserviceaccount.com";
    hive.setHiveConfValue("bq.impersonation.service.account.for.group." + "datascience", sa);
    initHive();
    UserGroupInformation ugi = UserGroupInformation.createUserForTesting(user, groups);
    ugi.doAs(
        (java.security.PrivilegedAction<Void>)
            () -> {
              Throwable exception =
                  assertThrows(
                      RuntimeException.class,
                      () -> createManagedTable("abcd", HIVE_ALL_TYPES_TABLE_DDL));
              JsonObject error =
                  getErrorJsonFromHttpResponseException(
                      exception,
                      "com.google.auth.oauth2.ImpersonatedCredentials",
                      "refreshAccessToken");
              assertEquals(
                  error.getAsJsonObject("error").get("message").getAsString(),
                  "Not found; Gaia id not found for email " + sa);
              return null;
            });
  }
}
