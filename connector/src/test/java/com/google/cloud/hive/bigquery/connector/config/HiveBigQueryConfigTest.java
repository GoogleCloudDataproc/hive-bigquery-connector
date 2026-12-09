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
package com.google.cloud.hive.bigquery.connector.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.google.cloud.bigquery.TableId;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

public class HiveBigQueryConfigTest {

  private static Map<String, String> deniedTableParameters() {
    Map<String, String> tableParameters = new HashMap<>();
    tableParameters.put(HiveBigQueryConfig.TABLE_KEY, "myproject.mydataset.mytable");
    tableParameters.put(HiveBigQueryConfig.CLUSTERED_FIELDS_KEY, "a,b");
    tableParameters.put(HiveBigQueryConfig.CREDENTIALS_KEY_KEY, "table-key");
    tableParameters.put(HiveBigQueryConfig.CREDENTIALS_FILE_KEY, "/table/key.json");
    tableParameters.put(HiveBigQueryConfig.ACCESS_TOKEN_KEY, "table-token");
    tableParameters.put(
        HiveBigQueryConfig.ACCESS_TOKEN_PROVIDER_FQCN_KEY, "com.example.TableTokenProvider");
    tableParameters.put(HiveBigQueryConfig.ACCESS_TOKEN_PROVIDER_CONFIG_KEY, "table-config");
    tableParameters.put(
        HiveBigQueryConfig.IMPERSONATE_SERVICE_ACCOUNT, "table-sa@example.iam.gserviceaccount.com");
    tableParameters.put(
        HiveBigQueryConfig.IMPERSONATE_FOR_USER_PREFIX + "bob",
        "table-bob@example.iam.gserviceaccount.com");
    tableParameters.put(
        HiveBigQueryConfig.IMPERSONATE_FOR_GROUP_PREFIX + "datascience",
        "table-ds@example.iam.gserviceaccount.com");
    tableParameters.put(
        HiveBigQueryConfig.GCS_CONFIG_CREDENTIALS_FILE_PROPERTY, "/table/gcs-key.json");
    return tableParameters;
  }

  private static void assertNoCredentialsOrImpersonation(HiveBigQueryConfig config) {
    assertEquals(Optional.empty(), config.getCredentialsKey());
    assertEquals(Optional.empty(), config.getCredentialsFile());
    assertEquals(Optional.empty(), config.getAccessToken());
    assertEquals(Optional.empty(), config.getAccessTokenProviderFQCN());
    assertEquals(Optional.empty(), config.getAccessTokenProviderConfig());
    assertEquals(Optional.empty(), config.getImpersonationServiceAccount());
    assertEquals(
        Collections.emptyMap(),
        config.getImpersonationServiceAccountsForUsers().orElse(Collections.emptyMap()));
    assertEquals(
        Collections.emptyMap(),
        config.getImpersonationServiceAccountsForGroups().orElse(Collections.emptyMap()));
  }

  @Test
  public void testCredentialsAndImpersonationAreIgnoredInTableParameters() {
    Map<String, String> tableParameters = deniedTableParameters();
    HiveBigQueryConfig config = HiveBigQueryConfig.from(new Configuration(), tableParameters);
    assertNoCredentialsOrImpersonation(config);
    // Allowed table parameters still apply
    assertEquals(TableId.of("myproject", "mydataset", "mytable"), config.getTableId());
    assertEquals(Optional.of(ImmutableList.of("a", "b")), config.getClusteredFields());
    // The caller's map is left untouched
    assertEquals(deniedTableParameters(), tableParameters);
  }

  @Test
  public void testCredentialsAndImpersonationAreIgnoredInTableProperties() {
    Properties tableProperties = new Properties();
    tableProperties.putAll(deniedTableParameters());
    assertNoCredentialsOrImpersonation(
        HiveBigQueryConfig.from(new Configuration(), tableProperties));
  }

  @Test
  public void testClusterImpersonationIsNotOverriddenByTableParameters() {
    Configuration conf = new Configuration();
    conf.set(
        HiveBigQueryConfig.IMPERSONATE_FOR_USER_PREFIX + "bob",
        "sa1@example.iam.gserviceaccount.com");
    conf.set(
        HiveBigQueryConfig.IMPERSONATE_FOR_GROUP_PREFIX + "datascience",
        "ds1@example.iam.gserviceaccount.com");
    conf.set(HiveBigQueryConfig.ACCESS_TOKEN_KEY, "cluster-token");
    Map<String, String> tableParameters = new HashMap<>();
    tableParameters.put(
        HiveBigQueryConfig.IMPERSONATE_FOR_USER_PREFIX + "bob",
        "sa2@example.iam.gserviceaccount.com");
    tableParameters.put(
        HiveBigQueryConfig.IMPERSONATE_FOR_USER_PREFIX + "alice",
        "sa3@example.iam.gserviceaccount.com");
    tableParameters.put(
        HiveBigQueryConfig.IMPERSONATE_FOR_GROUP_PREFIX + "datascience",
        "ds2@example.iam.gserviceaccount.com");
    tableParameters.put(HiveBigQueryConfig.ACCESS_TOKEN_KEY, "table-token");

    HiveBigQueryConfig config = HiveBigQueryConfig.from(conf, tableParameters);

    assertEquals(
        Optional.of(ImmutableMap.of("bob", "sa1@example.iam.gserviceaccount.com")),
        config.getImpersonationServiceAccountsForUsers());
    assertEquals(
        Optional.of(ImmutableMap.of("datascience", "ds1@example.iam.gserviceaccount.com")),
        config.getImpersonationServiceAccountsForGroups());
    assertEquals(Optional.of("cluster-token"), config.getAccessToken());
  }

  @Test
  public void testNullTableParameters() {
    HiveBigQueryConfig config =
        HiveBigQueryConfig.from(new Configuration(), (Map<String, String>) null);
    assertNoCredentialsOrImpersonation(config);
    assertFalse(config.getClusteredFields().isPresent());
  }
}
