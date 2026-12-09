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
package com.google.cloud.hive.bigquery.connector;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.junit.jupiter.api.Test;

public abstract class BigQueryStorageHandlerTestBase {

  private static final String SECRET_VALUE = "fake-test-token-value";

  /** Returns the Hive-version-specific storage handler. */
  protected abstract BigQueryStorageHandlerBase createStorageHandler();

  private BigQueryStorageHandlerBase createConfiguredStorageHandler() {
    BigQueryStorageHandlerBase storageHandler = createStorageHandler();
    storageHandler.setConf(new Configuration());
    return storageHandler;
  }

  private static TableDesc createTableDesc(String... extraProperties) {
    Properties properties = new Properties();
    properties.setProperty("name", "default.mytable");
    properties.setProperty("bq.table", "myproject.mydataset.mytable");
    properties.setProperty("columns", "number,text");
    properties.setProperty("columns.types", "bigint:string");
    for (int i = 0; i < extraProperties.length; i += 2) {
      properties.setProperty(extraProperties[i], extraProperties[i + 1]);
    }
    return new TableDesc(BigQueryInputFormat.class, BigQueryOutputFormat.class, properties);
  }

  private static void assertMessageHasKeysButNotValue(Throwable exception, String... keys) {
    String message = exception.getMessage();
    assertThat(message).contains("BigQuery table default.mytable has table or SerDe properties");
    for (String key : keys) {
      assertThat(message).contains(key);
    }
    assertThat(message).contains("ALTER TABLE default.mytable UNSET TBLPROPERTIES");
    assertThat(message).doesNotContain(SECRET_VALUE);
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsAccessToken() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc = createTableDesc("bq.access.token", SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureInputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(exception, "[bq.access.token]", "('bq.access.token')");
    assertThat(exception)
        .hasMessageThat()
        .endsWith(
            "so that dropping it doesn't delete the BigQuery data)."
                + getExpectedRemediationNote());
  }

  /** The note the Hive-version-specific storage handler appends to the error message. */
  protected String getExpectedRemediationNote() {
    return "";
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsHCatalogJobInfo() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc =
        createTableDesc(
            "mapreduce.lib.hcat.job.info",
            SECRET_VALUE,
            "bq.impersonation.service.account.for.user.bob",
            SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureInputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(
        exception,
        "[bq.impersonation.service.account.for.user.bob, mapreduce.lib.hcat.job.info]",
        "('bq.impersonation.service.account.for.user.bob', 'mapreduce.lib.hcat.job.info')");
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsKeyWithLeadingSpace() {
    // Hadoop's Configuration.set() trims property names, so this would land as a real key
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc = createTableDesc(" mapreduce.lib.hcat.job.info", SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureInputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(
        exception,
        "[ mapreduce.lib.hcat.job.info]",
        "UNSET TBLPROPERTIES (<the keys listed above>)");
  }

  @Test
  public void testConfigureInputJobPropertiesAllowsRegularProperties() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc =
        createTableDesc(
            "bq.time.partition.field", "ts", "bq.clustered.fields", "text", "comment", "hello");
    Map<String, String> jobProperties = new HashMap<>();
    storageHandler.configureInputJobProperties(tableDesc, jobProperties);
    assertThat(jobProperties).isEmpty();
  }

  @Test
  public void testConfigureOutputJobPropertiesRejectsCredentialsKey() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc = createTableDesc("bq.credentials.key", SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureOutputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(exception, "[bq.credentials.key]", "('bq.credentials.key')");
  }

  @Test
  public void testConfigureOutputJobPropertiesRejectsHCatalogOutputInfo() {
    BigQueryStorageHandlerBase storageHandler = createConfiguredStorageHandler();
    TableDesc tableDesc = createTableDesc("mapreduce.lib.hcatoutput.info", SECRET_VALUE);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> storageHandler.configureOutputJobProperties(tableDesc, new HashMap<>()));
    assertMessageHasKeysButNotValue(
        exception, "[mapreduce.lib.hcatoutput.info]", "('mapreduce.lib.hcatoutput.info')");
  }
}
