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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.junit.jupiter.api.Test;

public class BigQueryStorageHandlerTest {

  private static final String SECRET = "super-secret-value";

  private static BigQueryStorageHandler createHandler() {
    BigQueryStorageHandler handler = new BigQueryStorageHandler();
    handler.setConf(new Configuration());
    return handler;
  }

  private static TableDesc createTableDesc(String... extraKeys) {
    Properties properties = new Properties();
    properties.setProperty("name", "default.mytable");
    properties.setProperty("columns", "a,b");
    properties.setProperty("bq.table", "myproject.mydataset.mytable");
    for (String key : extraKeys) {
      properties.setProperty(key, SECRET);
    }
    return new TableDesc(BigQueryInputFormat.class, BigQueryOutputFormat.class, properties);
  }

  private static void assertRejected(Throwable e, String... keys) {
    String message = e.getMessage();
    assertTrue(message.startsWith("BigQuery table default.mytable has table or SerDe properties"));
    for (String key : keys) {
      assertTrue(message.contains(key), message);
    }
    assertFalse(message.contains(SECRET), message);
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsAccessToken() {
    Map<String, String> jobProperties = new HashMap<>();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createHandler()
                    .configureInputJobProperties(
                        createTableDesc("bq.access.token"), jobProperties));
    assertRejected(e, "'bq.access.token'");
    assertTrue(jobProperties.isEmpty());
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsHCatalogJobInfo() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createHandler()
                    .configureInputJobProperties(
                        createTableDesc("mapreduce.lib.hcat.job.info", "bq.credentials.key"),
                        new HashMap<>()));
    assertRejected(e, "[bq.credentials.key, mapreduce.lib.hcat.job.info]");
  }

  @Test
  public void testConfigureInputJobPropertiesRejectsWhitespacePaddedKey() {
    // Hadoop's Configuration.set() trims names, so " bq.access.token" would become
    // "bq.access.token" once Hive copies the table properties into the job configuration.
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createHandler()
                    .configureInputJobProperties(
                        createTableDesc(" bq.access.token"), new HashMap<>()));
    assertRejected(e, "[ bq.access.token]");
  }

  @Test
  public void testConfigureInputJobPropertiesRecordsCredentialsDigest() {
    BigQueryStorageHandler handler = createHandler();
    handler.getConf().set("bq.impersonation.service.account", "sa@example.iam.gserviceaccount.com");
    Map<String, String> jobProperties = new HashMap<>();
    handler.configureInputJobProperties(createTableDesc("comment"), jobProperties);
    // setConf adds the GCS connector settings before the digest is computed
    assertEquals(
        CredentialsDigest.compute(handler.getConf()),
        jobProperties.get("bq.connector.credentials.digest"));
    assertTrue(
        jobProperties
            .get("bq.connector.credentials.digest")
            .matches(
                "[0-9a-f]{64}:(.*,)?bq.impersonation.service.account,"
                    + "(.*,)?fs.gs.auth.access.token.provider,"
                    + "fs.gs.auth.access.token.provider.impl,fs.gs.auth.type(,.*)?"),
        jobProperties.toString());
  }

  @Test
  public void testConfigureInputJobPropertiesAllowsRegularProperties() {
    Map<String, String> jobProperties = new HashMap<>();
    createHandler().configureInputJobProperties(createTableDesc("comment"), jobProperties);
    assertEquals(
        java.util.Collections.singleton("bq.connector.credentials.digest"), jobProperties.keySet());
  }

  @Test
  public void testConfigureOutputJobPropertiesRejectsDeniedKeys() {
    BigQueryStorageHandler handler = createHandler();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                handler.configureOutputJobProperties(
                    createTableDesc(
                        "bq.impersonation.service.account.for.user.bob",
                        "mapreduce.lib.hcatoutput.info"),
                    new HashMap<>()));
    assertRejected(
        e, "bq.impersonation.service.account.for.user.bob", "mapreduce.lib.hcatoutput.info");
    // Rejected before the output job is set up
    assertEquals(null, handler.getConf().get("...this.is.an.output.job..."));
  }
}
