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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hive.hcatalog.common.HCatConstants;
import org.apache.hive.hcatalog.common.HCatUtil;
import org.junit.jupiter.api.Test;

public class BigQueryStorageHandlerTest extends BigQueryStorageHandlerTestBase {

  @Override
  protected BigQueryStorageHandlerBase createStorageHandler() {
    return new BigQueryStorageHandler();
  }

  private static TableDesc tableDesc(String... extraProperties) {
    Properties properties = new Properties();
    properties.setProperty("name", "default.mytable");
    properties.setProperty("bq.table", "myproject.mydataset.mytable");
    for (int i = 0; i < extraProperties.length; i += 2) {
      properties.setProperty(extraProperties[i], extraProperties[i + 1]);
    }
    return new TableDesc(BigQueryInputFormat.class, BigQueryOutputFormat.class, properties);
  }

  private static BigQueryStorageHandler handlerWithJobConf(JobConf jobConf) {
    BigQueryStorageHandler storageHandler = new BigQueryStorageHandler();
    storageHandler.setConf(jobConf);
    return storageHandler;
  }

  @Test
  public void testConfigureInputJobCredentialsRecordsSecrets() {
    JobConf jobConf = new JobConf(false);
    jobConf.set("fs.gs.auth.type", "APPLICATION_DEFAULT");
    TableDesc tableDesc = tableDesc("viewsEnabled", "true", "materializationDataset", "view_ds");
    Map<String, String> jobSecrets = new HashMap<>();
    BigQueryStorageHandler handler = handlerWithJobConf(jobConf);
    // Hive 3 calls configureInputJobProperties (which clears FILTER_EXPR_CONF_STR to "") before
    // configureInputJobCredentials on the same TableDesc.
    handler.configureInputJobProperties(tableDesc, new HashMap<>());
    handler.configureInputJobCredentials(tableDesc, jobSecrets);
    assertThat(jobSecrets)
        .containsExactly(
            "bq.connector.split.claim",
            "true",
            "bq.connector.read.digest",
            CredentialsDigest.compute(
                jobConf, tableDesc.getProperties(), CredentialsDigest.Scope.READ),
            "bq.connector.read.session.values",
            CredentialsDigest.encodeReadSessionValues(jobConf));
  }

  @Test
  public void testConfigureInputJobCredentialsValidatesTable() {
    Map<String, String> jobSecrets = new HashMap<>();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            handlerWithJobConf(new JobConf(false))
                .configureInputJobCredentials(tableDesc("bq.access.token", "x"), jobSecrets));
    assertThat(jobSecrets).isEmpty();
  }

  private static byte[] secret(JobConf jobConf, String name) {
    return jobConf.getCredentials().getSecretKey(new Text(name));
  }

  @Test
  public void testHCatalogGetsSecretsInItsJobConf() throws Exception {
    // HCatalog calls configureInputJobProperties() (not configureInputJobCredentials()) with the
    // HCatalog job info in the table descriptor's job properties
    JobConf jobConf = new JobConf(false);
    TableDesc tableDesc = tableDesc();
    Map<String, String> hcatalogJobProperties = new HashMap<>();
    hcatalogJobProperties.put("mapreduce.lib.hcat.job.info", serializedSampleInputJobInfo());
    tableDesc.setJobProperties(hcatalogJobProperties);
    handlerWithJobConf(jobConf).configureInputJobProperties(tableDesc, new HashMap<>());
    assertThat(new String(secret(jobConf, "bq.connector.split.claim"), StandardCharsets.UTF_8))
        .isEqualTo("true");
    assertThat(new String(secret(jobConf, "bq.connector.read.digest"), StandardCharsets.UTF_8))
        .isEqualTo(
            CredentialsDigest.compute(
                jobConf, tableDesc.getProperties(), CredentialsDigest.Scope.READ));
  }

  @Test
  public void testRegularHiveReadsDontGetSecretsInJobConf() {
    JobConf jobConf = new JobConf(false);
    handlerWithJobConf(jobConf).configureInputJobProperties(tableDesc(), new HashMap<>());
    assertThat(secret(jobConf, "bq.connector.split.claim")).isNull();
    assertThat(secret(jobConf, "bq.connector.read.digest")).isNull();
  }

  @Test
  public void testTablePropertyCantTriggerHCatalogSecrets() {
    JobConf jobConf = new JobConf(false);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            handlerWithJobConf(jobConf)
                .configureInputJobProperties(
                    tableDesc("mapreduce.lib.hcat.job.info", "x"), new HashMap<>()));
    assertThat(secret(jobConf, "bq.connector.split.claim")).isNull();
  }

  @Test
  public void testUsesJobSecretsIsTrueOnHive3() {
    assertTrue(StorageHandlerCheck.usesJobSecrets());
  }

  @Test
  public void testHCatalogWithHiveSiteOverridesPassesSplitAndTaskChecks() throws Exception {
    // Simulate Hive 3 HCatUtil.getHiveConf(jobConf) recording hive-site.xml overrides (including a
    // covered credential/GCS setting and a view setting overridden by the table) in
    // mapreduce.lib.hcatoutput.hive.conf.
    Properties hiveSiteOverrides = new Properties();
    hiveSiteOverrides.setProperty("bq.impersonation.service.account", "sa@example.com");
    hiveSiteOverrides.setProperty("fs.gs.block.size", "134217728");
    hiveSiteOverrides.setProperty("viewsEnabled", "false");

    JobConf jobConf = new JobConf(false);
    jobConf.set(HCatConstants.HCAT_KEY_HIVE_CONF, HCatUtil.serialize(hiveSiteOverrides));

    TableDesc tableDesc = tableDesc("viewsEnabled", "true");
    Map<String, String> hcatJobProps = new HashMap<>();
    hcatJobProps.put(HCatConstants.HCAT_KEY_JOB_INFO, serializedSampleInputJobInfo());
    tableDesc.setJobProperties(hcatJobProps);

    Map<String, String> partJobProperties = new HashMap<>();
    handlerWithJobConf(jobConf).configureInputJobProperties(tableDesc, partJobProperties);

    // Must not mutate jobConf with hive-site overrides (Pig's HCatLoader.setLocation diffs conf
    // into UDFProperties).
    assertThat(jobConf.get("bq.impersonation.service.account")).isNull();
    assertThat(secret(jobConf, CredentialsDigest.SPLIT_DIGEST_KEY)).isNotNull();

    // Simulate HCatBaseInputFormat.getSplits: unpacks getHCatKeyHiveConf(splitConf) then
    // partJobProperties, and calls checkAndClaimSplitConf.
    JobConf splitConf = new JobConf(jobConf);
    splitConf.setCredentials(jobConf.getCredentials());
    HCatUtil.copyJobPropertiesToJobConf(HCatUtil.getHCatKeyHiveConf(splitConf), splitConf);
    HCatUtil.copyJobPropertiesToJobConf(partJobProperties, splitConf);
    StorageHandlerCheck.checkAndClaimSplitConf(splitConf);
    // Split digest secret is consumed alongside the split claim
    assertThat(secret(splitConf, CredentialsDigest.SPLIT_DIGEST_KEY)).isNull();

    // Simulate HCatRecordReader.initialize: copies only partJobProperties (not hive-site
    // overrides), and calls checkReadCredentialsDigest.
    JobConf taskConf = new JobConf(jobConf);
    taskConf.setCredentials(jobConf.getCredentials());
    HCatUtil.copyJobPropertiesToJobConf(partJobProperties, taskConf);
    StorageHandlerCheck.checkReadCredentialsDigest(taskConf);

    // Tampering with a covered setting on the task conf must still fail.
    taskConf.set("bq.access.token.provider.fqcn", "com.example.Evil");
    assertThrows(
        IllegalArgumentException.class,
        () -> StorageHandlerCheck.checkReadCredentialsDigest(taskConf));
  }

  @Test
  public void testHCatalogClearsStaleSplitDigestWhenNoHiveConfOverrides() throws Exception {
    JobConf jobConf = new JobConf(false);
    jobConf
        .getCredentials()
        .addSecretKey(
            new Text(CredentialsDigest.SPLIT_DIGEST_KEY),
            "stale-split-digest".getBytes(StandardCharsets.UTF_8));

    TableDesc tableDesc = tableDesc();
    Map<String, String> hcatJobProps = new HashMap<>();
    hcatJobProps.put(HCatConstants.HCAT_KEY_JOB_INFO, serializedSampleInputJobInfo());
    tableDesc.setJobProperties(hcatJobProps);

    handlerWithJobConf(jobConf).configureInputJobProperties(tableDesc, new HashMap<>());

    assertThat(secret(jobConf, CredentialsDigest.SPLIT_DIGEST_KEY)).isNull();
    StorageHandlerCheck.checkAndClaimSplitConf(jobConf);
  }

  @Test
  public void testHCatalogWithPlainConfigurationFailsFastOnHive3() throws Exception {
    BigQueryStorageHandler handler = new BigQueryStorageHandler();
    handler.setConf(new Configuration(false));
    TableDesc tableDesc = tableDesc();
    Map<String, String> hcatJobProps = new HashMap<>();
    hcatJobProps.put(HCatConstants.HCAT_KEY_JOB_INFO, serializedSampleInputJobInfo());
    tableDesc.setJobProperties(hcatJobProps);

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> handler.configureInputJobProperties(tableDesc, new HashMap<>()));
    assertThat(e.getMessage()).contains("JobConf");
    assertThat(e.getMessage()).contains("HCatInputFormat.setInput");
  }
}
