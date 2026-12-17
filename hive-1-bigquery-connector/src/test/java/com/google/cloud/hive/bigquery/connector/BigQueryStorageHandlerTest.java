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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputSplit;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hive.hcatalog.common.HCatConstants;
import org.apache.hive.hcatalog.common.HCatUtil;
import org.apache.hive.hcatalog.mapreduce.HCatalogJobInfoTestFactory;
import org.apache.hive.hcatalog.mapreduce.InputJobInfo;
import org.junit.jupiter.api.Test;

public class BigQueryStorageHandlerTest extends BigQueryStorageHandlerTestBase {

  @Override
  protected BigQueryStorageHandlerBase createStorageHandler() {
    return new BigQueryStorageHandler();
  }

  @Override
  protected boolean hiveAllowsAlterTable() {
    return false;
  }

  @Test
  public void testUsesJobSecretsIsFalseOnHive1() {
    assertFalse(StorageHandlerCheck.usesJobSecrets());
  }

  @Test
  public void testCanDeserializeInputJobInfoInConfigureIsFalseOnHive1() {
    assertFalse(HiveCompat.getInstance().canDeserializeInputJobInfoInConfigure());
  }

  @Test
  public void testHive1HCatalogDefersInputJobInfoExtractionToInputFormat() throws Exception {
    // 1. HCatalog calls HCatUtil.getInputJobProperties while partitions is still null.
    BigQueryStorageHandlerBase storageHandler = createStorageHandler();
    JobConf sessionConf = new JobConf(false);
    // Fail fast offline when BigQuery client builds, after HCatalog metadata extraction runs.
    sessionConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    storageHandler.setConf(sessionConf);

    InputJobInfo nullPartInfo =
        HCatalogJobInfoTestFactory.createInputJobInfoWithNullPartitions(
            createSampleHmsTable(), new Properties());
    Map<String, String> jobProperties =
        HCatUtil.getInputJobProperties(storageHandler, nullPartInfo);
    assertThat(jobProperties.get(CredentialsDigest.HCAT_INPUT_MARKER_KEY)).isEqualTo("true");
    assertThat(jobProperties.containsKey("location")).isFalse();

    // 2. At split time HCatalog has populated partitions and copies jobProperties +
    // HCAT_KEY_JOB_INFO.
    JobConf splitConf = new JobConf(sessionConf);
    for (Map.Entry<String, String> entry : jobProperties.entrySet()) {
      splitConf.set(entry.getKey(), entry.getValue());
    }
    splitConf.set(HCatConstants.HCAT_KEY_JOB_INFO, serializedSampleInputJobInfo());

    assertThrows(RuntimeException.class, () -> new BigQueryInputFormat().getSplits(splitConf, 1));
    assertThat(splitConf.get("location")).isEqualTo("file:/tmp/warehouse/mytable");
    assertThat(splitConf.get("columns")).isEqualTo("number,text");
    assertThat(splitConf.get("columns.types")).isEqualTo("bigint:string");
    assertThat(splitConf.get("column.name.delimiter")).isEqualTo(",");

    // 3. A regular (non-HCatalog) Hive 1 read has bq.connector.hcat.input=false, so an injected
    // mapreduce.lib.hcat.job.info gadget from another table is never deserialized.
    StorageHandlerCheckJobSecretsTest.NestedPartitionGadget.deserialized = false;
    JobConf regularJobConf = new JobConf(sessionConf);
    regularJobConf.set("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    regularJobConf.set(CredentialsDigest.HCAT_INPUT_MARKER_KEY, "false");
    regularJobConf.set(
        CredentialsDigest.READ_DIGEST_KEY,
        CredentialsDigest.compute(regularJobConf, CredentialsDigest.Scope.READ));
    InputJobInfo maliciousInfo =
        HCatalogJobInfoTestFactory.createInputJobInfoWithPartitionElement(
            new StorageHandlerCheckJobSecretsTest.NestedPartitionGadget());
    regularJobConf.set(HCatConstants.HCAT_KEY_JOB_INFO, HCatUtil.serialize(maliciousInfo));

    assertThrows(
        RuntimeException.class, () -> new BigQueryInputFormat().getSplits(regularJobConf, 1));
    assertFalse(StorageHandlerCheckJobSecretsTest.NestedPartitionGadget.deserialized);

    assertThrows(
        RuntimeException.class,
        () ->
            new BigQueryInputFormat()
                .getRecordReader(new BigQueryInputSplit(), regularJobConf, null));
    assertFalse(StorageHandlerCheckJobSecretsTest.NestedPartitionGadget.deserialized);
  }
}
