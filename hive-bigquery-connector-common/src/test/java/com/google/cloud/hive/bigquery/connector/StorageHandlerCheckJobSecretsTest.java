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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputSplit;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.JobConf;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests the input format checks on Hive 3, which rely on job secrets. */
public class StorageHandlerCheckJobSecretsTest {

  private static final String EXPECTED_MESSAGE =
      "The BigQuery connector's input format, output format, and SerDe can only be used by tables"
          + " created with STORED BY"
          + " 'com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler'. Recreate the table"
          + " with that clause.";

  private static final String CREDENTIALS_CHANGED =
      "The job configuration's credential settings differ from those when the query was"
          + " compiled. Another table in the query may set them as table properties, or the"
          + " HiveServer2 and worker configurations may differ (for example, because the"
          + " settings are in hive.conf.hidden.list). Credential settings in the job"
          + " configuration: [bq.access.token.provider.fqcn]";

  @BeforeEach
  public void useJobSecrets() {
    StorageHandlerCheck.setUsesJobSecretsForTesting(true);
  }

  @AfterEach
  public void restoreDetection() {
    StorageHandlerCheck.setUsesJobSecretsForTesting(null);
  }

  /** Adds the job secrets as Hive 3's Utilities.copyTablePropertiesToConf() does. */
  private static void addJobSecrets(JobConf jobConf, Map<String, String> jobSecrets) {
    for (Map.Entry<String, String> secret : jobSecrets.entrySet()) {
      jobConf
          .getCredentials()
          .addSecretKey(
              new Text(secret.getKey()), secret.getValue().getBytes(StandardCharsets.UTF_8));
    }
  }

  /** The job configuration of a native table that copies everything a connector table has. */
  private static JobConf forgedJobConf() {
    JobConf compileTimeConf = new JobConf(false);
    compileTimeConf.set("fs.gs.auth.type", "APPLICATION_DEFAULT");
    JobConf jobConf = new JobConf(compileTimeConf);
    jobConf.set("storage_handler", StorageHandlerCheck.STORAGE_HANDLER_CLASS);
    jobConf.set(CredentialsDigest.DIGEST_KEY, CredentialsDigest.compute(compileTimeConf));
    jobConf.set("bq.connector.split.claim", "true");
    return jobConf;
  }

  @Test
  public void testGetSplitsRequiresClaimSecret() {
    // Job properties and table properties (including " storage_handler", which Hadoop trims into
    // storage_handler) don't count: only the job secrets do.
    JobConf jobConf = forgedJobConf();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertEquals(EXPECTED_MESSAGE, e.getMessage());
  }

  @Test
  public void testGetSplitsRequiresDigestSecret() {
    JobConf jobConf = forgedJobConf();
    jobConf
        .getCredentials()
        .addSecretKey(
            new Text("bq.connector.split.claim"), "true".getBytes(StandardCharsets.UTF_8));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertEquals(EXPECTED_MESSAGE, e.getMessage());
  }

  @Test
  public void testGetSplitsConsumesClaim() {
    JobConf compileTimeConf = new JobConf(false);
    // Makes building the BigQuery client fail right away, after the checks, without network calls
    compileTimeConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    JobConf jobConf = new JobConf(compileTimeConf);
    addJobSecrets(jobConf, StorageHandlerCheck.createReadJobSecrets(compileTimeConf));
    BigQueryInputFormat inputFormat = new BigQueryInputFormat();
    RuntimeException e =
        assertThrows(RuntimeException.class, () -> inputFormat.getSplits(jobConf, 1));
    assertEquals(false, e.getMessage().contains("STORED BY"), e.getMessage());
    // The next table that shares this job configuration must bring its own claim
    assertNull(jobConf.getCredentials().getSecretKey(new Text("bq.connector.split.claim")));
    IllegalArgumentException next =
        assertThrows(IllegalArgumentException.class, () -> inputFormat.getSplits(jobConf, 1));
    assertEquals(EXPECTED_MESSAGE, next.getMessage());
  }

  @Test
  public void testGetSplitsRejectsChangedCredentials() {
    JobConf compileTimeConf = new JobConf(false);
    JobConf jobConf = new JobConf(compileTimeConf);
    addJobSecrets(jobConf, StorageHandlerCheck.createReadJobSecrets(compileTimeConf));
    // Set by another table's properties
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertEquals(CREDENTIALS_CHANGED, e.getMessage());
  }

  @Test
  public void testGetRecordReaderUsesDigestSecret() {
    JobConf compileTimeConf = new JobConf(false);
    JobConf jobConf = new JobConf(compileTimeConf);
    addJobSecrets(jobConf, StorageHandlerCheck.createReadJobSecrets(compileTimeConf));
    jobConf.set("bq.access.token.provider.fqcn", "com.example.DoesNotExist");
    // A digest in the job properties that matches doesn't count
    jobConf.set(CredentialsDigest.DIGEST_KEY, CredentialsDigest.compute(jobConf));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryInputFormat().getRecordReader(new BigQueryInputSplit(), jobConf, null));
    assertEquals(CREDENTIALS_CHANGED, e.getMessage());
  }

  @Test
  public void testGetRecordReaderRequiresDigestSecret() {
    JobConf jobConf = forgedJobConf();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryInputFormat().getRecordReader(new BigQueryInputSplit(), jobConf, null));
    assertEquals(EXPECTED_MESSAGE, e.getMessage());
  }

  /**
   * Hadoop loads these local files into the job's credentials, so they could add job secrets that
   * the storage handler didn't record.
   */
  @Test
  public void testGetSplitsRejectsCredentialsFiles() {
    for (String key :
        new String[] {"mapreduce.job.credentials.json", "mapreduce.job.credentials.binary"}) {
      JobConf compileTimeConf = new JobConf(false);
      JobConf jobConf = new JobConf(compileTimeConf);
      addJobSecrets(jobConf, StorageHandlerCheck.createReadJobSecrets(compileTimeConf));
      jobConf.set(key, "/tmp/planted-secrets");
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () -> new BigQueryInputFormat().getSplits(jobConf, 1),
              key);
      assertEquals(StorageHandlerCheck.CREDENTIALS_FILES_ERROR, e.getMessage(), key);
      e =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  new BigQueryInputFormat()
                      .getRecordReader(new BigQueryInputSplit(), jobConf, null),
              key);
      assertEquals(StorageHandlerCheck.CREDENTIALS_FILES_ERROR, e.getMessage(), key);
    }
  }
}
