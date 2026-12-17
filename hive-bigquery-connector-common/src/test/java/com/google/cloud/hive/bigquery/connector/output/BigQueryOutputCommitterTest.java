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
package com.google.cloud.hive.bigquery.connector.output;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.hive.bigquery.connector.StorageHandlerCheck;
import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.JobContextImpl;
import org.apache.hadoop.mapreduce.JobID;
import org.junit.jupiter.api.Test;

public class BigQueryOutputCommitterTest {

  private static final String EXPECTED_MESSAGE =
      "The job configuration's credential settings differ from those when the query was"
          + " compiled. Another table in the query may set them as table properties, or the"
          + " HiveServer2 and worker configurations may differ (for example, because the"
          + " settings are in hive.conf.hidden.list). Credential settings in the job"
          + " configuration: [fs.gs.storage.root.url]";

  /**
   * Builds the configuration that the MapReduce application master gives the committer for a query
   * that writes to a BigQuery table and to another table that sets a GCS connector endpoint: Hive
   * checks the output specs of both tables when it submits the job, which copies each table's
   * properties (where not set yet) and job properties into the job configuration, which then goes
   * through job.xml.
   */
  private static JobConf applicationMasterConf() throws Exception {
    JobConf sessionConf = new JobConf(false);
    sessionConf.set("hive.query.id", "abcd");

    Properties bigQueryTableProperties = new Properties();
    bigQueryTableProperties.setProperty("name", "default.bq_table");
    bigQueryTableProperties.setProperty(
        "storage_handler", "com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler");
    TableDesc bigQueryTable = new TableDesc();
    bigQueryTable.setProperties(bigQueryTableProperties);
    Map<String, String> jobProperties = new HashMap<>();
    jobProperties.put(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(sessionConf, CredentialsDigest.Scope.WRITE));
    bigQueryTable.setJobProperties(jobProperties);

    Properties otherTableProperties = new Properties();
    otherTableProperties.setProperty("name", "default.other_table");
    otherTableProperties.setProperty("fs.gs.storage.root.url", "https://example.invalid/");
    // A forged digest, which the BigQuery table's job property overrides
    otherTableProperties.setProperty(CredentialsDigest.DIGEST_KEY, "forged");
    TableDesc otherTable = new TableDesc();
    otherTable.setProperties(otherTableProperties);

    JobConf submittedConf = new JobConf(sessionConf);
    Utilities.copyTableJobPropertiesToConf(otherTable, submittedConf);
    Utilities.copyTableJobPropertiesToConf(bigQueryTable, submittedConf);

    ByteArrayOutputStream jobXml = new ByteArrayOutputStream();
    submittedConf.writeXml(jobXml);
    JobConf applicationMasterConf = new JobConf(false);
    applicationMasterConf.addResource(new ByteArrayInputStream(jobXml.toByteArray()));
    return applicationMasterConf;
  }

  @Test
  public void testCommitJobRejectsSettingsFromAnotherOutputTable() throws Exception {
    JobContextImpl jobContext = new JobContextImpl(applicationMasterConf(), new JobID());
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> new BigQueryOutputCommitter().commitJob(jobContext));
    assertEquals(EXPECTED_MESSAGE, e.getMessage());
  }

  @Test
  public void testAbortJobSkipsCleanupWithSettingsFromAnotherOutputTable() throws Exception {
    JobConf conf = applicationMasterConf();
    // Would make the cleanup fail if it ran: it reads the job details of this output table
    conf.set("bq.output.tables", "default.bq_table");
    conf.set("name", "default.bq_table");
    new BigQueryOutputCommitter().abortJob(new JobContextImpl(conf, new JobID()), 1);
  }

  /**
   * Committing without a write credentials digest must fail closed instead of silently skipping
   * BigQuery commit (which would hide missing digests or allow a misconfigured job to appear to
   * succeed).
   */
  @Test
  public void testCommitJobFailsClosedWhenDigestIsMissing() {
    JobConf conf = new JobConf(false);
    conf.set("fs.gs.storage.root.url", "https://example.invalid/");
    conf.set("bq.output.tables", "default.bq_table");
    conf.set("name", "default.bq_table");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> new BigQueryOutputCommitter().commitJob(new JobContextImpl(conf, new JobID())));
    assertEquals(StorageHandlerCheck.errorMessage(), e.getMessage());
  }

  /**
   * Aborting when the digest is missing must skip connector cleanup cleanly so the original job
   * failure is preserved.
   */
  @Test
  public void testAbortJobSkipsCleanupWhenDigestIsMissing() throws Exception {
    JobConf conf = new JobConf(false);
    conf.set("fs.gs.storage.root.url", "https://example.invalid/");
    // Would make the connector's cleanup fail if it ran: it reads the job details of this output
    // table
    conf.set("bq.output.tables", "default.bq_table");
    conf.set("name", "default.bq_table");
    new BigQueryOutputCommitter().abortJob(new JobContextImpl(conf, new JobID()), 1);
  }
}
