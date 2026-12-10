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
package com.google.cloud.hive.bigquery.connector.output;

import com.google.cloud.hive.bigquery.connector.StorageHandlerCheck;
import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import java.io.IOException;
import org.apache.hadoop.mapred.JobContext;
import org.apache.hadoop.mapred.OutputCommitter;
import org.apache.hadoop.mapred.TaskAttemptContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Output committer compatible with the old "mapred" Hadoop API. */
public class BigQueryOutputCommitter extends OutputCommitter {

  private static final Logger LOG = LoggerFactory.getLogger(BigQueryOutputCommitter.class);

  // With MapReduce, the job configuration that the committer gets isn't free of table properties:
  // when Hive submits the job, it checks the output specs of every table the job writes, which
  // copies each output table's properties into the job configuration where they aren't set yet. So
  // another output table of the same query can set credential settings there. The output table's
  // credentials digest job property always wins over those copies, so it's checked first.
  //
  // The storage handler can also set this committer on MapReduce jobs that only read BigQuery
  // tables, because the flag that marks output jobs stays on its configuration (for example, the
  // first stage of an INSERT ... SELECT with a JOIN). Those jobs have no output table digest and
  // nothing for the connector to commit or clean up.

  private static boolean hasBigQueryOutput(JobContext jobContext) {
    return jobContext.getJobConf().getRaw(CredentialsDigest.DIGEST_KEY) != null;
  }

  @Override
  public void commitJob(JobContext jobContext) throws IOException {
    if (!hasBigQueryOutput(jobContext)) {
      super.commitJob(jobContext);
      return;
    }
    StorageHandlerCheck.checkWriteCredentialsDigest(jobContext.getJobConf());
    OutputCommitterUtils.commitJob(jobContext.getJobConf());
    super.commitJob(jobContext);
  }

  @Override
  public void abortJob(JobContext jobContext, int status) throws IOException {
    if (!hasBigQueryOutput(jobContext)) {
      super.abortJob(jobContext, status);
      return;
    }
    try {
      StorageHandlerCheck.checkWriteCredentialsDigest(jobContext.getJobConf());
    } catch (IllegalArgumentException e) {
      // Don't use the job configuration's credentials to clean up. The message lists key names
      // only.
      LOG.warn(
          "Skipping the BigQuery connector's cleanup after the job failed: {}", e.getMessage());
      super.abortJob(jobContext, status);
      return;
    }
    OutputCommitterUtils.abortJob(jobContext.getJobConf());
    super.abortJob(jobContext, status);
  }

  @Override
  public void setupJob(JobContext jobContext) throws IOException {
    // Do nothing
  }

  @Override
  public void setupTask(TaskAttemptContext taskAttemptContext) throws IOException {
    // Do nothing
  }

  @Override
  public boolean needsTaskCommit(TaskAttemptContext taskAttemptContext) throws IOException {
    return false;
  }

  @Override
  public void commitTask(TaskAttemptContext taskAttemptContext) throws IOException {
    // Tez needs HIVE-24629 or HIVE-27016 to do task commit
    // To-Do: add task commit, currently we are relying on task output file overwrites
  }

  @Override
  public void abortTask(TaskAttemptContext taskAttemptContext) throws IOException {
    // Do nothing
  }
}
