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

import com.google.cloud.hive.bigquery.connector.JobDetails;
import com.google.cloud.hive.bigquery.connector.StorageHandlerCheck;
import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.output.direct.DirectOutputCommitter;
import com.google.cloud.hive.bigquery.connector.output.indirect.IndirectOutputCommitter;
import com.google.cloud.hive.bigquery.connector.utils.JobUtils;
import com.google.cloud.hive.bigquery.connector.utils.JobUtils.CleanMessage;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.util.Collections;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.JobContext;
import org.apache.hadoop.mapred.OutputCommitter;
import org.apache.hadoop.mapred.TaskAttemptContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BigQueryOutputCommitter extends OutputCommitter {
  private static final Logger LOG = LoggerFactory.getLogger(BigQueryOutputCommitter.class);

  public static void commit(Configuration trustedConf, JobDetails jobDetails) throws IOException {
    // The job details' table properties come from the output table's descriptor.
    StorageHandlerCheck.check(jobDetails.getTableProperties());
    String writeMethod = jobDetails.getValidatedWriteMethod();
    // The committer runs with HiveServer2's configuration (Tez), or with the MapReduce job's
    // configuration after commitJob or abortJob checked its write digest (Hadoop's output spec
    // check copies every output table's properties into it), so it's safe to let the GCS
    // connector use the connector's credentials here (for example, to list and delete the
    // indirect write method's temporary files).
    Configuration conf = StorageHandlerCheck.trustedGcsConf(trustedConf);
    // Pick the appropriate OutputCommitter (direct or indirect) based on the
    // write method resolved on HiveServer2.
    try {
      if (writeMethod.equals(HiveBigQueryConfig.WRITE_METHOD_INDIRECT)) {
        IndirectOutputCommitter.commitJob(conf, jobDetails);
      } else {
        DirectOutputCommitter.commitJob(conf, jobDetails);
      }
    } finally {
      JobUtils.cleanNotFail(
          () -> JobUtils.deleteJobTempOutput(conf, jobDetails),
          CleanMessage.DELETE_JOB_TEMPORARY_DIRECTORY);
    }
  }

  @Override
  public void commitJob(JobContext jobContext) throws IOException {
    JobConf jobConf = jobContext.getJobConf();
    // On MapReduce, Hadoop's output spec check copies the properties of every output table of the
    // job (only for keys not set yet) into this configuration. Make sure no other table changed
    // the settings the connector uses before reading the job details or using its credentials.
    if (jobConf.getRaw(CredentialsDigest.DIGEST_KEY) == null) {
      // No BigQuery output table in this job (the committer is also set for jobs that only read
      // BigQuery tables), so there's nothing for the connector to commit.
      LOG.info("No BigQuery output in job {}, nothing to commit", jobContext.getJobID());
      super.commitJob(jobContext);
      return;
    }
    StorageHandlerCheck.checkWriteCredentialsDigest(jobConf);
    Set<String> outputTables = getOutputTables(jobConf);
    LOG.info("Committing job {} with output tables {}", jobContext.getJobID(), outputTables);
    for (String hmsDbTableName : outputTables) {
      JobDetails jobDetails;
      try {
        jobDetails = JobDetails.readJobDetailsFile(jobConf, hmsDbTableName);
      } catch (IOException e) {
        // TO-DO: should we abort the job?
        LOG.warn("JobDetails not found for table {}, skip it", hmsDbTableName);
        continue;
      }
      commit(jobConf, jobDetails);
    }
    super.commitJob(jobContext);
  }

  @Override
  public void abortJob(JobContext jobContext, int status) throws IOException {
    JobConf jobConf = jobContext.getJobConf();
    // See commitJob. Without a matching digest, skip the cleanup that uses the connector's
    // credentials rather than fail the abort.
    if (jobConf.getRaw(CredentialsDigest.DIGEST_KEY) == null) {
      LOG.debug("No BigQuery output in job {}, nothing to abort", jobContext.getJobID());
      super.abortJob(jobContext, status);
      return;
    }
    try {
      StorageHandlerCheck.checkWriteCredentialsDigest(jobConf);
    } catch (IllegalArgumentException e) {
      LOG.warn(
          "Skipping the BigQuery connector's cleanup for job {}: {}",
          jobContext.getJobID(),
          e.getMessage());
      super.abortJob(jobContext, status);
      return;
    }
    Set<String> outputTables = getOutputTables(jobConf);
    LOG.info("aborting job {} with output tables {}", jobContext.getJobID(), outputTables);
    for (String hmsDbTableName : outputTables) {
      JobDetails jobDetails;
      try {
        jobDetails = JobDetails.readJobDetailsFile(jobConf, hmsDbTableName);
      } catch (IOException | IllegalArgumentException e) {
        LOG.warn("JobDetails not found or invalid for table {}, skip it", hmsDbTableName);
        continue;
      }
      String writeMethod;
      try {
        StorageHandlerCheck.check(jobDetails.getTableProperties());
        writeMethod = jobDetails.getValidatedWriteMethod();
      } catch (IllegalArgumentException e) {
        LOG.warn("Not aborting table {}: {}", hmsDbTableName, e.getMessage());
        continue;
      }
      if (writeMethod.equals(HiveBigQueryConfig.WRITE_METHOD_DIRECT)) {
        DirectOutputCommitter.abortJob(jobConf, jobDetails);
      }
      JobUtils.deleteJobTempOutput(StorageHandlerCheck.trustedGcsConf(jobConf), jobDetails);
    }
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

  static Set<String> getOutputTables(Configuration jobConf) {
    String outputTables = jobConf.get(HiveBigQueryConfig.OUTPUT_TABLES_KEY);
    if (outputTables == null || outputTables.isEmpty()) {
      return Collections.emptySet();
    }
    return Sets.newHashSet(HiveBigQueryConfig.TABLE_NAME_SPLITTER.split(outputTables));
  }
}
