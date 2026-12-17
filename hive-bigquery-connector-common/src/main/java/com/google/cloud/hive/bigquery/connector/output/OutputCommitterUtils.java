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
package com.google.cloud.hive.bigquery.connector.output;

import com.google.cloud.hive.bigquery.connector.JobDetails;
import com.google.cloud.hive.bigquery.connector.StorageHandlerCheck;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.config.TablePropertiesValidator;
import com.google.cloud.hive.bigquery.connector.output.direct.DirectOutputCommitter;
import com.google.cloud.hive.bigquery.connector.output.indirect.IndirectOutputCommitter;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.util.Collections;
import java.util.Set;
import java.util.SortedSet;
import org.apache.hadoop.conf.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OutputCommitterUtils {

  private static final Logger LOG = LoggerFactory.getLogger(OutputCommitterUtils.class);

  public static void commitJob(Configuration conf, JobDetails jobDetails) throws IOException {
    if (jobDetails == null) {
      throw new IllegalArgumentException("Job details file is empty or invalid");
    }
    // The job details' table properties come from the output table's descriptor
    StorageHandlerCheck.check(jobDetails.getTableProperties());
    SortedSet<String> deniedKeys =
        TablePropertiesValidator.findDeniedKeys(jobDetails.getTableProperties());
    if (!deniedKeys.isEmpty()) {
      throw new IllegalArgumentException(
          TablePropertiesValidator.readWriteErrorMessage(
              jobDetails.getHmsDbTableName(), deniedKeys));
    }
    if (conf.getBoolean(HiveBigQueryConfig.CONNECTOR_IN_TEST, false)
        && conf.getBoolean(HiveBigQueryConfig.FORCE_COMMIT_FAILURE, false)) {
      // For integration testing only
      throw new RuntimeException(HiveBigQueryConfig.FORCED_COMMIT_FAILURE_ERROR_MESSAGE);
    }
    if (jobDetails.getValidatedWriteMethod().equals(HiveBigQueryConfig.WRITE_METHOD_DIRECT)) {
      DirectOutputCommitter.commitJob(conf, jobDetails);
    } else {
      IndirectOutputCommitter.commitJob(conf, jobDetails);
    }
    jobDetails.cleanUp(conf);
  }

  public static void commitJob(Configuration conf) throws IOException {
    Set<String> outputTables = getOutputTables(conf);
    for (String hmsDbTableName : outputTables) {
      if (hmsDbTableName.equals(conf.get("name"))) {
        JobDetails jobDetails = JobDetails.readJobDetailsFile(conf, hmsDbTableName);
        commitJob(conf, jobDetails);
      }
    }
  }

  public static void abortJob(Configuration conf, String hmsDbTableName) throws IOException {
    JobDetails jobDetails = JobDetails.readJobDetailsFile(conf, hmsDbTableName);
    if (jobDetails == null) {
      LOG.warn("Skipping the abort for table {}: job details file is empty", hmsDbTableName);
      return;
    }
    String writeMethod;
    try {
      StorageHandlerCheck.check(jobDetails.getTableProperties());
      SortedSet<String> deniedKeys =
          TablePropertiesValidator.findDeniedKeys(jobDetails.getTableProperties());
      if (!deniedKeys.isEmpty()) {
        throw new IllegalArgumentException(
            TablePropertiesValidator.readWriteErrorMessage(hmsDbTableName, deniedKeys));
      }
      writeMethod = jobDetails.getValidatedWriteMethod();
    } catch (IllegalArgumentException e) {
      // Don't fail: aborting runs after another failure, and a table that fails validation
      // never had anything written by the connector
      LOG.warn("Skipping the abort for table {}: {}", hmsDbTableName, e.getMessage());
      return;
    }
    try {
      if (writeMethod.equals(HiveBigQueryConfig.WRITE_METHOD_DIRECT)) {
        DirectOutputCommitter.abortJob(conf, jobDetails);
      }
      // Note: The IndirectOutputCommitter doesn't have an abortJob() method.
    } finally {
      jobDetails.cleanUp(conf);
    }
  }

  public static void abortJob(Configuration conf) throws IOException {
    Set<String> outputTables = getOutputTables(conf);
    for (String hmsDbTableName : outputTables) {
      if (hmsDbTableName.equals(conf.get("name"))) {
        abortJob(conf, hmsDbTableName);
      }
    }
  }

  /** Returns the list of output tables for the current job. */
  public static Set<String> getOutputTables(Configuration conf) {
    String outputTables = conf.get(HiveBigQueryConfig.OUTPUT_TABLES_KEY);
    if (outputTables == null || outputTables.isEmpty()) {
      return Collections.emptySet();
    }
    return Sets.newHashSet(HiveBigQueryConfig.OUTPUT_TABLE_NAMES_SPLITTER.split(outputTables));
  }
}
