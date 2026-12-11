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
package com.google.cloud.hive.bigquery.connector.input;

import com.google.cloud.bigquery.storage.v1.DataFormat;
import com.google.cloud.hive.bigquery.connector.HiveCompat;
import com.google.cloud.hive.bigquery.connector.StorageHandlerCheck;
import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.input.arrow.ArrowRecordReader;
import com.google.cloud.hive.bigquery.connector.input.avro.AvroRecordReader;
import com.google.cloud.hive.bigquery.connector.utils.hcatalog.HCatalogUtils;
import com.google.cloud.hive.bigquery.connector.utils.hive.HiveUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.io.CombineHiveInputFormat;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.ObjectWritable;
import org.apache.hadoop.mapred.*;
import org.apache.hive.hcatalog.common.HCatConstants;
import org.apache.hive.hcatalog.mapreduce.InputJobInfo;

public class BigQueryInputFormat
    implements InputFormat<NullWritable, ObjectWritable>,
        CombineHiveInputFormat.AvoidSplitCombination {

  /**
   * Creates hadoop splits (i.e BigQuery streams) so that each task can read data from the
   * corresponding stream.
   *
   * @param jobConf The job's configuration
   * @param numSplits Number of splits requested. Tez mode a suggested number based on cluster
   *     capacity.
   * @return InputSplit[] - Collection of FileSplits
   */
  @Override
  public InputSplit[] getSplits(JobConf jobConf, int numSplits) {
    // Must run before anything builds credentials from, or deserializes, the job configuration
    StorageHandlerCheck.checkAndClaimSplitConf(jobConf);
    String engine = HiveConf.getVar(jobConf, HiveConf.ConfVars.HIVE_EXECUTION_ENGINE);
    boolean isMrJob = "mr".equalsIgnoreCase(engine) && HiveUtils.isMRJob(jobConf);
    try {
      applyHive1HCatalogInputTableInfoIfNeeded(jobConf);
      return BigQueryInputSplit.createSplitsFromBigQueryReadStreams(jobConf, numSplits);
    } finally {
      if (isMrJob) {
        // Restore READ-only session values on MapReduce's shared newjob so this table's
        // viewsEnabled/materialization* properties don't leak into the next BigQuery table in the
        // same map work. Never mutate FetchOperator's JobConf (where isMrJob is false), because
        // FetchOperator reuses it for getRecordReader afterwards.
        StorageHandlerCheck.restoreMrReadSessionValues(jobConf);
      }
    }
  }

  @Override
  public RecordReader<NullWritable, ObjectWritable> getRecordReader(
      InputSplit inputSplit, JobConf jobConf, Reporter reporter) {
    // The split itself can only come from getSplits, which checked the storage handler (and, for
    // fetch tasks, removed storage_handler from this same configuration). Here, only check that no
    // other table changed the credential settings.
    if (!(inputSplit instanceof BigQueryInputSplit)) {
      throw new IllegalArgumentException(
          "The BigQuery connector's input format can only read splits that it created");
    }
    StorageHandlerCheck.checkReadCredentialsDigest(jobConf);
    applyHive1HCatalogInputTableInfoIfNeeded(jobConf);
    DataFormat readDataFormat = HiveBigQueryConfig.from(jobConf).getReadDataFormat();
    if (readDataFormat.equals(DataFormat.ARROW)) {
      return new ArrowRecordReader((BigQueryInputSplit) inputSplit, jobConf);
    } else {
      return new AvroRecordReader((BigQueryInputSplit) inputSplit, jobConf);
    }
  }

  private static void applyHive1HCatalogInputTableInfoIfNeeded(JobConf jobConf) {
    // Hive 1.2.1's InputJobInfo.readObject crashes when partitions is null during
    // configureInputJobProperties, so HCatalog input metadata extraction is deferred here
    // (strictly after StorageHandlerCheck verifies the read digest and signed marker).
    // Hive 2 and 3 extract metadata in configureInputJobProperties and never deserialize
    // mapreduce.lib.hcat.job.info here.
    if ("true".equals(jobConf.getRaw(CredentialsDigest.HCAT_INPUT_MARKER_KEY))
        && !HiveCompat.getInstance().canDeserializeInputJobInfoInConfigure()) {
      String serialized = jobConf.get(HCatConstants.HCAT_KEY_JOB_INFO);
      InputJobInfo inputJobInfo = HCatalogUtils.deserializeHCatalogInputJobInfo(serialized);
      if (inputJobInfo != null && inputJobInfo.getTableInfo() != null) {
        HCatalogUtils.updateHadoopConfForHCatalog(jobConf, inputJobInfo.getTableInfo());
      }
    }
  }

  @Override
  public boolean shouldSkipCombine(Path path, Configuration conf) {
    return true;
  }
}
