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
import com.google.cloud.hive.bigquery.connector.StorageHandlerCheck;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.input.arrow.ArrowRecordReader;
import com.google.cloud.hive.bigquery.connector.input.avro.AvroRecordReader;
import com.google.cloud.hive.bigquery.connector.utils.hive.HiveUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.io.CombineHiveInputFormat;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.ObjectWritable;
import org.apache.hadoop.mapred.*;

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
    // Must run before anything builds credentials from the job configuration.
    StorageHandlerCheck.checkAndClaimSplitConf(jobConf);
    String engine = HiveConf.getVar(jobConf, HiveConf.ConfVars.HIVE_EXECUTION_ENGINE);
    boolean isMrJob = "mr".equalsIgnoreCase(engine) && HiveUtils.isMRJob(jobConf);
    try {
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
    // The split itself can only come from getSplits, which checked (and, for fetch tasks, consumed
    // from this same configuration) the storage handler's split claim. Here, only check that no
    // other table changed the credential settings.
    StorageHandlerCheck.checkReadCredentialsDigest(jobConf);
    DataFormat readDataFormat = HiveBigQueryConfig.from(jobConf).getReadDataFormat();
    if (readDataFormat.equals(DataFormat.ARROW)) {
      return new ArrowRecordReader((BigQueryInputSplit) inputSplit, jobConf);
    } else {
      return new AvroRecordReader((BigQueryInputSplit) inputSplit, jobConf);
    }
  }

  @Override
  public boolean shouldSkipCombine(Path path, Configuration conf) {
    return true;
  }
}
