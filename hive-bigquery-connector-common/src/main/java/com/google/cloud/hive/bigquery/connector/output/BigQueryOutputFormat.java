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
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.config.TablePropertiesValidator;
import com.google.cloud.hive.bigquery.connector.output.direct.DirectRecordWriter;
import com.google.cloud.hive.bigquery.connector.output.indirect.IndirectAvroRecordWriter;
import com.google.cloud.hive.bigquery.connector.utils.JobUtils;
import com.google.cloud.hive.bigquery.connector.utils.hcatalog.HCatalogUtils;
import java.io.IOException;
import java.util.Properties;
import java.util.SortedSet;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.exec.FileSinkOperator.RecordWriter;
import org.apache.hadoop.hive.ql.io.HiveOutputFormat;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.OutputFormat;
import org.apache.hadoop.util.Progressable;
import org.apache.hive.hcatalog.mapreduce.OutputJobInfo;

/** Output format compatible with the old "mapred" Hadoop API. */
public class BigQueryOutputFormat
    implements OutputFormat<NullWritable, Writable>, HiveOutputFormat<NullWritable, Writable> {

  /**
   * Get the RecordWriter (direct or indirect) for the given job. Params: fileSystem - Ignored job –
   * configuration for the job whose output is being written. name – the unique name for this part
   * of the output. progress – mechanism for reporting progress while writing to file. Returns: a
   * RecordWriter to write the output for the job. Throws: IOException
   */
  @Override
  public org.apache.hadoop.mapred.RecordWriter<NullWritable, Writable> getRecordWriter(
      FileSystem fileSystem, JobConf jobConf, String hmsDbTableName, Progressable progressable)
      throws IOException {
    // Hive always calls getHiveRecordWriter(), which checks the output table's own properties. Only
    // HCatalog calls this method (DefaultOutputFormatContainer.getRecordWriter), so it can only
    // check the job configuration: HCatalog copies the storage handler's job properties, but not
    // the table properties, into it. Must run before anything builds credentials from, or
    // deserializes, the job configuration.
    StorageHandlerCheck.check(jobConf);
    StorageHandlerCheck.checkWriteCredentialsDigest(jobConf);
    if (HCatalogUtils.isHCatalogOutputJob(jobConf)) {
      OutputJobInfo outputJobInfo = HCatalogUtils.getHCatalogOutputJobInfo(jobConf);
      String dbName = outputJobInfo.getDatabaseName();
      String tableName = outputJobInfo.getTableName();
      JobUtils.validatePathSegment(dbName, "HCatalog database name");
      JobUtils.validatePathSegment(tableName, "HCatalog table name");
      hmsDbTableName = String.format("%s.%s", dbName, tableName);
    }
    return createRecordWriter(jobConf, hmsDbTableName);
  }

  private org.apache.hadoop.mapred.RecordWriter<NullWritable, Writable> createRecordWriter(
      JobConf jobConf, String hmsDbTableName) throws IOException {
    if (hmsDbTableName == null) {
      throw new RuntimeException("properties do not have a hive table name");
    }
    JobDetails jobDetails = JobDetails.readJobDetailsFile(jobConf, hmsDbTableName);
    if (jobDetails == null) {
      throw new IllegalArgumentException("Job details file is empty or invalid");
    }
    StorageHandlerCheck.check(jobDetails.getTableProperties());
    SortedSet<String> deniedKeys =
        TablePropertiesValidator.findDeniedKeys(jobDetails.getTableProperties());
    if (!deniedKeys.isEmpty()) {
      throw new IllegalArgumentException(
          TablePropertiesValidator.readWriteErrorMessage(hmsDbTableName, deniedKeys));
    }
    if (jobDetails.getValidatedWriteMethod().equals(HiveBigQueryConfig.WRITE_METHOD_INDIRECT)) {
      return new IndirectAvroRecordWriter(jobConf, jobDetails);
    } else {
      return new DirectRecordWriter(jobConf, jobDetails);
    }
  }

  @Override
  public RecordWriter getHiveRecordWriter(
      JobConf jobConf,
      Path path,
      Class<? extends Writable> aClass,
      boolean b,
      Properties properties,
      Progressable progressable)
      throws IOException {
    // Hive passes the output table's properties here. The job configuration may instead hold the
    // properties of an input table, so it can't be used to check the output table.
    StorageHandlerCheck.check(properties);
    StorageHandlerCheck.checkWriteCredentialsDigest(jobConf);
    return (RecordWriter) createRecordWriter(jobConf, properties.getProperty("name"));
  }

  @Override
  public void checkOutputSpecs(FileSystem fileSystem, JobConf jobConf) throws IOException {
    // Do nothing
  }
}
