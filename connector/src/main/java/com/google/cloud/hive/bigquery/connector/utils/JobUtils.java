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
package com.google.cloud.hive.bigquery.connector.utils;

import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.connector.common.BigQueryCredentialsSupplier;
import com.google.cloud.hive.bigquery.connector.JobDetails;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.utils.hive.HiveUtils;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeys;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapred.TaskAttemptID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JobUtils {

  static Pattern gcsUriPattern = Pattern.compile("gs://([^/]*)(.*)?");
  private static final Logger LOG = LoggerFactory.getLogger(JobUtils.class);

  /** Retrieves the bucket name from a fully-qualified GCS URI. */
  public static String extractBucketNameFromGcsUri(String gcsURI) {
    Matcher m = gcsUriPattern.matcher(gcsURI);
    if (m.find()) {
      return m.group(1);
    } else {
      throw new RuntimeException("Incorrect GCS URI: " + gcsURI);
    }
  }

  /** Returns true if the logged-in user has access to the given GCS path. */
  public static boolean hasGcsWriteAccess(
      BigQueryCredentialsSupplier credentialsSupplier, String gcsURI) {
    String bucket = extractBucketNameFromGcsUri(gcsURI);
    Storage storage =
        StorageOptions.newBuilder()
            .setCredentials(credentialsSupplier.getCredentials())
            .build()
            .getService();
    List<Boolean> booleans;
    try {
      booleans = storage.testIamPermissions(bucket, ImmutableList.of("storage.objects.create"));
    } catch (StorageException e) {
      return false;
    }
    return !booleans.contains(false);
  }

  /** working directory for a query */
  public static Path getQueryWorkDir(Configuration conf) {
    String parentPath = conf.get(HiveBigQueryConfig.WORK_DIR_PARENT_PATH_KEY);
    if (parentPath == null) {
      parentPath = conf.get(CommonConfigurationKeys.HADOOP_TMP_DIR);
    }
    return getQuerySubDir(conf, parentPath);
  }

  static String validatePathSegment(String value, String name) {
    if (value == null || value.isEmpty()) {
      throw new IllegalArgumentException(
          String.format("Invalid %s for path construction: %s", name, value));
    }
    HiveUtils.validateSafeIdentifier(value, name);
    return value;
  }

  static Path resolveDirectChild(Path parent, String childSegment, String name) {
    if (parent == null) {
      throw new IllegalArgumentException(
          String.format("Parent path must not be null when resolving %s", name));
    }
    validatePathSegment(childSegment, name);
    // For scheme-only bucket roots like "gs://my-bucket", URI path is "" whereas child.getParent()
    // has URI path "/", so normalize the parent to root "/" before resolving and comparing.
    Path normalizedParent = parent.toUri().getPath().isEmpty() ? new Path(parent, "/") : parent;
    Path child = new Path(normalizedParent, childSegment);
    if (!normalizedParent.equals(child.getParent()) || !childSegment.equals(child.getName())) {
      throw new IllegalArgumentException(
          String.format("Resolved %s escapes parent directory %s: %s", name, parent, child));
    }
    return child;
  }

  /**
   * Returns the location of the "details" file, which contains strategic details about a job that
   * can be consulted at various stages of the job's execution.
   */
  public static Path getJobDetailsFilePath(Configuration conf, String hmsDbTableName) {
    Path workDir = getQueryWorkDir(conf);
    Path tblWorkPath = resolveDirectChild(workDir, hmsDbTableName, "table name");
    return resolveDirectChild(tblWorkPath, HiveBigQueryConfig.JOB_DETAILS_FILE, "job details file");
  }

  private static Path getQuerySubDir(Configuration conf, String pathBase) {
    if (pathBase == null || pathBase.isEmpty()) {
      throw new IllegalArgumentException("Base path must not be empty");
    }
    String queryId = validatePathSegment(HiveUtils.getQueryId(conf), "query ID");
    String prefix =
        conf.get(
            HiveBigQueryConfig.WORK_DIR_NAME_PREFIX_KEY,
            HiveBigQueryConfig.WORK_DIR_NAME_PREFIX_DEFAULT);
    if (prefix == null) {
      prefix = "";
    } else if (!prefix.isEmpty()) {
      HiveUtils.validateSafeIdentifier(prefix, "work dir name prefix");
    }
    return resolveDirectChild(new Path(pathBase), prefix + queryId, "query work directory");
  }

  public static Path getQueryTempOutputPath(Configuration conf, HiveBigQueryConfig opts) {
    // direct method writes stream ref files in workdir, indirect writes to gcs temp dir.
    if (opts.getWriteMethod().equals(HiveBigQueryConfig.WRITE_METHOD_DIRECT)) {
      return getQueryWorkDir(conf);
    } else {
      String parentPath = opts.getTempGcsPath();
      return getQuerySubDir(conf, parentPath);
    }
  }

  public static Path getTableTempOutputPath(
      Configuration conf, HiveBigQueryConfig opts, String hmsDbTableName) {
    return resolveDirectChild(getQueryTempOutputPath(conf, opts), hmsDbTableName, "table name");
  }

  /**
   * Returns the name of a temporary Avro file name where the task writer will write its output data
   * to. The file will actually be loaded into BigQuery later at the end of the job.
   *
   * @return Fully Qualified temporary table path on GCS
   */
  public static Path getTaskWriterOutputFile(
      JobDetails jobDetails, TaskAttemptID taskAttemptID, String writerId, String suffix) {
    String fileName =
        String.format(
            "%s_%s_%s.%s",
            getTableIdPrefix(jobDetails.getTableId()), taskAttemptID.getTaskID(), writerId, suffix);
    return resolveDirectChild(
        jobDetails.getJobTempOutputPath(), fileName, "task writer output file");
  }

  /** Return the name prefix for the temp file. */
  public static String getTableIdPrefix(TableId tableId) {
    return String.format(
            "%s_%s_%s",
            tableId.getProject(), tableId.getDataset(), tableId.getTable().replace("$", "__"))
        .replace(":", "__");
  }

  public static void deleteJobTempOutput(Configuration conf, JobDetails jobDetails)
      throws IOException {
    LOG.info("Deleting job temporary output directory {}", jobDetails.getJobTempOutputPath());
    FileSystemUtils.deleteFiles(conf, jobDetails.getJobTempOutputPath());
  }

  /** Deletes the job directory for a table. */
  public static void deleteJobDir(Configuration conf, String hmsDbTableName) throws IOException {
    Path workDir = getQueryWorkDir(conf);
    Path tblJobPath = resolveDirectChild(workDir, hmsDbTableName, "table name");
    FileSystem fs = tblJobPath.getFileSystem(conf);
    if (fs.exists(tblJobPath)) {
      fs.delete(tblJobPath);
    }
  }

  /** Deletes the work directory for a query. */
  public static void deleteQueryWorkDirOnExit(Configuration conf) throws IOException {
    Path workDir = getQueryWorkDir(conf);
    LOG.info("Deleting query temporary directory {}", workDir);
    FileSystem fs = workDir.getFileSystem(conf);
    if (fs.listStatus(workDir).length == 0) {
      fs.deleteOnExit(workDir);
    }
  }

  public class CleanMessage {
    public static final String DELETE_BIGQUERY_TEMPORARY_TABLE = "delete bigquery temporary table";
    public static final String DELETE_JOB_TEMPORARY_DIRECTORY = "delete job temporary directory";
    public static final String DELETE_QUERY_TEMPORARY_DIRECTORY =
        "delete query temporary directory";
  }

  public interface CleanUp {
    void clean() throws Exception;
  }

  public static void cleanNotFail(CleanUp cleanJob, String message) {
    try {
      LOG.debug("Start {}", message);
      cleanJob.clean();
      LOG.debug("Finished {}", message);
    } catch (Exception e) {
      LOG.warn("Failed {}: {}", message, e);
    }
  }
}
