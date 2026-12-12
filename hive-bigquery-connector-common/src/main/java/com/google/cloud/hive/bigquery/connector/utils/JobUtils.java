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
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.lang.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JobUtils {
  static Pattern gcsUriPattern = Pattern.compile("gs://([^/]*)(.*)?");
  private static final Logger LOG = LoggerFactory.getLogger(JobUtils.class);
  public static final Properties BUILD_PROPERTIES = loadBuildProperties();
  public static final String CONNECTOR_VERSION = BUILD_PROPERTIES.getProperty("connector.version");

  private static Properties loadBuildProperties() {
    try {
      Properties buildProperties = new Properties();
      buildProperties.load(
          JobUtils.class.getResourceAsStream("/hive-bigquery-connector.properties"));
      return buildProperties;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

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

  /**
   * Validates that {@code segment} is a single safe path segment: non-empty, not {@code .} or
   * {@code ..}, and free of path separators, URI delimiters, traversal sequences, and control
   * characters.
   */
  public static void validatePathSegment(String segment, String name) {
    if (segment == null || segment.isEmpty()) {
      throw new IllegalArgumentException(String.format("Invalid %s: must not be empty", name));
    }
    if (segment.equals(".") || segment.equals("..") || segment.contains("..")) {
      throw new IllegalArgumentException(
          String.format("Invalid %s: must not contain '..' or be '.'", name));
    }
    for (int i = 0; i < segment.length(); i++) {
      char c = segment.charAt(i);
      if (c == '/' || c == '\\' || c == ':' || c == '?' || c == '#' || c <= 0x1f || c == 0x7f) {
        throw new IllegalArgumentException(
            String.format(
                "Invalid %s: must be a single path segment without '/', '\\', ':', '?', '#',"
                    + " or control characters",
                name));
      }
    }
  }

  /**
   * Resolves a single validated child segment under {@code parent} and verifies that the normalized
   * path remains a direct child of {@code parent} with the same URI scheme and authority.
   */
  public static Path resolveChildPath(Path parent, String segment, String name) {
    Preconditions.checkArgument(parent != null, "Parent path must not be null");
    validatePathSegment(segment, name);
    URI rawParentUri = parent.toUri();
    // Hadoop's new Path(parent, child) concatenates directly without a slash when parent is a
    // bucket/authority root with an empty URI path (e.g. "gs://my-bucket").
    Path baseParent =
        (rawParentUri.getPath() == null || rawParentUri.getPath().isEmpty())
                && rawParentUri.getAuthority() != null
            ? new Path(rawParentUri.getScheme(), rawParentUri.getAuthority(), "/")
            : parent;
    Path child = new Path(baseParent, segment);
    URI parentUri = baseParent.toUri().normalize();
    URI childUri = child.toUri().normalize();
    String parentPath = StringUtils.removeEnd(parentUri.getPath(), "/");
    String childPath = childUri.getPath();
    if (!Objects.equals(parentUri.getScheme(), childUri.getScheme())
        || !Objects.equals(parentUri.getAuthority(), childUri.getAuthority())
        || !childPath.equals(parentPath + "/" + segment)) {
      throw new IllegalArgumentException(
          String.format("Invalid %s: resolved path escapes parent directory", name));
    }
    return child;
  }

  /**
   * Top level working directory for a query. Used to store temporary work files during a write job
   * (e.g. the JobDetails files)
   */
  public static Path getQueryWorkDir(Configuration conf) {
    String parentPath = conf.get(HiveBigQueryConfig.WORK_DIR_PARENT_PATH_KEY);
    if (parentPath == null) {
      parentPath = conf.get("hadoop.tmp.dir");
    }
    Preconditions.checkArgument(
        parentPath != null && !parentPath.isEmpty(),
        "Missing work directory parent path (bq.work.dir.parent.path or hadoop.tmp.dir)");
    return getQuerySubDir(conf, parentPath);
  }

  /**
   * Returns the location of the "job details" file, which contains strategic details about a job
   * that can be consulted at various stages of the job's execution.
   */
  public static Path getJobDetailsFilePath(Configuration conf, String hmsDbTableName) {
    Path workDir = getQueryWorkDir(conf);
    Path tableWorkDir = resolveChildPath(workDir, hmsDbTableName, "Hive table name");
    return resolveChildPath(tableWorkDir, HiveBigQueryConfig.JOB_DETAILS_FILE, "job details file");
  }

  /** Appends the query ID to the provided parent directory */
  private static Path getQuerySubDir(Configuration conf, String parentDir) {
    String prefix =
        conf.get(
            HiveBigQueryConfig.WORK_DIR_NAME_PREFIX_KEY,
            HiveBigQueryConfig.WORK_DIR_NAME_PREFIX_DEFAULT);
    String subDirName = prefix + HiveUtils.getQueryId(conf);
    return resolveChildPath(new Path(parentDir), subDirName, "query work directory");
  }

  public static Path getQueryTempOutputPath(Configuration conf, JobDetails jobDetails) {
    // Honor HS2's resolved writeMethod from JobDetails when present so task and committer output
    // paths always agree with HS2 and cannot be redirected by a mismatched JobConf.
    String writeMethod = jobDetails.getWriteMethod();
    if (writeMethod == null) {
      writeMethod = HiveBigQueryConfig.from(conf, jobDetails.getTableProperties()).getWriteMethod();
    }
    return getQueryTempOutputPath(
        conf, jobDetails.getTableProperties(), jobDetails.getHmsDbTableName(), writeMethod);
  }

  public static Path getQueryTempOutputPath(
      Configuration conf, Properties tableProperties, String hmsDbTableName) {
    HiveBigQueryConfig opts = HiveBigQueryConfig.from(conf, tableProperties);
    return getQueryTempOutputPath(conf, tableProperties, hmsDbTableName, opts.getWriteMethod());
  }

  private static Path getQueryTempOutputPath(
      Configuration conf, Properties tableProperties, String hmsDbTableName, String writeMethod) {
    // Direct method writes stream ref files in workdir, indirect method writes Avro files
    // to GCS.
    if (HiveBigQueryConfig.WRITE_METHOD_DIRECT.equals(writeMethod)) {
      return resolveChildPath(getQueryWorkDir(conf), hmsDbTableName, "Hive table name");
    } else if (HiveBigQueryConfig.WRITE_METHOD_INDIRECT.equals(writeMethod)) {
      HiveBigQueryConfig opts = HiveBigQueryConfig.from(conf, tableProperties);
      String parentPath =
          Preconditions.checkNotNull(
              opts.getTempGcsPath(),
              String.format(
                  "Missing property `%s` for indirect write job",
                  HiveBigQueryConfig.TEMP_GCS_PATH_KEY));
      return resolveChildPath(getQuerySubDir(conf, parentPath), hmsDbTableName, "Hive table name");
    } else {
      throw new IllegalArgumentException("Invalid write method: " + writeMethod);
    }
  }

  /**
   * Returns the name of a temporary Avro file name where the task writer will write its output data
   * to. The file will actually be loaded into BigQuery later at the end of the job.
   *
   * @return Fully Qualified temporary table path on GCS
   */
  public static Path getTaskWriterOutputFile(
      Configuration conf, JobDetails jobDetails, String taskID, String writerId, String suffix) {
    Path tempOutputPath = JobUtils.getQueryTempOutputPath(conf, jobDetails);
    String fileName =
        String.format(
            "%s_%s_%s.%s", getTableIdPrefix(jobDetails.getTableId()), taskID, writerId, suffix);
    return resolveChildPath(tempOutputPath, fileName, "task output file name");
  }

  /** Return the name prefix for the temp file. */
  public static String getTableIdPrefix(TableId tableId) {
    return String.format(
            "%s_%s_%s",
            tableId.getProject(), tableId.getDataset(), tableId.getTable().replace("$", "__"))
        .replace(":", "__");
  }

  /** Deletes the job details directory */
  public static void deleteJobDetailsDir(Configuration conf, JobDetails jobDetails)
      throws IOException {
    Path path = jobDetails.getFilePath(conf).getParent();
    LOG.info("Deleting jobs details directory {}", path);
    FileSystem fs = path.getFileSystem(conf);
    fs.delete(path, true);
  }
}
