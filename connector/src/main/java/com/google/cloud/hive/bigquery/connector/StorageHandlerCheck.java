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

import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.security.Credentials;

/**
 * Makes sure the connector's input format, output format, committer, and GCS access token provider
 * only run for tables that use the BigQuery storage handler, with the credential settings the query
 * was compiled with.
 *
 * <p>The table property checks in {@link BigQueryStorageHandler} only run because Hive calls the
 * storage handler. A native table (without {@code STORED BY}) could otherwise name the connector's
 * input or output format directly, skip those checks, and still have Hive copy its table properties
 * (including credentials) into the job configuration. Plain job configuration properties can't
 * prove that the storage handler was called, because table properties are copied into the same
 * configuration. For reads, the storage handler therefore records its proof as job secrets (see
 * {@link BigQueryStorageHandler#configureInputJobCredentials}), which Hive copies into the job's
 * credentials and table properties can't set. For writes, Hive passes the output table's own
 * properties to the output format, so their {@code storage_handler} property can be checked
 * directly.
 */
public final class StorageHandlerCheck {

  static final String STORAGE_HANDLER_KEY = hive_metastoreConstants.META_TABLE_STORAGE;

  private StorageHandlerCheck() {}

  /**
   * Returns true if the given class name is the BigQuery storage handler or a subclass of it. The
   * name isn't trimmed: Hive only calls the storage handler if the name matches a class exactly.
   */
  static boolean isBigQueryStorageHandler(String className) {
    if (className == null) {
      return false;
    }
    if (className.equals(BigQueryStorageHandler.class.getName())) {
      return true;
    }
    try {
      // initialize=false: the name comes from table properties, so don't run any static code.
      Class<?> clazz =
          Class.forName(className, false, BigQueryStorageHandler.class.getClassLoader());
      return BigQueryStorageHandler.class.isAssignableFrom(clazz);
    } catch (ClassNotFoundException | LinkageError e) {
      return false;
    }
  }

  /**
   * Throws unless the given table properties belong to a BigQuery storage handler table. Only use
   * this with table properties as Hive passes them (for example, to getHiveRecordWriter), never
   * with a job configuration: Hadoop trims configuration keys, so a table property named "
   * storage_handler" (which makes Hive skip the storage handler) would pass.
   */
  public static void check(Properties tableProperties) {
    check(tableProperties == null ? null : tableProperties.getProperty(STORAGE_HANDLER_KEY));
  }

  static void check(String storageHandler) {
    if (!isBigQueryStorageHandler(storageHandler)) {
      throw new IllegalArgumentException(errorMessage());
    }
  }

  static String getSecret(JobConf jobConf, String key) {
    Credentials credentials = jobConf.getCredentials();
    byte[] value = credentials == null ? null : credentials.getSecretKey(new Text(key));
    return value == null || value.length == 0 ? null : new String(value, StandardCharsets.UTF_8);
  }

  /**
   * Checks a job configuration before computing input splits, and consumes its split claim.
   *
   * <p>Hive's HiveInputFormat passes one configuration (sharing one set of credentials) to the
   * input format of every table a map work reads, adding each table's properties and secrets in
   * turn and never removing any. Removing the claim makes sure a later table whose storage handler
   * wasn't called can't reuse this table's claim. The next BigQuery table adds it again.
   *
   * <p>Tasks only read splits computed here, so the credentials file check isn't repeated in
   * getRecordReader (where mapreduce.job.credentials.binary legitimately differs from the task's
   * own HADOOP_TOKEN_FILE_LOCATION).
   */
  public static void checkAndClaimSplitConf(JobConf jobConf) {
    checkNoCredentialsFiles(jobConf);
    if (getSecret(jobConf, CredentialsDigest.SPLIT_CLAIM_KEY) == null) {
      throw new IllegalArgumentException(errorMessage());
    }
    jobConf.getCredentials().removeSecretKey(new Text(CredentialsDigest.SPLIT_CLAIM_KEY));
    checkReadCredentialsDigest(jobConf);
  }

  static final String CREDENTIALS_JSON_KEY = "mapreduce.job.credentials.json";
  static final String CREDENTIALS_BINARY_KEY = "mapreduce.job.credentials.binary";

  /**
   * Returns true if the job configuration makes Hadoop load secrets from a file other than the one
   * the cluster gave this process. Hadoop loads those files into the job's credentials when it
   * submits a MapReduce job, before splits are computed, so a table property naming one could plant
   * the storage handler's secrets. Hive itself only sets mapreduce.job.credentials.binary, to the
   * HADOOP_TOKEN_FILE_LOCATION environment variable (MapReduce), or removes it (Tez).
   */
  static boolean hasUntrustedCredentialsFiles(Configuration conf) {
    return hasUntrustedCredentialsFiles(conf, System.getenv("HADOOP_TOKEN_FILE_LOCATION"));
  }

  static boolean hasUntrustedCredentialsFiles(Configuration conf, String expectedTokenFile) {
    if (conf.get(CREDENTIALS_JSON_KEY) != null) {
      return true;
    }
    String binary = conf.get(CREDENTIALS_BINARY_KEY);
    return binary != null && !binary.equals(expectedTokenFile);
  }

  public static void checkNoCredentialsFiles(Configuration conf) {
    if (hasUntrustedCredentialsFiles(conf)) {
      throw new IllegalArgumentException(credentialsFilesErrorMessage());
    }
  }

  static String credentialsFilesErrorMessage() {
    return "The job configuration sets mapreduce.job.credentials.json or an unexpected"
        + " mapreduce.job.credentials.binary, which the BigQuery connector doesn't allow. Remove"
        + " these properties from the tables in the query.";
  }

  /**
   * Throws unless the job configuration's read-scoped settings (credentials and view
   * materialization) match the digest the storage handler recorded as a job secret at compile time.
   * A missing digest means the storage handler wasn't called for the table, so it gets the same
   * error as a missing storage handler.
   */
  public static void checkReadCredentialsDigest(JobConf jobConf) {
    String expected = getSecret(jobConf, CredentialsDigest.READ_DIGEST_KEY);
    if (expected == null) {
      throw new IllegalArgumentException(errorMessage());
    }
    CredentialsDigest.verify(jobConf, expected, CredentialsDigest.Scope.READ);
  }

  /**
   * Consumes the read session snapshot secret and restores MapReduce's shared {@code JobConf} to
   * its pre-overlay HS2 session values for read-only covered keys. Only call after {@link
   * #checkAndClaimSplitConf} succeeds on a MapReduce job (never on a FetchTask).
   */
  public static void restoreMrReadSessionValues(JobConf jobConf) {
    String encoded = getSecret(jobConf, CredentialsDigest.READ_SESSION_VALUES_KEY);
    if (jobConf.getCredentials() != null) {
      jobConf.getCredentials().removeSecretKey(new Text(CredentialsDigest.READ_SESSION_VALUES_KEY));
    }
    if (encoded != null) {
      CredentialsDigest.restoreReadSessionValues(jobConf, encoded);
    }
  }

  /**
   * Throws unless the job configuration's credential settings match the digest the storage handler
   * recorded as a job property of the output table at compile time.
   */
  public static void checkWriteCredentialsDigest(Configuration jobConf) {
    String expected = jobConf.getRaw(CredentialsDigest.DIGEST_KEY);
    if (expected == null) {
      throw new IllegalArgumentException(errorMessage());
    }
    CredentialsDigest.verify(jobConf, expected, CredentialsDigest.Scope.CREDENTIALS);
  }

  /**
   * Throws unless the configuration given to the GCS access token provider comes from a job that
   * reads or writes a BigQuery storage handler table, with the credential settings the query was
   * compiled with.
   */
  public static void checkGcsAccessTokenProviderConf(Configuration conf) {
    // On read-BQ-write-GCS MapReduce tasks under Kerberos, mapreduce.job.credentials.binary
    // legitimately differs from the task's HADOOP_TOKEN_FILE_LOCATION (just as in
    // getRecordReader); splits were already vetted in checkAndClaimSplitConf. Still reject
    // mapreduce.job.credentials.json, which Hive never sets.
    // Use Scope.CREDENTIALS (the shared cluster-only subset) for the read secret so reduce tasks in
    // MR jobs reading a view with table-level materialization properties still pass even though
    // job.xml doesn't carry the input table's properties. When a write digest is also present,
    // verify both so a planted secret cannot bypass the output table's write digest.
    boolean hasTrustedReadSecret =
        conf instanceof JobConf
            && conf.get(CREDENTIALS_JSON_KEY) == null
            && getSecret((JobConf) conf, CredentialsDigest.DIGEST_KEY) != null;
    boolean hasWriteDigest = conf.getRaw(CredentialsDigest.DIGEST_KEY) != null;
    if (!hasTrustedReadSecret && !hasWriteDigest) {
      throw new IllegalArgumentException(errorMessage());
    }
    if (hasTrustedReadSecret) {
      CredentialsDigest.verify(
          conf,
          getSecret((JobConf) conf, CredentialsDigest.DIGEST_KEY),
          CredentialsDigest.Scope.CREDENTIALS);
    }
    if (hasWriteDigest) {
      checkWriteCredentialsDigest(conf);
    }
  }

  /**
   * Returns a copy of a trusted configuration set up for the GCS connector to use the connector's
   * credentials: HiveServer2's configuration, or a MapReduce job's configuration whose write digest
   * was checked (other output tables' properties can be copied into it).
   */
  public static Configuration trustedGcsConf(Configuration trustedConf) {
    Configuration gcsConf = new Configuration(trustedConf);
    BigQueryStorageHandler.setGCSAccessTokenProvider(gcsConf);
    gcsConf.set(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(gcsConf, CredentialsDigest.Scope.CREDENTIALS));
    return gcsConf;
  }

  public static String errorMessage() {
    return String.format(
        "The BigQuery connector's input format and output format can only be used by tables"
            + " created with STORED BY '%s'. Recreate the table with that clause.",
        BigQueryStorageHandler.class.getName());
  }
}
