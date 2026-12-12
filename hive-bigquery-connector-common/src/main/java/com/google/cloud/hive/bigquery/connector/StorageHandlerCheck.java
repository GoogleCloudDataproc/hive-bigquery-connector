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
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.security.Credentials;

/**
 * Makes sure the connector's input format, output format, and committer only run for tables that
 * use the BigQuery storage handler.
 *
 * <p>The table property checks in {@link BigQueryStorageHandlerBase} only run because Hive calls
 * the storage handler, which it does exactly when the table's {@code storage_handler} property is
 * set. A native table (without {@code STORED BY}) could otherwise name the connector's input or
 * output format directly, skip those checks, and still have Hive copy its table properties
 * (including credentials) into the job configuration. Setting {@code storage_handler} by hand makes
 * Hive call the storage handler, so its checks run.
 *
 * <p>Known limitation on Hive 1 and 2: without job secrets, the read checks rely on the job
 * configuration, which table properties can change. A native table can set " storage_handler"
 * (which Hadoop trims into storage_handler, while Hive doesn't treat the table as using a storage
 * handler) and a credentials digest it computed itself. With MapReduce, another table read in the
 * same map work can also leave its properties in the shared job configuration. The README documents
 * this.
 */
public final class StorageHandlerCheck {

  static final String STORAGE_HANDLER_KEY = hive_metastoreConstants.META_TABLE_STORAGE;

  /**
   * The storage handler class of the Hive-version-specific connector modules. They all use the same
   * name, but the class itself isn't visible from this common module.
   */
  public static final String STORAGE_HANDLER_CLASS =
      "com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler";

  private StorageHandlerCheck() {}

  /**
   * Returns true if the given class name is the BigQuery storage handler or a subclass of it. The
   * name isn't trimmed: Hive only calls the storage handler if the name matches a class exactly.
   */
  static boolean isBigQueryStorageHandler(String className) {
    if (className == null) {
      return false;
    }
    if (className.equals(STORAGE_HANDLER_CLASS)) {
      return true;
    }
    try {
      // initialize=false: the name comes from table properties, so don't run any static code.
      Class<?> clazz =
          Class.forName(className, false, BigQueryStorageHandlerBase.class.getClassLoader());
      return BigQueryStorageHandlerBase.class.isAssignableFrom(clazz);
    } catch (ClassNotFoundException | LinkageError e) {
      return false;
    }
  }

  /**
   * Throws unless the given job configuration belongs to a BigQuery storage handler table. This
   * isn't safe against table properties: Hadoop trims configuration keys, so a table property named
   * " storage_handler" (which makes Hive skip the storage handler) passes. Only use it where
   * nothing better is available: reads on Hive 1 and 2, and HCatalog writes (getRecordWriter).
   */
  public static void check(Configuration conf) {
    check(conf.get(STORAGE_HANDLER_KEY));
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
   * Checks a job configuration before computing input splits, then claims it so that a later table
   * in the same job configuration can't reuse the check.
   *
   * <p>Hive's HiveInputFormat passes one configuration to the input format of every table a map
   * work reads, adding each table's properties in turn and never removing any. On Hive 3, the
   * storage handler records a claim in the table's job secrets, which Hive adds to the job
   * configuration's credentials for that table only, and which a table property can't set. Other
   * Hive versions have no job secrets, so the check falls back to the storage_handler property,
   * which this method removes for the same reason. See {@link #usesJobSecrets()}.
   */
  public static void checkAndClaimSplitConf(JobConf jobConf) {
    if (usesJobSecrets()) {
      assertNoCredentialsFiles(jobConf);
      if (getSecret(jobConf, CredentialsDigest.SPLIT_CLAIM_KEY) == null) {
        throw new IllegalArgumentException(errorMessage());
      }
      jobConf.getCredentials().removeSecretKey(new Text(CredentialsDigest.SPLIT_CLAIM_KEY));
      String splitDigest = getSecret(jobConf, CredentialsDigest.SPLIT_DIGEST_KEY);
      if (splitDigest != null) {
        jobConf.getCredentials().removeSecretKey(new Text(CredentialsDigest.SPLIT_DIGEST_KEY));
        CredentialsDigest.verify(jobConf, splitDigest, CredentialsDigest.Scope.READ);
      } else {
        checkReadCredentialsDigest(jobConf);
      }
    } else {
      check(jobConf);
      jobConf.unset(STORAGE_HANDLER_KEY);
      checkReadCredentialsDigest(jobConf);
    }
  }

  /**
   * Throws unless the job configuration's read-scoped settings (credentials and view
   * materialization) match the digest recorded at compile time for the table being read: in the job
   * secrets on Hive 3 (which a table property can't set), or in the job properties otherwise.
   *
   * <p>Tasks only read splits computed by {@link #checkAndClaimSplitConf}, so the credentials file
   * check isn't repeated here (on MapReduce, {@code mapreduce.job.credentials.binary} legitimately
   * differs from a YARN task's own {@code HADOOP_TOKEN_FILE_LOCATION}).
   */
  public static void checkReadCredentialsDigest(JobConf jobConf) {
    String expected =
        usesJobSecrets()
            ? getSecret(jobConf, CredentialsDigest.READ_DIGEST_KEY)
            // getRaw: the recorded value must not go through ${...} expansion
            : jobConf.getRaw(CredentialsDigest.READ_DIGEST_KEY);
    if (expected == null) {
      throw new IllegalArgumentException(errorMessage());
    }
    CredentialsDigest.verify(jobConf, expected, CredentialsDigest.Scope.READ);
  }

  static final String CREDENTIALS_JSON_KEY = "mapreduce.job.credentials.json";

  static final String CREDENTIALS_BINARY_KEY = "mapreduce.job.credentials.binary";

  static final String CREDENTIALS_FILES_ERROR =
      "The job configuration sets mapreduce.job.credentials.json or an unexpected"
          + " mapreduce.job.credentials.binary, which the BigQuery connector doesn't allow. Remove"
          + " these properties from the tables in the query.";

  /**
   * Throws if the job configuration makes Hadoop load a local file into the job's credentials,
   * which could add job secrets that the storage handler didn't record. A table property can set
   * these keys (Hive copies the output tables' properties into the submitted job's configuration).
   * The only legitimate case is the credentials file that the launcher of this process provides.
   */
  static void assertNoCredentialsFiles(JobConf jobConf) {
    assertNoCredentialsFiles(jobConf, System.getenv("HADOOP_TOKEN_FILE_LOCATION"));
  }

  static void assertNoCredentialsFiles(JobConf jobConf, String expectedTokenFileLocation) {
    if (jobConf.get(CREDENTIALS_JSON_KEY) != null) {
      throw new IllegalArgumentException(CREDENTIALS_FILES_ERROR);
    }
    String binary = jobConf.get(CREDENTIALS_BINARY_KEY);
    if (binary != null && !binary.equals(expectedTokenFileLocation)) {
      throw new IllegalArgumentException(CREDENTIALS_FILES_ERROR);
    }
  }

  /**
   * Throws unless the job configuration's write-scoped settings (credentials and staging/write
   * options) match the digest the storage handler recorded as a job property of the output table at
   * compile time. A missing digest means the storage handler wasn't called for the table, so it
   * gets the same error as a missing storage handler.
   */
  public static void checkWriteCredentialsDigest(Configuration jobConf) {
    // getRaw: the recorded value must not go through ${...} expansion
    String expected = jobConf.getRaw(CredentialsDigest.DIGEST_KEY);
    if (expected == null) {
      throw new IllegalArgumentException(errorMessage());
    }
    CredentialsDigest.verify(jobConf, expected, CredentialsDigest.Scope.WRITE);
  }

  /** Returns the job secrets that the storage handler records for a table being read. */
  public static Map<String, String> createReadJobSecrets(Configuration compileTimeConf) {
    return createReadJobSecrets(compileTimeConf, null);
  }

  /**
   * Returns the job secrets that the storage handler records for a table being read, overlaying the
   * table's own covered, non-denied read properties onto {@code compileTimeConf}.
   */
  public static Map<String, String> createReadJobSecrets(
      Configuration compileTimeConf, Properties tableProperties) {
    return createReadJobSecrets(compileTimeConf, tableProperties, null);
  }

  /**
   * Returns the job secrets that the storage handler records for a table being read, overlaying the
   * table's own covered, non-denied read properties onto {@code compileTimeConf}. When {@code
   * splitConfOverrides} (such as Hive 3 HCatalog's {@code hive-site.xml} overrides unpacked only
   * during {@code HCatBaseInputFormat.getSplits}) changes the read digest, also records {@link
   * CredentialsDigest#SPLIT_DIGEST_KEY} for split computation while keeping {@link
   * CredentialsDigest#READ_DIGEST_KEY} for task record readers.
   */
  public static Map<String, String> createReadJobSecrets(
      Configuration compileTimeConf,
      Properties tableProperties,
      Map<String, String> splitConfOverrides) {
    Map<String, String> secrets = new HashMap<>();
    secrets.put(CredentialsDigest.SPLIT_CLAIM_KEY, "true");
    String taskDigest =
        CredentialsDigest.compute(compileTimeConf, tableProperties, CredentialsDigest.Scope.READ);
    secrets.put(CredentialsDigest.READ_DIGEST_KEY, taskDigest);
    secrets.put(
        CredentialsDigest.READ_SESSION_VALUES_KEY,
        CredentialsDigest.encodeReadSessionValues(compileTimeConf));
    if (splitConfOverrides != null && !splitConfOverrides.isEmpty()) {
      Configuration splitConf = new Configuration(compileTimeConf);
      for (Map.Entry<String, String> entry : splitConfOverrides.entrySet()) {
        if (entry.getKey() != null && entry.getValue() != null) {
          splitConf.set(entry.getKey(), entry.getValue());
        }
      }
      String splitDigest =
          CredentialsDigest.compute(splitConf, tableProperties, CredentialsDigest.Scope.READ);
      // Always record SPLIT_DIGEST_KEY when splitConfOverrides is non-empty so a multi-HCatLoader
      // job overwrites any stale SPLIT_DIGEST_KEY left in shared Credentials by an earlier loader.
      secrets.put(CredentialsDigest.SPLIT_DIGEST_KEY, splitDigest);
    }
    return secrets;
  }

  /**
   * Restores the pre-overlay HS2 session values for read-only covered keys on MapReduce's shared
   * {@code newjob} after split computation, and removes the snapshot key.
   */
  public static void restoreMrReadSessionValues(JobConf jobConf) {
    String encoded;
    if (usesJobSecrets()) {
      encoded = getSecret(jobConf, CredentialsDigest.READ_SESSION_VALUES_KEY);
      if (jobConf.getCredentials() != null) {
        jobConf
            .getCredentials()
            .removeSecretKey(new Text(CredentialsDigest.READ_SESSION_VALUES_KEY));
      }
    } else {
      encoded = jobConf.getRaw(CredentialsDigest.READ_SESSION_VALUES_KEY);
      jobConf.unset(CredentialsDigest.READ_SESSION_VALUES_KEY);
    }
    if (encoded != null) {
      CredentialsDigest.restoreReadSessionValues(jobConf, encoded);
    }
  }

  private static Boolean usesJobSecretsForTesting = null;

  /**
   * Returns true if this Hive connector module uses storage handler job secrets (Hive 3 and later:
   * {@code configureInputJobCredentials} / {@code TableDesc.getJobSecrets}).
   */
  static synchronized boolean usesJobSecrets() {
    if (usesJobSecretsForTesting != null) {
      return usesJobSecretsForTesting;
    }
    return HiveCompat.getInstance().supportsJobSecrets();
  }

  /** Overrides {@link #usesJobSecrets()} in tests. Pass null to restore the HiveCompat lookup. */
  static synchronized void setUsesJobSecretsForTesting(Boolean value) {
    usesJobSecretsForTesting = value;
  }

  public static String errorMessage() {
    return String.format(
        "The BigQuery connector's input format and output format can only be used by tables"
            + " created with STORED BY '%s'. Recreate the table with that clause.",
        STORAGE_HANDLER_CLASS);
  }
}
