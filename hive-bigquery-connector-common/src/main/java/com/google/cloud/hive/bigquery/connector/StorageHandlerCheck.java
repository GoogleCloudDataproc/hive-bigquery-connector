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
import org.apache.hadoop.hive.ql.plan.TableDesc;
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

  /** Job secret (Hive 3) that lets one getSplits() call run for the table it was recorded for. */
  static final Text SPLIT_CLAIM_SECRET = new Text("bq.connector.split.claim");

  /** Job secret (Hive 3) holding the digest of the compile-time credential settings. */
  static final Text DIGEST_SECRET = new Text(CredentialsDigest.DIGEST_KEY);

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

  /** Throws unless the given job configuration belongs to a BigQuery storage handler table. */
  public static void check(Configuration conf) {
    check(conf.get(STORAGE_HANDLER_KEY));
  }

  /** Throws unless the given table properties belong to a BigQuery storage handler table. */
  public static void check(Properties tableProperties) {
    check(tableProperties == null ? null : tableProperties.getProperty(STORAGE_HANDLER_KEY));
  }

  static void check(String storageHandler) {
    if (!isBigQueryStorageHandler(storageHandler)) {
      throw new IllegalArgumentException(errorMessage());
    }
  }

  /**
   * Throws unless the job configuration's credential settings match the digest the storage handler
   * recorded at compile time. A missing digest means the storage handler wasn't called for the
   * table, so it gets the same error as a missing storage handler.
   */
  public static void checkCredentialsDigest(Configuration jobConf) {
    if (!CredentialsDigest.isPresent(jobConf)) {
      throw new IllegalArgumentException(errorMessage());
    }
    CredentialsDigest.verify(jobConf);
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
      Credentials credentials = jobConf.getCredentials();
      if (credentials.getSecretKey(SPLIT_CLAIM_SECRET) == null) {
        throw new IllegalArgumentException(errorMessage());
      }
      credentials.removeSecretKey(SPLIT_CLAIM_SECRET);
      checkReadCredentialsDigest(jobConf);
    } else {
      check(jobConf);
      jobConf.unset(STORAGE_HANDLER_KEY);
      checkCredentialsDigest(jobConf);
    }
  }

  /**
   * Throws unless the job configuration's credential settings match the digest recorded at compile
   * time for the table being read: in the job secrets on Hive 3 (which a table property can't set),
   * or in the job properties otherwise.
   */
  public static void checkReadCredentialsDigest(JobConf jobConf) {
    if (!usesJobSecrets()) {
      checkCredentialsDigest(jobConf);
      return;
    }
    byte[] digest = jobConf.getCredentials().getSecretKey(DIGEST_SECRET);
    if (digest == null) {
      throw new IllegalArgumentException(errorMessage());
    }
    CredentialsDigest.verify(jobConf, new String(digest, StandardCharsets.UTF_8));
  }

  /** Returns the job secrets that the storage handler records for a table being read. */
  public static Map<String, String> createReadJobSecrets(Configuration compileTimeConf) {
    Map<String, String> secrets = new HashMap<>();
    secrets.put(SPLIT_CLAIM_SECRET.toString(), "true");
    secrets.put(DIGEST_SECRET.toString(), CredentialsDigest.compute(compileTimeConf));
    return secrets;
  }

  private static Boolean usesJobSecrets = null;

  /**
   * Returns true if this version of Hive copies storage handlers' job secrets into the job
   * configuration's credentials (Hive 3 and later: TableDesc.getJobSecrets()).
   */
  static synchronized boolean usesJobSecrets() {
    if (usesJobSecrets == null) {
      boolean found;
      try {
        TableDesc.class.getMethod("getJobSecrets");
        found = true;
      } catch (NoSuchMethodException e) {
        found = false;
      }
      usesJobSecrets = found;
    }
    return usesJobSecrets;
  }

  /** Overrides {@link #usesJobSecrets()} in tests. Pass null to restore the detection. */
  static synchronized void setUsesJobSecretsForTesting(Boolean value) {
    usesJobSecrets = value;
  }

  static String errorMessage() {
    return String.format(
        "The BigQuery connector's input format, output format, and SerDe can only be used by tables"
            + " created with STORED BY '%s'. Recreate the table with that clause.",
        STORAGE_HANDLER_CLASS);
  }
}
