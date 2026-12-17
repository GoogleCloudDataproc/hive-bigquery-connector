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
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;

/**
 * Makes sure the connector's output format and committer only run for tables that use the BigQuery
 * storage handler.
 *
 * <p>The table property checks in {@link BigQueryStorageHandlerBase} only run because Hive calls
 * the storage handler, which it does exactly when the table's {@code storage_handler} property is
 * set. A native table (without {@code STORED BY}) could otherwise name the connector's output
 * format directly, skip those checks, and still have Hive copy its table properties (including
 * credentials) into the job configuration. Setting {@code storage_handler} by hand makes Hive call
 * the storage handler, so its checks run.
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
   * nothing better is available, such as HCatalog writes (getRecordWriter).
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

  public static String errorMessage() {
    return String.format(
        "The BigQuery connector's input format and output format can only be used by tables"
            + " created with STORED BY '%s'. Recreate the table with that clause.",
        STORAGE_HANDLER_CLASS);
  }
}
