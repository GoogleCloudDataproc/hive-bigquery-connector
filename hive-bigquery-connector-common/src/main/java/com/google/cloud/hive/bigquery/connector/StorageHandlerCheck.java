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
 * Makes sure the connector's input format, output format, and committer only run for tables that
 * use the BigQuery storage handler.
 *
 * <p>The table property checks in {@link BigQueryStorageHandlerBase} only run because Hive calls
 * the storage handler, which it does exactly when the table's {@code storage_handler} property is
 * set. A native table (without {@code STORED BY}) could otherwise name the connector's input or
 * output format directly, skip those checks, and still have Hive copy its table properties
 * (including credentials) into the job configuration. Setting {@code storage_handler} by hand makes
 * Hive call the storage handler, so its checks run.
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
   * Checks a job configuration before computing input splits, then removes its storage_handler
   * property. Hive's HiveInputFormat passes one configuration to the input format of every table a
   * map work reads, adding each table's properties in turn and never removing any. Removing the
   * property makes sure a later table without the storage handler can't reuse this table's value.
   * The next BigQuery table sets it again from its own properties.
   */
  public static void checkAndClaimSplitConf(Configuration jobConf) {
    check(jobConf);
    jobConf.unset(STORAGE_HANDLER_KEY);
    checkCredentialsDigest(jobConf);
  }

  static String errorMessage() {
    return String.format(
        "The BigQuery connector's input format, output format, and SerDe can only be used by tables"
            + " created with STORED BY '%s'. Recreate the table with that clause.",
        STORAGE_HANDLER_CLASS);
  }
}
