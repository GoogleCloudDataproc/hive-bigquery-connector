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
package com.google.cloud.hive.bigquery.connector.config;

import com.google.cloud.hive.bigquery.connector.utils.hcatalog.HCatalogUtils;
import com.google.common.collect.ImmutableSet;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.apache.hive.hcatalog.common.HCatConstants;

/**
 * Rejects table and SerDe properties that must only come from the cluster configuration.
 *
 * <p>Hive copies every TBLPROPERTIES and SERDEPROPERTIES entry into the job configuration, so
 * anyone who can create or alter a table could otherwise override credentials, impersonation, or
 * connector-internal settings for every user who queries that table.
 */
public final class TablePropertiesValidator {

  // Matched case-insensitively. Hadoop and Hive keys are case-sensitive, so an upper-case variant
  // wouldn't be read anyway; matching it too is defense in depth.
  static final ImmutableSet<String> DENIED_PREFIXES =
      ImmutableSet.of(
          // bq.credentials.key, bq.credentials.file
          "bq.credentials.",
          // bq.access.token, bq.access.token.provider.fqcn, bq.access.token.provider.config
          HiveBigQueryConfig.ACCESS_TOKEN_KEY,
          // bq.impersonation.service.account, and the .for.user.* and .for.group.* mappings
          "bq.impersonation.",
          // All Hadoop file system settings: the GCS connector's credentials, endpoints (which
          // receive the bearer token), proxies, and authorization handler classes, as well as
          // fs.<scheme>.impl classes that Hadoop loads
          "fs.",
          // google.cloud.auth.service.account.json.keyfile, and the GCS connector's legacy
          // google.cloud.* names for the same kinds of settings
          "google.cloud.",
          // Hadoop credential providers, auth, and security managers
          "hadoop.security.",
          // Location of the connector's work files (job details), and its file system scheme
          "bq.work.dir.",
          // Local files that Hadoop loads into the job's credentials (job secrets)
          "mapreduce.job.credentials.",
          // HCatalog job info objects (Java-serialized) and other HCatalog job settings
          HCatConstants.HCAT_KEY_BASE,
          // Internal test hooks
          "hive.bq.connector.",
          // Serialized Kryo filter expressions and objects
          "hive.io.filter.",
          // Hive authorization and authentication managers
          "hive.security.",
          // Jars, files, and archives added to task classpaths
          "hive.added.");

  static final ImmutableSet<String> DENIED_KEYS =
      ImmutableSet.of(
          HiveBigQueryConfig.OUTPUT_TABLES_KEY,
          HiveBigQueryConfig.CREATE_TABLES_KEY,
          HiveBigQueryConfig.THIS_IS_AN_OUTPUT_JOB,
          HiveBigQueryConfig.QUERY_ID,
          HCatalogUtils.HCAT_OUTPUT_SCHEMA,
          CredentialsDigest.DIGEST_KEY,
          CredentialsDigest.READ_DIGEST_KEY,
          CredentialsDigest.SPLIT_CLAIM_KEY,
          CredentialsDigest.SPLIT_DIGEST_KEY,
          CredentialsDigest.HCAT_INPUT_MARKER_KEY,
          CredentialsDigest.READ_SESSION_VALUES_KEY,
          // Write-mode and staging options are read only from cluster/session configuration
          HiveBigQueryConfig.TEMP_GCS_PATH_KEY,
          HiveBigQueryConfig.WRITE_METHOD_KEY,
          HiveBigQueryConfig.WRITE_AT_LEAST_ONCE_KEY,
          // Query plan, deserialization, code/JAR loading, hooks, committers, and work-dir paths
          "hive.exec.plan",
          "hive.rpc.query.plan",
          "has.map.work",
          "has.reduce.work",
          "sarg.pushdown",
          "hive.aux.jars.path",
          "hive.reloadable.aux.jars.path",
          "hive.jar.path",
          "hive.jar.directory",
          "hive.exec.pre.hooks",
          "hive.exec.post.hooks",
          "hive.exec.failure.hooks",
          "hive.exec.driver.run.hooks",
          "hive.query.lifetime.hooks",
          "hive.semantic.analyzer.hook",
          "hive.io.exception.handlers",
          "hive.execution.engine",
          "mapred.output.committer.class",
          "mapreduce.outputcommitter.class",
          "hive.tez.mapreduce.output.committer.class",
          "hadoop.tmp.dir",
          "hive.query.id",
          "hive.tez.vertex.index",
          "mapred.task.id",
          "mapreduce.task.attempt.id",
          "pig.script.id",
          "pig.job.submitted.timestamp",
          "mapreduce.workflow.id",
          "io.serializations",
          "io.compression.codecs");

  private static final Pattern SAFE_TABLE_NAME =
      Pattern.compile("^[A-Za-z0-9_]+(\\.[A-Za-z0-9_]+)?$");

  private static final Pattern SAFE_KEY = Pattern.compile("^[A-Za-z0-9._-]+$");

  private TablePropertiesValidator() {}

  /** Returns true if the given table or SerDe property name is not allowed. */
  public static boolean isDenied(String key) {
    if (key == null) {
      return false;
    }
    // Hadoop's Configuration.set() trims property names, so " bq.access.token" in a table property
    // ends up as "bq.access.token" in the job configuration. String.trim() removes the same
    // characters (all code points up to U+0020).
    String lowerCaseKey = key.trim().toLowerCase(Locale.ROOT);
    if (DENIED_KEYS.contains(lowerCaseKey)) {
      return true;
    }
    for (String prefix : DENIED_PREFIXES) {
      if (lowerCaseKey.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns the sorted names of the denied properties found in the given maps (for example, the
   * table parameters and the SerDe parameters). Null maps are ignored.
   */
  @SafeVarargs
  public static SortedSet<String> findDeniedKeys(Map<String, String>... paramMaps) {
    SortedSet<String> deniedKeys = new TreeSet<>();
    for (Map<String, String> params : paramMaps) {
      if (params == null) {
        continue;
      }
      for (String key : params.keySet()) {
        if (isDenied(key)) {
          deniedKeys.add(key);
        }
      }
    }
    return deniedKeys;
  }

  /**
   * Returns the sorted names of the denied properties found in the given {@link Properties}
   * (including keys inherited from default properties).
   */
  public static SortedSet<String> findDeniedKeys(Properties properties) {
    SortedSet<String> deniedKeys = new TreeSet<>();
    if (properties == null) {
      return deniedKeys;
    }
    for (String key : properties.stringPropertyNames()) {
      if (isDenied(key)) {
        deniedKeys.add(key);
      }
    }
    return deniedKeys;
  }

  /** Returns a copy of the given table parameters without the denied properties. */
  public static Map<String, String> withoutDeniedKeys(Map<String, String> tableParameters) {
    Map<String, String> result = new HashMap<>();
    if (tableParameters != null) {
      for (Map.Entry<String, String> entry : tableParameters.entrySet()) {
        if (!isDenied(entry.getKey())) {
          result.put(entry.getKey(), entry.getValue());
        }
      }
    }
    return result;
  }

  /**
   * Error message for CREATE TABLE and ALTER TABLE. Lists the property names only, never their
   * values, since the values may be secrets.
   */
  public static String createOrAlterErrorMessage(SortedSet<String> deniedKeys) {
    return String.format(
        "Table properties %s are not allowed on BigQuery tables because they control credentials,"
            + " impersonation, or connector internals. Set credential and impersonation options in"
            + " the cluster configuration (hive-site.xml) instead.",
        deniedKeys);
  }

  /**
   * Error message for reads and writes on an existing table that has denied properties. Lists the
   * property names only, never their values, since the values may be secrets.
   */
  public static String readWriteErrorMessage(String tableName, SortedSet<String> deniedKeys) {
    // The table name comes from the `name` table property and the keys from the table itself, so
    // a table owner controls both. Only embed them in the suggested SQL if they're plain names.
    String sqlTableName =
        tableName != null && SAFE_TABLE_NAME.matcher(tableName).matches() ? tableName : "<table>";
    StringBuilder quotedKeys = new StringBuilder();
    for (String key : deniedKeys) {
      if (!SAFE_KEY.matcher(key).matches()) {
        quotedKeys = new StringBuilder("<the keys listed above>");
        break;
      }
      if (quotedKeys.length() > 0) {
        quotedKeys.append(", ");
      }
      quotedKeys.append('\'').append(key).append('\'');
    }
    return String.format(
        "BigQuery table %s has table or SerDe properties that are not allowed for security"
            + " reasons: %s. Ask an administrator to remove them: ALTER TABLE %s UNSET"
            + " TBLPROPERTIES (%s). Credential and impersonation options must be set in the"
            + " cluster configuration. For SERDEPROPERTIES, drop and recreate the table (for a"
            + " managed table, first run ALTER TABLE %s SET TBLPROPERTIES ('EXTERNAL'='TRUE') so"
            + " that dropping it doesn't delete the BigQuery data).",
        tableName, deniedKeys, sqlTableName, quotedKeys, sqlTableName);
  }

  /**
   * Same as {@link #readWriteErrorMessage}, for Hive versions that don't allow any ALTER TABLE on
   * non-native tables (Hive 1.x and 2.x), so it doesn't suggest ALTER TABLE statements.
   */
  public static String readWriteErrorMessageWithoutAlterTable(
      String tableName, SortedSet<String> deniedKeys) {
    return String.format(
        "BigQuery table %s has table or SerDe properties that are not allowed for security"
            + " reasons: %s. Credential and impersonation options must be set in the cluster"
            + " configuration. This version of Hive doesn't allow ALTER TABLE on BigQuery tables,"
            + " so ask an administrator to remove the properties directly in the Hive metastore,"
            + " or to drop and recreate the table (dropping a managed table also deletes its"
            + " BigQuery table).",
        tableName, deniedKeys);
  }
}
