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

import com.google.cloud.hive.bigquery.connector.StorageHandlerCheck;
import com.google.common.collect.ImmutableSet;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * Rejects table and SerDe properties that control credentials, impersonation, or connector
 * internals.
 *
 * <p>Hive copies every table and SerDe property into the job configuration, where it is
 * indistinguishable from a cluster or session setting. Anyone who can create or alter a table could
 * otherwise choose the credentials (or the token provider class) used by everyone who queries that
 * table. These options must only come from the cluster configuration.
 */
public final class TablePropertiesValidator {

  /** Matched case-insensitively against the start of table and SerDe property names. */
  static final ImmutableSet<String> DENIED_PREFIXES =
      ImmutableSet.of(
          "bq.credentials.", // bq.credentials.key, bq.credentials.file
          "bq.access.token", // bq.access.token, bq.access.token.provider.fqcn/.config
          "bq.impersonation.", // bq.impersonation.service.account[.for.user.*|.for.group.*]
          "bq.work.dir.", // location of the job details files read by writers and committers
          // Hadoop file system settings, including the GCS connector's credentials, endpoints,
          // proxies, and classes (fs.gs.auth.*, fs.gs.storage.root.url, fs.<scheme>.impl, ...)
          "fs.",
          "google.cloud.", // GCS connector credentials, endpoints, and proxies
          "hadoop.security.", // credential providers, auth, and security managers
          "mapreduce.lib.hcat", // HCatalog job info (serialized Java objects)
          "mapreduce.job.credentials.", // files Hadoop loads into the job's credentials
          "hive.bq.connector.", // connector test hooks
          "hive.io.filter.", // serialized Kryo filter expressions and objects
          "hive.security.", // Hive authorization and authentication managers
          "hive.added."); // jars, files, and archives added to task classpaths

  /**
   * Matched case-insensitively against whole table and SerDe property names. Some of these keys
   * aren't read on this branch; the list is kept identical across release lines.
   */
  static final ImmutableSet<String> DENIED_KEYS =
      ImmutableSet.of(
          HiveBigQueryConfig.OUTPUT_TABLES_KEY,
          HiveBigQueryConfig.CREATE_TABLES_KEY,
          HiveBigQueryConfig.THIS_IS_AN_OUTPUT_JOB,
          "bq.connector.query.id",
          "hcat.output.schema",
          CredentialsDigest.DIGEST_KEY,
          CredentialsDigest.READ_DIGEST_KEY,
          CredentialsDigest.READ_SESSION_VALUES_KEY,
          CredentialsDigest.SPLIT_CLAIM_KEY,
          StorageHandlerCheck.GCS_TOKEN_KEY,
          // Query plan, deserialization, code/JAR loading, hooks, task ID, and work-dir path keys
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
    // Hadoop's Configuration.set() trims names (String.trim() strips every char <= U+0020), so
    // " bq.access.token" lands in the job configuration as "bq.access.token" when Hive copies the
    // table properties. Hadoop keys are case-sensitive, so an upper-case variant wouldn't be read
    // today; matching case-insensitively is defense in depth.
    String lowerKey = key.trim().toLowerCase(Locale.ROOT);
    if (DENIED_KEYS.contains(lowerKey)) {
      return true;
    }
    for (String prefix : DENIED_PREFIXES) {
      if (lowerKey.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  /** Returns the sorted denied keys found in the given parameter maps. Null maps are skipped. */
  @SafeVarargs
  public static SortedSet<String> findDeniedKeys(Map<String, String>... paramMaps) {
    SortedSet<String> denied = new TreeSet<>();
    for (Map<String, String> params : paramMaps) {
      if (params == null) {
        continue;
      }
      for (String key : params.keySet()) {
        if (isDenied(key)) {
          denied.add(key);
        }
      }
    }
    return denied;
  }

  /** Returns the sorted denied keys found in the given properties. */
  public static SortedSet<String> findDeniedKeys(Properties properties) {
    SortedSet<String> denied = new TreeSet<>();
    if (properties == null) {
      return denied;
    }
    for (String key : properties.stringPropertyNames()) {
      if (isDenied(key)) {
        denied.add(key);
      }
    }
    return denied;
  }

  /** Returns a mutable copy of the given parameters without the denied keys. */
  public static Map<String, String> withoutDeniedKeys(Map<String, String> params) {
    Map<String, String> result = new HashMap<>();
    if (params == null) {
      return result;
    }
    for (Map.Entry<String, String> entry : params.entrySet()) {
      if (!isDenied(entry.getKey())) {
        result.put(entry.getKey(), entry.getValue());
      }
    }
    return result;
  }

  /** Error message for CREATE TABLE and ALTER TABLE. Lists keys only: the values may be secrets. */
  public static String createOrAlterErrorMessage(SortedSet<String> deniedKeys) {
    return String.format(
        "Table properties %s are not allowed on BigQuery tables because they control credentials,"
            + " impersonation, or connector internals. Set credential and impersonation options in"
            + " the cluster configuration (hive-site.xml) instead.",
        deniedKeys);
  }

  /**
   * Error message for reads and writes of an existing table. Lists keys only: the values may be
   * secrets.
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
}
