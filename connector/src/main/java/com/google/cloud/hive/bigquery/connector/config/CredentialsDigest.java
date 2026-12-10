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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringEscapeUtils;
import org.apache.hadoop.conf.Configuration;

/**
 * Detects credential settings that reach the job configuration from another table in the query.
 *
 * <p>Hive copies the table properties of every table a job reads into the job configuration, and on
 * MapReduce one configuration is shared by all the tables in a map work. So a table without the
 * BigQuery storage handler (whose properties are never validated) can still change settings that
 * the connector or the GCS connector use for the connector's tables in the same query. At compile
 * time, the storage handler records a digest of those settings: for reads as a job secret (which
 * table properties can't set), and for writes as a job property (which Hive applies after the table
 * properties of the table being written, while other tables can only fill in missing keys). The
 * input and output formats then refuse to run if the job configuration doesn't match.
 *
 * <p>The digest is a SHA-256 hash of the effective (variable-substituted) values, so it doesn't
 * reveal them, and a non-credential property referenced as {@code ${...}} by a credential setting
 * can't change it unnoticed.
 *
 * <p>False-positive risk: if HiveServer2 and the workers have different settings for these keys, or
 * if they are in hive.conf.hidden.list (Hive blanks those in job configurations), queries fail with
 * a mismatch.
 */
public final class CredentialsDigest {

  /**
   * Which group of settings a digest covers:
   *
   * <ul>
   *   <li>{@link #CREDENTIALS}: cluster-only credential, impersonation, work-dir, GCS connector,
   *       filesystem implementation, and connector hook settings (never allowed as table
   *       properties).
   *   <li>{@link #READ}: {@link #CREDENTIALS} plus view/materialization settings (which may come
   *       from the BigQuery table being read, but not from another table).
   *   <li>{@link #WRITE}: {@link #CREDENTIALS} plus staging/write settings (which may come from the
   *       BigQuery table being written, but not from another table).
   * </ul>
   */
  public enum Scope {
    CREDENTIALS,
    READ,
    WRITE
  }

  /**
   * Digest of the covered settings. For reads this is a job secret covering {@link
   * Scope#CREDENTIALS} (used by the GCS access token provider on read-side tasks, including reduce
   * tasks that don't carry the input table's view properties); for writes this is a job property
   * covering {@link Scope#WRITE}.
   */
  public static final String DIGEST_KEY = "bq.connector.credentials.digest";

  /**
   * Job secret holding the {@link Scope#READ} digest (credentials plus view/materialization
   * settings for the BigQuery table being read).
   */
  public static final String READ_DIGEST_KEY = "bq.connector.read.digest";

  /** Job secret that proves the storage handler was called for the table being read. */
  public static final String SPLIT_CLAIM_KEY = "bq.connector.split.claim";

  /** Matched case-insensitively against the start of configuration keys (all scopes). */
  static final ImmutableList<String> COVERED_PREFIXES =
      ImmutableList.of(
          "bq.credentials.",
          "bq.access.token",
          "bq.impersonation.",
          "bq.work.dir.",
          // All GCS connector settings: credentials, endpoints, proxies, classes, encryption, ...
          "fs.gs.",
          "google.cloud.",
          "hive.bq.connector.");

  /** Matched case-insensitively against whole configuration keys (all scopes). */
  static final ImmutableSet<String> COVERED_KEYS =
      ImmutableSet.of("hadoop.security.credential.provider.path");

  /**
   * Read-only view and materialization settings, matched case-insensitively. Allowed on the
   * BigQuery table being read, but another table must not inject them.
   */
  static final ImmutableSet<String> READ_ONLY_COVERED_KEYS =
      ImmutableSet.of(
          "viewsenabled",
          "materializationproject",
          "viewmaterializationproject",
          "materializationdataset",
          "viewmaterializationdataset",
          "materializationexpirationtimeinminutes");

  /**
   * Write-only staging and write-mode settings, matched case-insensitively. Allowed on the BigQuery
   * table being written, but another table must not inject them.
   */
  static final ImmutableSet<String> WRITE_ONLY_COVERED_KEYS =
      ImmutableSet.of("bq.temp.gcs.path", "bq.write.method", "bq.write.at.least.once");

  /**
   * File system implementation classes, for example fs.gs.impl (but not fs.gs.impl.disable.cache).
   */
  private static final Pattern FS_IMPL_KEY =
      Pattern.compile("^fs\\.(abstractfilesystem\\.)?[^.]+\\.impl$");

  /**
   * GCS connector settings that the storage handler itself sets on job configurations after the
   * query is compiled, to make the GCS connector use the connector's credentials.
   */
  static final ImmutableSet<String> CONNECTOR_SET_KEYS =
      ImmutableSet.of(
          "fs.gs.auth.type",
          "fs.gs.auth.access.token.provider",
          "fs.gs.auth.access.token.provider.impl");

  private CredentialsDigest() {}

  static boolean isCovered(String key, Scope scope) {
    if (key == null) {
      return false;
    }
    String lowerKey = key.trim().toLowerCase(Locale.ROOT);
    if (CONNECTOR_SET_KEYS.contains(lowerKey)) {
      return false;
    }
    if (COVERED_KEYS.contains(lowerKey) || FS_IMPL_KEY.matcher(lowerKey).matches()) {
      return true;
    }
    if (scope == Scope.READ && READ_ONLY_COVERED_KEYS.contains(lowerKey)) {
      return true;
    }
    if (scope == Scope.WRITE && WRITE_ONLY_COVERED_KEYS.contains(lowerKey)) {
      return true;
    }
    for (String prefix : COVERED_PREFIXES) {
      if (lowerKey.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Pins covered, non-denied read properties from a BigQuery table's properties into its job
   * properties so {@code HiveInputFormat.addSplitsForGroup} ({@code copyTablePropertiesToConf},
   * override) and {@code FetchOperator}/{@code HiveInputFormat.getRecordReader} ({@code
   * copyTableJobPropertiesToConf}, fill-only for table properties but override for job properties)
   * apply the same effective values.
   */
  public static void pinReadTableProperties(
      Properties tableProperties, Map<String, String> jobProperties) {
    if (tableProperties == null) {
      return;
    }
    for (String key : new TreeSet<>(tableProperties.stringPropertyNames())) {
      if (isCovered(key, Scope.READ) && !TablePropertiesValidator.isDenied(key)) {
        String value = tableProperties.getProperty(key);
        if (value != null) {
          jobProperties.put(key.trim(), value);
        }
      }
    }
  }

  /** Returns the covered settings with their effective (variable-substituted) values. */
  static SortedMap<String, String> coveredSettings(Configuration conf, Scope scope) {
    SortedMap<String, String> settings = new TreeMap<>();
    for (Map.Entry<String, String> entry : conf) {
      String key = entry.getKey();
      if (isCovered(key, scope)) {
        settings.put(key, conf.get(key));
      }
    }
    return settings;
  }

  /** Returns the hex SHA-256 digest of the covered settings for {@code scope}. */
  public static String compute(Configuration conf, Scope scope) {
    MessageDigest sha256;
    try {
      sha256 = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
    for (Map.Entry<String, String> entry : coveredSettings(conf, scope).entrySet()) {
      // Length prefixes keep different key/value splits from producing the same input.
      update(sha256, entry.getKey());
      update(sha256, entry.getValue());
    }
    StringBuilder hex = new StringBuilder();
    for (byte b : sha256.digest()) {
      hex.append(String.format("%02x", b));
    }
    return hex.toString();
  }

  /**
   * Returns the hex SHA-256 digest of the covered settings in {@code conf} overlaid with the
   * table's own covered, non-denied properties for {@code scope}.
   *
   * <p>Only covered, non-denied keys are overlaid (never arbitrary table properties) so a table
   * cannot alter {@code ${...}} variable expansion inside covered cluster settings.
   *
   * <p>For {@link Scope#READ}, overlaid properties override session values (matching {@link
   * #pinReadTableProperties}). For {@link Scope#WRITE}, overlaid properties are fill-only with Java
   * string escaping (matching Hive's {@code Utilities.copyTableJobPropertiesToConf}, where session
   * values win).
   */
  @SuppressWarnings("deprecation")
  public static String compute(Configuration conf, Properties tableProperties, Scope scope) {
    if (tableProperties == null || tableProperties.isEmpty() || scope == Scope.CREDENTIALS) {
      return compute(conf, scope);
    }
    Configuration effective = null;
    for (String key : new TreeSet<>(tableProperties.stringPropertyNames())) {
      if (!isCovered(key, scope) || TablePropertiesValidator.isDenied(key)) {
        continue;
      }
      String value = tableProperties.getProperty(key);
      if (value == null) {
        continue;
      }
      String trimmedKey = key.trim();
      if (effective == null) {
        effective = new Configuration(conf);
      }
      if (scope == Scope.READ) {
        effective.set(trimmedKey, value);
      } else if (effective.get(trimmedKey) == null) {
        effective.set(trimmedKey, StringEscapeUtils.escapeJava(value));
      }
    }
    return compute(effective == null ? conf : effective, scope);
  }

  private static void update(MessageDigest digest, String s) {
    byte[] bytes = (s == null ? "" : s).getBytes(StandardCharsets.UTF_8);
    digest.update(String.valueOf(bytes.length).getBytes(StandardCharsets.UTF_8));
    digest.update((byte) ':');
    digest.update(bytes);
  }

  /**
   * Throws if the job configuration's covered settings for {@code scope} don't match the given
   * digest recorded at compile time.
   */
  public static void verify(Configuration jobConf, String expectedDigest, Scope scope) {
    if (expectedDigest == null || !expectedDigest.equals(compute(jobConf, scope))) {
      throw new IllegalArgumentException(errorMessage(coveredSettings(jobConf, scope).keySet()));
    }
  }

  static String errorMessage(Iterable<String> currentKeys) {
    return String.format(
        "The job configuration's credential settings differ from those when the query was"
            + " compiled. Another table in the query may set them as table properties, or the"
            + " HiveServer2 and worker configurations may differ (for example, because the"
            + " settings are in hive.conf.hidden.list). Credential settings in the job"
            + " configuration: %s",
        currentKeys);
  }
}
