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
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;

/**
 * Detects credential settings that reach the job configuration from another table in the query.
 *
 * <p>Hive copies the table properties of tables in a query into the job configuration, and on
 * MapReduce one configuration is shared across tables in a job. So a table without the BigQuery
 * storage handler (whose properties are never validated) can still change settings that the
 * connector or the GCS connector use for the connector's tables in the same query. At compile time,
 * the storage handler records a digest of those settings as a job property (which Hive applies
 * after the table properties of the table being written, while other tables can only fill in
 * missing keys). The output format and committer then refuse to run if the job configuration
 * doesn't match.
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
   *   <li>{@link #WRITE}: shared cluster-only credential/GCS/work-dir/hook settings plus
   *       staging/write settings (cluster or session-only; denied on BigQuery tables and never
   *       overlaid from table properties).
   * </ul>
   */
  public enum Scope {
    WRITE
  }

  /** Digest of the {@link Scope#WRITE} settings, recorded as a job property of output tables. */
  public static final String DIGEST_KEY = "bq.connector.credentials.digest";

  /** Matched case-insensitively against the start of configuration keys. */
  static final ImmutableList<String> COVERED_PREFIXES =
      ImmutableList.of(
          "bq.credentials.",
          "bq.access.token",
          "bq.impersonation.",
          "bq.work.dir.",
          // All GCS connector settings: credentials, endpoints, proxies, handler classes,
          // encryption, and anything a future GCS connector version adds
          "fs.gs.",
          "google.cloud.",
          "hive.bq.connector.");
  // mapreduce.job.credentials.* isn't covered: Hive's ExecDriver and launchers such as Oozie set
  // mapreduce.job.credentials.binary at job submission, after compile time.
  // hadoop.tmp.dir isn't covered (though it is denied on BigQuery tables): it always has a value
  // from core-default.xml, so the fill-only copies used on write paths (tasks and the AM committer
  // conf) can never override it.
  // hive.io.filter.* isn't covered (though it is denied on BigQuery tables): Hive populates it
  // per-table during split computation for predicate pushdown.

  /** Matched case-insensitively against whole configuration keys. */
  static final ImmutableSet<String> COVERED_KEYS =
      ImmutableSet.of("hadoop.security.credential.provider.path");

  /**
   * Write-only staging and write-mode settings, matched case-insensitively. Denied on BigQuery
   * tables and must only come from cluster/session configuration, so neither BigQuery tables nor
   * another table in the query can inject them.
   */
  static final ImmutableSet<String> WRITE_ONLY_COVERED_KEYS =
      ImmutableSet.of("bq.temp.gcs.path", "bq.write.method", "bq.write.at.least.once");

  /**
   * File system implementation classes, for example fs.gs.impl (but not
   * fs.hdfs.impl.disable.cache).
   */
  private static final Pattern FS_IMPL_KEY =
      Pattern.compile("^fs\\.(abstractfilesystem\\.)?[^.]+\\.impl$");

  private CredentialsDigest() {}

  static boolean isCovered(String key, Scope scope) {
    if (key == null) {
      return false;
    }
    String lowerKey = key.trim().toLowerCase(Locale.ROOT);
    if (COVERED_KEYS.contains(lowerKey) || FS_IMPL_KEY.matcher(lowerKey).matches()) {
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
