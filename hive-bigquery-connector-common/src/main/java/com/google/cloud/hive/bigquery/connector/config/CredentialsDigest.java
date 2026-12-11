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
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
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
   *   <li>{@link #READ}: shared cluster-only credential/GCS/work-dir/hook settings plus
   *       view/materialization settings (which may come from the BigQuery table being read, but not
   *       from another table).
   *   <li>{@link #WRITE}: shared cluster-only settings plus staging/write settings (which may come
   *       from the BigQuery table being written, but not from another table).
   * </ul>
   */
  public enum Scope {
    READ,
    WRITE
  }

  /** Digest of the {@link Scope#WRITE} settings, recorded as a job property of output tables. */
  public static final String DIGEST_KEY = "bq.connector.credentials.digest";

  /**
   * Digest of the {@link Scope#READ} settings. Recorded as a job secret on Hive 3 (and as a job
   * property on Hive 1 and 2) so reads and writes never overwrite each other's digest in a shared
   * MapReduce job configuration.
   */
  public static final String READ_DIGEST_KEY = "bq.connector.read.digest";

  /** Job secret that proves the storage handler was called for the table being read. */
  public static final String SPLIT_CLAIM_KEY = "bq.connector.split.claim";

  /**
   * Optional Hive 3 job secret holding the {@link Scope#READ} digest for HCatalog split computation
   * when HCatalog unpacks {@code hive-site.xml} overrides into the split job configuration (which
   * differs from the task record reader's job configuration).
   */
  public static final String SPLIT_DIGEST_KEY = "bq.connector.split.digest";

  /**
   * Internal marker recorded in Hive 1 read {@code jobProperties} ({@code "true"} for HCatalog
   * reads, {@code "false"} for regular Hive reads) so {@code BigQueryInputFormat} only defers
   * {@code InputJobInfo} deserialization for genuine Hive 1 HCatalog reads (where {@code
   * InputJobInfo.partitions} is null during {@code configureInputJobProperties}). Covered by {@link
   * Scope#READ} and denied as a table property.
   */
  public static final String HCAT_INPUT_MARKER_KEY = "bq.connector.hcat.input";

  /**
   * Snapshot of the pre-overlay HS2 session values for {@link #READ_ONLY_COVERED_KEYS}, recorded as
   * a job secret on Hive 3 and as a job property on Hive 1 and 2. Used by {@code
   * BigQueryInputFormat.getSplits} on MapReduce to restore the shared {@code newjob} after a
   * BigQuery view table's split computation so its {@code viewsEnabled}/{@code materialization*}
   * table properties don't leak into the next BigQuery table in the same map work.
   */
  public static final String READ_SESSION_VALUES_KEY = "bq.connector.read.session.values";

  private static final String READ_SESSION_VALUES_PREFIX = "v1;";

  /** Matched case-insensitively against the start of configuration keys (both scopes). */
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
  // mapreduce.job.credentials.binary at job submission, after compile time. StorageHandlerCheck
  // refuses unexpected values instead.
  // hadoop.tmp.dir isn't covered (though it is denied on BigQuery tables): it always has a value
  // from core-default.xml, so the fill-only copies used on write paths (tasks and the AM committer
  // conf) can never override it, and reads don't use the work dir.
  // hive.io.filter.* isn't covered (though it is denied on BigQuery tables): Hive populates it
  // per-table during split computation for predicate pushdown.

  /** Matched case-insensitively against whole configuration keys (both scopes). */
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
          "materializationexpirationtimeinminutes",
          HCAT_INPUT_MARKER_KEY);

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

  private CredentialsDigest() {}

  static boolean isReadOnlyCoveredKey(String key) {
    return key != null && READ_ONLY_COVERED_KEYS.contains(key.trim().toLowerCase(Locale.ROOT));
  }

  /**
   * Encodes all entries in {@code conf} whose normalized name is in {@link #READ_ONLY_COVERED_KEYS}
   * using their exact raw keys and raw (unsubstituted) values. Always returns a non-empty string
   * (prefixed with {@code "v1;"}) so an empty snapshot can be distinguished from an absent secret.
   */
  public static String encodeReadSessionValues(Configuration conf) {
    SortedMap<String, String> sessionValues = new TreeMap<>();
    for (Map.Entry<String, String> entry : conf) {
      String key = entry.getKey();
      if (isReadOnlyCoveredKey(key)) {
        String raw = conf.getRaw(key);
        if (raw != null) {
          sessionValues.put(key, raw);
        }
      }
    }
    StringBuilder sb = new StringBuilder(READ_SESSION_VALUES_PREFIX);
    for (Map.Entry<String, String> entry : sessionValues.entrySet()) {
      sb.append(entry.getKey().length()).append(':').append(entry.getKey());
      sb.append(entry.getValue().length()).append(':').append(entry.getValue());
    }
    return sb.toString();
  }

  static Map<String, String> decodeReadSessionValues(String encoded) {
    if (encoded == null || !encoded.startsWith(READ_SESSION_VALUES_PREFIX)) {
      throw new IllegalArgumentException("Malformed read session values snapshot");
    }
    Map<String, String> values = new LinkedHashMap<>();
    int pos = READ_SESSION_VALUES_PREFIX.length();
    while (pos < encoded.length()) {
      int kColon = encoded.indexOf(':', pos);
      if (kColon < 0) {
        throw new IllegalArgumentException("Malformed read session values snapshot");
      }
      int kLen;
      try {
        kLen = Integer.parseInt(encoded.substring(pos, kColon));
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("Malformed read session values snapshot", e);
      }
      int kStart = kColon + 1;
      int kEnd = kStart + kLen;
      if (kLen < 0 || kEnd > encoded.length()) {
        throw new IllegalArgumentException("Malformed read session values snapshot");
      }
      String key = encoded.substring(kStart, kEnd);
      if (!isReadOnlyCoveredKey(key)) {
        throw new IllegalArgumentException("Unexpected key in read session values snapshot");
      }
      pos = kEnd;
      int vColon = encoded.indexOf(':', pos);
      if (vColon < 0) {
        throw new IllegalArgumentException("Malformed read session values snapshot");
      }
      int vLen;
      try {
        vLen = Integer.parseInt(encoded.substring(pos, vColon));
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("Malformed read session values snapshot", e);
      }
      int vStart = vColon + 1;
      int vEnd = vStart + vLen;
      if (vLen < 0 || vEnd > encoded.length()) {
        throw new IllegalArgumentException("Malformed read session values snapshot");
      }
      String val = encoded.substring(vStart, vEnd);
      values.put(key, val);
      pos = vEnd;
    }
    return values;
  }

  /**
   * Unsets every key in {@code jobConf} matching {@link #READ_ONLY_COVERED_KEYS} (in any casing)
   * and restores the exact raw entries from {@code encodedSnapshot}.
   */
  public static void restoreReadSessionValues(Configuration jobConf, String encodedSnapshot) {
    Map<String, String> sessionValues = decodeReadSessionValues(encodedSnapshot);
    List<String> keysToUnset = new ArrayList<>();
    for (Map.Entry<String, String> entry : jobConf) {
      if (isReadOnlyCoveredKey(entry.getKey())) {
        keysToUnset.add(entry.getKey());
      }
    }
    for (String key : keysToUnset) {
      jobConf.unset(key);
    }
    for (Map.Entry<String, String> entry : sessionValues.entrySet()) {
      jobConf.set(entry.getKey(), entry.getValue());
    }
  }

  static boolean isCovered(String key, Scope scope) {
    if (key == null) {
      return false;
    }
    String lowerKey = key.trim().toLowerCase(Locale.ROOT);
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
   * override), {@code FetchOperator}/{@code HiveInputFormat.getRecordReader} ({@code
   * copyTableJobPropertiesToConf}, fill-only for table properties but override for job properties),
   * and HCatalog all apply the same effective values.
   */
  public static void pinReadTableProperties(
      Properties tableProperties, Map<String, String> jobProperties) {
    if (tableProperties == null || jobProperties == null) {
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

  /**
   * Pins covered, non-denied write properties from a BigQuery table's properties into its job
   * properties when the session configuration does not already set them. This matches Hive's
   * fill-only write semantics (session wins) while ensuring HCatalog writes (which copy {@code
   * jobProperties} rather than {@code tableDesc.getProperties()}) receive the same effective
   * settings as the write digest.
   */
  public static void pinWriteTableProperties(
      Configuration sessionConf, Properties tableProperties, Map<String, String> jobProperties) {
    if (tableProperties == null || jobProperties == null) {
      return;
    }
    for (String key : new TreeSet<>(tableProperties.stringPropertyNames())) {
      if (isCovered(key, Scope.WRITE) && !TablePropertiesValidator.isDenied(key)) {
        String value = tableProperties.getProperty(key);
        String trimmedKey = key.trim();
        if (value != null && sessionConf.get(trimmedKey) == null) {
          jobProperties.put(trimmedKey, value);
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
   * #pinReadTableProperties}). For {@link Scope#WRITE}, overlaid properties are fill-only (matching
   * Hive's {@code Utilities.copyTableJobPropertiesToConf} and {@link #pinWriteTableProperties},
   * where session values win).
   */
  public static String compute(Configuration conf, Properties tableProperties, Scope scope) {
    if (tableProperties == null || tableProperties.isEmpty()) {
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
      if (scope == Scope.READ) {
        if (effective == null) {
          effective = new Configuration(conf);
        }
        effective.set(trimmedKey, value);
      } else {
        Configuration current = effective == null ? conf : effective;
        if (current.get(trimmedKey) == null) {
          if (effective == null) {
            effective = new Configuration(conf);
          }
          effective.set(trimmedKey, value);
        }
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
