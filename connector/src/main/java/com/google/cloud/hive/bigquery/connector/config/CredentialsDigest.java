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

  /** Digest of the covered settings. A job secret for reads, a job property for writes. */
  public static final String DIGEST_KEY = "bq.connector.credentials.digest";

  /** Job secret that proves the storage handler was called for the table being read. */
  public static final String SPLIT_CLAIM_KEY = "bq.connector.split.claim";

  /** Matched case-insensitively against the start of configuration keys. */
  static final ImmutableList<String> COVERED_PREFIXES =
      ImmutableList.of(
          "bq.credentials.",
          "bq.access.token",
          "bq.impersonation.",
          "bq.work.dir.",
          "google.cloud.auth.",
          "fs.gs.auth.",
          "fs.gs.proxy.",
          "google.cloud.proxy.",
          "fs.gs.authorization.handler.",
          "fs.gs.service.account.auth.",
          "google.cloud.service.account.auth.");

  /** Matched case-insensitively against whole configuration keys. */
  static final ImmutableSet<String> COVERED_KEYS =
      ImmutableSet.of(
          "fs.gs.storage.root.url",
          "fs.gs.storage.service.path",
          "fs.gs.token.server.url",
          "google.cloud.token.server.url",
          "fs.gs.delegation.token.binding",
          "fs.gs.enable.service.account.auth",
          "google.cloud.enable.service.account.auth",
          "hadoop.security.credential.provider.path");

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

  static boolean isCovered(String key) {
    String lowerKey = key.toLowerCase(Locale.ROOT);
    if (CONNECTOR_SET_KEYS.contains(lowerKey)) {
      return false;
    }
    if (COVERED_KEYS.contains(lowerKey) || FS_IMPL_KEY.matcher(lowerKey).matches()) {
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
  static SortedMap<String, String> coveredSettings(Configuration conf) {
    SortedMap<String, String> settings = new TreeMap<>();
    for (Map.Entry<String, String> entry : conf) {
      String key = entry.getKey();
      if (isCovered(key)) {
        settings.put(key, conf.get(key));
      }
    }
    return settings;
  }

  /** Returns the hex SHA-256 digest of the covered settings. */
  public static String compute(Configuration conf) {
    MessageDigest sha256;
    try {
      sha256 = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
    for (Map.Entry<String, String> entry : coveredSettings(conf).entrySet()) {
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
   * Throws if the job configuration's covered settings don't match the given digest recorded at
   * compile time.
   */
  public static void verify(Configuration jobConf, String expectedDigest) {
    if (expectedDigest == null || !expectedDigest.equals(compute(jobConf))) {
      throw new IllegalArgumentException(errorMessage(coveredSettings(jobConf).keySet()));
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
