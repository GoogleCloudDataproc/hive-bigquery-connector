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
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;

/**
 * Detects credential settings that reach the job configuration from another table in the query.
 *
 * <p>Hive copies the table properties of every table a job reads into the job configuration, and on
 * MapReduce one configuration is shared by all the tables in a map work. So a table without the
 * BigQuery storage handler (whose properties are never validated) can still set credential options
 * for the connector's tables in the same query. At compile time, the storage handler records a
 * digest of the credential settings in the session configuration as a job property. Job properties
 * are applied after table properties, so the recorded digest can't be overridden by the table being
 * read. The input and output formats then refuse to run if the job configuration's credential
 * settings don't match the digest.
 *
 * <p>The digest is a SHA-256 hash, so the job property doesn't reveal the credential values. It
 * does list the credential key names, which aren't secret.
 *
 * <p>False-positive risk: if HiveServer2 and the workers have different credential settings in
 * their own configuration files, or if credential options are passed as per-statement settings that
 * don't reach the storage handler's configuration, queries fail with a mismatch. Credential
 * settings are expected to be the same cluster-wide.
 */
public final class CredentialsDigest {

  /** Job property holding the digest. It is also a denied table property. */
  public static final String DIGEST_KEY = "bq.connector.credentials.digest";

  /**
   * Prefixes of the covered settings: credentials, impersonation, and the GCS connector settings
   * that choose where the bearer token goes or how credentials are obtained. Matched
   * case-insensitively against the start of configuration keys.
   */
  static final ImmutableList<String> COVERED_PREFIXES =
      ImmutableList.of(
          "bq.credentials.",
          "bq.access.token",
          "bq.impersonation.",
          "google.cloud.auth.",
          "fs.gs.auth.",
          "fs.gs.proxy.",
          "google.cloud.proxy.",
          "fs.gs.authorization.handler.",
          "fs.gs.service.account.auth.",
          "google.cloud.service.account.auth.",
          // Location of the connector's work files (job details)
          "bq.work.dir.");

  /** Covered settings, matched case-insensitively against the whole key. */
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
   * File system implementation classes, which Hadoop loads by name: fs.<scheme>.impl and
   * fs.AbstractFileSystem.<scheme>.impl (but not fs.<scheme>.impl.disable.cache).
   */
  private static final Pattern FILE_SYSTEM_IMPL_KEY =
      Pattern.compile("^fs\\.(abstractfilesystem\\.)?[^.]+\\.impl$");

  private CredentialsDigest() {}

  /** Returns true if the given configuration key is covered by the digest. */
  static boolean isCovered(String key) {
    String lowerKey = key.toLowerCase(Locale.ROOT);
    if (COVERED_KEYS.contains(lowerKey) || FILE_SYSTEM_IMPL_KEY.matcher(lowerKey).matches()) {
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
   * Returns the covered settings with their effective values, the way the connector and Hadoop read
   * them: with ${...} variables expanded, since a variable can refer to a setting that isn't
   * covered (for example one that another table's properties set).
   */
  static SortedMap<String, String> credentialSettings(Configuration conf) {
    SortedMap<String, String> settings = new TreeMap<>();
    for (Map.Entry<String, String> entry : conf) {
      String key = entry.getKey();
      if (isCovered(key)) {
        settings.put(key, conf.get(key));
      }
    }
    return settings;
  }

  /**
   * Returns the value to store in {@link #DIGEST_KEY}: the hex SHA-256 digest of the credential
   * settings, followed by ':' and the comma-separated credential key names.
   */
  public static String compute(Configuration conf) {
    SortedMap<String, String> settings = credentialSettings(conf);
    MessageDigest sha256;
    try {
      sha256 = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
    for (Map.Entry<String, String> entry : settings.entrySet()) {
      // Length prefixes keep different key/value splits from producing the same input.
      update(sha256, entry.getKey());
      update(sha256, entry.getValue());
    }
    StringBuilder value = new StringBuilder();
    for (byte b : sha256.digest()) {
      value.append(String.format("%02x", b));
    }
    value.append(':').append(String.join(",", settings.keySet()));
    return value.toString();
  }

  private static void update(MessageDigest digest, String s) {
    byte[] bytes = (s == null ? "" : s).getBytes(StandardCharsets.UTF_8);
    digest.update(String.valueOf(bytes.length).getBytes(StandardCharsets.UTF_8));
    digest.update((byte) ':');
    digest.update(bytes);
  }

  /**
   * Returns true if the job configuration has a recorded digest. It is missing if the storage
   * handler wasn't called for the table being read or written.
   */
  public static boolean isPresent(Configuration jobConf) {
    return jobConf.getRaw(DIGEST_KEY) != null;
  }

  /**
   * Throws if the job configuration's credential settings differ from the digest recorded at
   * compile time. The caller must check {@link #isPresent} first.
   */
  public static void verify(Configuration jobConf) {
    // getRaw: the recorded value must not go through ${...} expansion
    verify(jobConf, jobConf.getRaw(DIGEST_KEY));
  }

  /**
   * Throws if the job configuration's credential settings differ from the given digest, recorded at
   * compile time.
   */
  public static void verify(Configuration jobConf, String expected) {
    String actual = compute(jobConf);
    if (expected.equals(actual)) {
      return;
    }
    SortedSet<String> compileTimeKeys = new TreeSet<>();
    int separator = expected.indexOf(':');
    if (separator >= 0 && separator < expected.length() - 1) {
      for (String key : expected.substring(separator + 1).split(",")) {
        compileTimeKeys.add(key);
      }
    }
    SortedSet<String> currentKeys = new TreeSet<>(credentialSettings(jobConf).keySet());
    SortedSet<String> changedKeys = new TreeSet<>();
    for (String key : currentKeys) {
      if (!compileTimeKeys.contains(key)) {
        changedKeys.add(key);
      }
    }
    for (String key : compileTimeKeys) {
      if (!currentKeys.contains(key)) {
        changedKeys.add(key);
      }
    }
    if (changedKeys.isEmpty()) {
      // Same keys, so at least one value changed. The digest can't tell which one.
      changedKeys = currentKeys;
    }
    throw new IllegalArgumentException(errorMessage(changedKeys));
  }

  static String errorMessage(SortedSet<String> keys) {
    return String.format(
        "The job configuration's credential settings differ from those when the query was"
            + " compiled, probably because another table in the query sets them as table"
            + " properties: %s",
        keys);
  }
}
