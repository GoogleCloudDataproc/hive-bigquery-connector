/*
 * Copyright 2023 Google Inc. All Rights Reserved.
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
package com.google.cloud.hive.bigquery.connector.utils.hcatalog;

import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.common.collect.ImmutableSet;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;
import org.apache.hadoop.hive.serde.serdeConstants;
import org.apache.hadoop.hive.serde2.SerDeUtils;
import org.apache.hive.hcatalog.common.HCatConstants;
import org.apache.hive.hcatalog.common.HCatUtil;
import org.apache.hive.hcatalog.data.schema.HCatFieldSchema;
import org.apache.hive.hcatalog.mapreduce.HCatTableInfo;
import org.apache.hive.hcatalog.mapreduce.InputJobInfo;
import org.apache.hive.hcatalog.mapreduce.OutputJobInfo;

public class HCatalogUtils {
  public static final String HCAT_OUTPUT_ID_HASH = "mapreduce.lib.hcatoutput.id";
  public static final String HCAT_OUTPUT_SCHEMA = "hcat.output.schema";

  public static boolean isHCatalogInputJob(Configuration conf) {
    return conf.get(HCatConstants.HCAT_KEY_JOB_INFO, "").trim().length() > 0;
  }

  public static boolean isHCatalogOutputJob(Configuration conf) {
    return conf.get(HCatConstants.HCAT_KEY_OUTPUT_INFO, "").trim().length() > 0;
  }

  /** Deserializes the HCatalog job information object from the Hadoop conf. */
  public static InputJobInfo getHCatalogInputJobInfo(Configuration conf) {
    return deserializeHCatalogInputJobInfo(conf.get(HCatConstants.HCAT_KEY_JOB_INFO));
  }

  /**
   * Deserializes an HCatalog {@link InputJobInfo} value through {@link HCatalogObjectInputStream}.
   */
  public static InputJobInfo deserializeHCatalogInputJobInfo(String serialized) {
    return deserializeJobInfoValue(
        serialized,
        HCatConstants.HCAT_KEY_JOB_INFO,
        InputJobInfo.class,
        HCatalogObjectInputStream.INPUT_JOB_INFO_ALLOWED_CLASSES,
        "HCatalog input job info");
  }

  /** Deserializes the HCatalog output job information object from the Hadoop conf. */
  public static OutputJobInfo getHCatalogOutputJobInfo(Configuration conf) {
    return deserializeJobInfoValue(
        conf.get(HCatConstants.HCAT_KEY_OUTPUT_INFO),
        HCatConstants.HCAT_KEY_OUTPUT_INFO,
        OutputJobInfo.class,
        HCatalogObjectInputStream.OUTPUT_JOB_INFO_ALLOWED_CLASSES,
        "HCatalog output job info");
  }

  /**
   * Deserializes a Java-serialized {@link Properties} object stored by HCatalog (for example {@code
   * mapreduce.lib.hcatoutput.hive.conf}) through {@link HCatalogObjectInputStream}.
   */
  public static Properties deserializeHCatalogProperties(String serialized, String key) {
    return deserializeJobInfoValue(
        serialized,
        key,
        Properties.class,
        HCatalogObjectInputStream.PROPERTIES_ALLOWED_CLASSES,
        "HCatalog configuration properties");
  }

  /**
   * Same as {@code HCatUtil.deserialize()}, but only lets classes in {@code allowedClasses} be
   * deserialized. See {@link HCatalogObjectInputStream}.
   */
  private static <T> T deserializeJobInfoValue(
      String value,
      String key,
      Class<T> expectedClass,
      ImmutableSet<String> allowedClasses,
      String description) {
    if (value == null || value.isEmpty()) {
      return null;
    }
    Object object;
    try (ObjectInputStream in =
        new HCatalogObjectInputStream(
            new ByteArrayInputStream(HCatUtil.decodeBytes(value)), allowedClasses)) {
      object = in.readObject();
    } catch (IOException | ClassNotFoundException e) {
      // Don't include the property value in the message
      throw new RuntimeException(
          String.format(
              "Failed to deserialize %s configuration property (%s): %s",
              description, key, e.getMessage()),
          e);
    }
    if (!expectedClass.isInstance(object)) {
      throw new RuntimeException(
          String.format(
              "Failed to deserialize %s configuration property (%s): expected %s but got %s",
              description,
              key,
              expectedClass.getName(),
              object == null ? "null" : object.getClass().getName()));
    }
    return expectedClass.cast(object);
  }

  /**
   * Puts the Hive table schema and location properties needed by {@code BigQueryInputFormat} and
   * its record readers into {@code jobProperties}.
   */
  public static void putTableInfoJobProperties(
      Map<String, String> jobProperties, HCatTableInfo tableInfo) {
    Properties properties = createProperties(tableInfo);
    for (String key : properties.stringPropertyNames()) {
      jobProperties.put(key, properties.getProperty(key));
    }
  }

  /**
   * If we're using HCatalog, set some needed Hadoop conf properties. Those properties would
   * otherwise already be set automatically by Hive outside of using HCatalog.
   */
  public static void updateHadoopConfForHCatalog(Configuration conf, HCatTableInfo tableInfo) {
    Properties properties = createProperties(tableInfo);
    for (String key : properties.stringPropertyNames()) {
      conf.set(key, properties.getProperty(key));
    }
  }

  public static void updateTablePropertiesForHCatalog(
      Properties properties, HCatTableInfo tableInfo) {
    properties.putAll(createProperties(tableInfo));
  }

  private static Properties createProperties(HCatTableInfo tableInfo) {
    Properties properties = new Properties();
    if (tableInfo.getTableLocation() != null) {
      properties.put(hive_metastoreConstants.META_TABLE_LOCATION, tableInfo.getTableLocation());
    }
    properties.put(HiveBigQueryConfig.HIVE_COLUMN_NAME_DELIMITER, String.valueOf(SerDeUtils.COMMA));
    properties.put(
        serdeConstants.LIST_COLUMNS,
        String.join(String.valueOf(SerDeUtils.COMMA), tableInfo.getDataColumns().getFieldNames()));
    List<String> columnTypes = new ArrayList<>();
    for (int i = 0; i < tableInfo.getDataColumns().size(); i++) {
      HCatFieldSchema schema = tableInfo.getDataColumns().get(i);
      columnTypes.add(schema.getTypeString());
    }
    properties.put(serdeConstants.LIST_COLUMN_TYPES, String.join(":", columnTypes));
    return properties;
  }
}
