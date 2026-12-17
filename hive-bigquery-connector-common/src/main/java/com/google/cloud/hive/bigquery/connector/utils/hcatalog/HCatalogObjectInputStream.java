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
package com.google.cloud.hive.bigquery.connector.utils.hcatalog;

import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.io.InputStream;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectStreamClass;
import java.util.Objects;

/**
 * Reads HCatalog configuration objects ({@code InputJobInfo}, {@code OutputJobInfo}, {@code
 * Properties}) from Java serialization using a per-target class allowlist. Any class outside the
 * target's allowlist (for example a deserialization gadget smuggled in through a configuration or
 * table property) is rejected before its {@code readObject} method can run.
 *
 * <p>This is a {@code resolveClass} override rather than an {@code ObjectInputFilter} so that it
 * works on Java 8.
 *
 * <p>Note on {@code InputJobInfo}: {@code InputJobInfo.readObject} reads its {@code partitions}
 * field through a nested {@code ObjectInputStream} that it creates itself, so this allowlist
 * doesn't apply to that nested stream on Java 8. To keep that nested stream unreachable from other
 * HCatalog deserialization entry points, {@code InputJobInfo} is allowed only in {@link
 * #INPUT_JOB_INFO_ALLOWED_CLASSES} and excluded from {@link #OUTPUT_JOB_INFO_ALLOWED_CLASSES} and
 * {@link #PROPERTIES_ALLOWED_CLASSES}. In addition, on Hive 2 and 3 {@code BigQueryInputFormat}
 * never deserializes {@code mapreduce.lib.hcat.job.info} at split or task time: {@code
 * InputJobInfo} is deserialized once in {@code configureInputJobProperties} from HCatalog's
 * in-process {@code TableDesc.getJobProperties()} (where {@code partitions} hasn't been populated
 * yet). On Hive 1, deserialization in {@code BigQueryInputFormat} is gated behind the
 * digest-protected {@code bq.connector.hcat.input} marker.
 *
 * <p>Accepted risk: {@link #INPUT_JOB_INFO_ALLOWED_CLASSES} and {@link
 * #OUTPUT_JOB_INFO_ALLOWED_CLASSES} include {@code ArrayList} and {@code HashMap}, so a crafted
 * object graph (for example deeply nested lists used as map keys) can make deserialization spend
 * time exponential in its depth computing hash codes. A per-stream depth limit isn't used because
 * BigQuery allows 15 levels of nested STRUCT fields and each level adds about 3 levels of depth to
 * the serialized schema ({@code HCatFieldSchema} -> {@code HCatSchema} -> {@code ArrayList}), so a
 * limit low enough to help would break Pig and HCatalog jobs on deeply nested tables. Reaching this
 * code with a crafted value requires a session that can SET HCatalog properties (which already
 * allows worse), since table properties are rejected before any query runs.
 */
public class HCatalogObjectInputStream extends ObjectInputStream {

  /**
   * Classes allowed when deserializing Java-serialized HCatalog {@link java.util.Properties}
   * configuration entries (for example {@code mapreduce.lib.hcatoutput.hive.conf}). Excludes all
   * HCatalog job info, Thrift, and collection classes other than {@code Properties} and its
   * superclass {@code Hashtable}.
   */
  static final ImmutableSet<String> PROPERTIES_ALLOWED_CLASSES =
      ImmutableSet.of("java.util.Hashtable", "java.util.Properties");

  private static final ImmutableSet<String> COMMON_JOB_INFO_ALLOWED_CLASSES =
      ImmutableSet.of(
          // HCatalog
          "org.apache.hive.hcatalog.mapreduce.HCatTableInfo",
          "org.apache.hive.hcatalog.mapreduce.StorerInfo",
          "org.apache.hive.hcatalog.data.schema.HCatSchema",
          "org.apache.hive.hcatalog.data.schema.HCatFieldSchema",
          "org.apache.hive.hcatalog.data.schema.HCatFieldSchema$Category",
          "org.apache.hive.hcatalog.data.schema.HCatFieldSchema$Type",
          // Hive metastore Thrift table. Its readObject() reads Thrift-encoded data, not Java
          // serialization.
          "org.apache.hadoop.hive.metastore.api.Table",
          // Hive type infos
          "org.apache.hadoop.hive.serde2.typeinfo.TypeInfo",
          "org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo",
          "org.apache.hadoop.hive.serde2.typeinfo.BaseCharTypeInfo",
          "org.apache.hadoop.hive.serde2.typeinfo.CharTypeInfo",
          "org.apache.hadoop.hive.serde2.typeinfo.VarcharTypeInfo",
          "org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo",
          // JDK
          "java.lang.Enum",
          "java.lang.Number",
          "java.lang.Integer",
          "java.util.ArrayList",
          "java.util.HashMap",
          "java.util.Hashtable",
          "java.util.Properties");

  /**
   * Classes found in serialized {@code InputJobInfo} objects with Hive 1.2.1, 2.3.9, and 3.1.2,
   * recorded from the connector's unit tests and Pig integration tests. Excludes {@code
   * OutputJobInfo}.
   */
  static final ImmutableSet<String> INPUT_JOB_INFO_ALLOWED_CLASSES =
      ImmutableSet.<String>builder()
          .addAll(COMMON_JOB_INFO_ALLOWED_CLASSES)
          .add("org.apache.hive.hcatalog.mapreduce.InputJobInfo")
          .build();

  /**
   * Classes found in serialized {@code OutputJobInfo} objects with Hive 1.2.1, 2.3.9, and 3.1.2,
   * recorded from the connector's unit tests and Pig integration tests. Excludes {@code
   * InputJobInfo} so its nested unfiltered {@code ObjectInputStream} cannot be reached when
   * deserializing output job info.
   */
  static final ImmutableSet<String> OUTPUT_JOB_INFO_ALLOWED_CLASSES =
      ImmutableSet.<String>builder()
          .addAll(COMMON_JOB_INFO_ALLOWED_CLASSES)
          .add("org.apache.hive.hcatalog.mapreduce.OutputJobInfo")
          .build();

  private final ImmutableSet<String> allowedClasses;

  public HCatalogObjectInputStream(InputStream in, ImmutableSet<String> allowedClasses)
      throws IOException {
    super(in);
    this.allowedClasses = Objects.requireNonNull(allowedClasses, "allowedClasses");
  }

  @Override
  protected Class<?> resolveClass(ObjectStreamClass desc)
      throws IOException, ClassNotFoundException {
    String className = desc.getName();
    if (!isAllowed(className, allowedClasses)) {
      throw new InvalidClassException(className, "Class not allowed in HCatalog job info objects");
    }
    return super.resolveClass(desc);
  }

  @Override
  protected Class<?> resolveProxyClass(String[] interfaces) throws IOException {
    throw new InvalidClassException("Proxy classes are not allowed in HCatalog job info objects");
  }

  static boolean isAllowed(String className, ImmutableSet<String> allowedClasses) {
    // Exact match only. None of the recorded objects contain arrays, so array classes (whose names
    // look like "[B" or "[Ljava.lang.String;") are rejected unless listed explicitly.
    return allowedClasses.contains(className);
  }
}
