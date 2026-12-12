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

/**
 * Reads HCatalog job info objects ({@code InputJobInfo}, {@code OutputJobInfo}) from Java
 * serialization, but only resolves the classes those objects are made of. Any other class (for
 * example a deserialization gadget smuggled in through a table property) is rejected before its
 * {@code readObject} method can run.
 *
 * <p>This is a {@code resolveClass} override rather than an {@code ObjectInputFilter} so that it
 * works on Java 8.
 *
 * <p>Note on {@code InputJobInfo}: {@code InputJobInfo.readObject} reads its {@code partitions}
 * field through a nested {@code ObjectInputStream} that it creates itself, so this allowlist
 * doesn't apply to that nested stream on Java 8. For this reason, {@code BigQueryInputFormat} never
 * deserializes {@code mapreduce.lib.hcat.job.info} from the job configuration at split or task
 * time; {@code InputJobInfo} is only deserialized once in {@code configureInputJobProperties} from
 * HCatalog's in-process {@code TableDesc.getJobProperties()} (where {@code partitions} hasn't been
 * populated yet).
 *
 * <p>Accepted risk: the allowlist includes {@code ArrayList} and {@code HashMap}, so a crafted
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
   * Classes found in serialized InputJobInfo and OutputJobInfo objects with Hive 1.2.1, 2.3.9, and
   * 3.1.2, recorded from the connector's unit tests and Pig integration tests.
   */
  static final ImmutableSet<String> ALLOWED_CLASSES =
      ImmutableSet.of(
          // HCatalog
          "org.apache.hive.hcatalog.mapreduce.InputJobInfo",
          "org.apache.hive.hcatalog.mapreduce.OutputJobInfo",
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

  public HCatalogObjectInputStream(InputStream in) throws IOException {
    super(in);
  }

  @Override
  protected Class<?> resolveClass(ObjectStreamClass desc)
      throws IOException, ClassNotFoundException {
    String className = desc.getName();
    if (!isAllowed(className)) {
      throw new InvalidClassException(className, "Class not allowed in HCatalog job info objects");
    }
    return super.resolveClass(desc);
  }

  @Override
  protected Class<?> resolveProxyClass(String[] interfaces) throws IOException {
    throw new InvalidClassException("Proxy classes are not allowed in HCatalog job info objects");
  }

  static boolean isAllowed(String className) {
    // Exact match only. None of the recorded objects contain arrays, so array classes (whose names
    // look like "[B" or "[Ljava.lang.String;") are rejected unless listed explicitly.
    return ALLOWED_CLASSES.contains(className);
  }
}
