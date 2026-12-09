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
 * <p>Limitation: {@code InputJobInfo.readObject} reads its {@code partitions} field through a
 * nested {@code ObjectInputStream} that it creates itself, so this allowlist doesn't apply to that
 * nested stream on Java 8. The real fix is that the storage handler rejects HCatalog keys in table
 * properties at query compile time. Stopping the deserialization of {@code InputJobInfo} in {@code
 * getSplits} and {@code getRecordReader} altogether would close this gap and is a possible
 * follow-up.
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
    // Array class names look like "[B" or "[[Ljava.lang.String;": check the element type
    String elementName = className;
    while (elementName.startsWith("[")) {
      elementName = elementName.substring(1);
    }
    if (elementName.length() != className.length()) {
      if (elementName.length() == 1) {
        // Array of primitives
        return true;
      }
      if (!elementName.startsWith("L") || !elementName.endsWith(";")) {
        return false;
      }
      elementName = elementName.substring(1, elementName.length() - 1);
    }
    return ALLOWED_CLASSES.contains(elementName);
  }
}
