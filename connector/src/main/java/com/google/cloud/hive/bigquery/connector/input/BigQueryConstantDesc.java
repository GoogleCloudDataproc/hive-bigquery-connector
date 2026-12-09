/*
 * Copyright 2022 Google Inc. All Rights Reserved.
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
package com.google.cloud.hive.bigquery.connector.input;

import static org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory.*;

import com.google.common.collect.ImmutableList;
import java.util.List;
import org.apache.hadoop.hive.common.type.HiveIntervalDayTime;
import org.apache.hadoop.hive.ql.plan.ExprNodeConstantDesc;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.typeinfo.*;

/**
 * Overrides ExprNodeConstantDesc to make sure filter values (in a WHERE clause) are properly
 * formatted to work with BigQuery.
 */
public class BigQueryConstantDesc extends ExprNodeConstantDesc {

  private static final long serialVersionUID = 1L;
  private static final List<String> SIMPLE_TYPES =
      ImmutableList.of("tinyint", "smallint", "int", "bigint", "float", "double", "boolean");

  private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

  public BigQueryConstantDesc(TypeInfo typeInfo, Object value) {
    super(typeInfo, value);
  }

  /**
   * Escapes a string value for safe inclusion inside a single-quoted BigQuery GoogleSQL string
   * literal. Escapes backslashes, single quotes, newlines, carriage returns, and NUL bytes so user
   * input cannot break out of the literal or produce syntax errors.
   */
  static String escapeStringLiteral(String value) {
    StringBuilder sb = new StringBuilder(value.length());
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      switch (c) {
        case '\\':
          sb.append("\\\\");
          break;
        case '\'':
          sb.append("\\'");
          break;
        case '\n':
          sb.append("\\n");
          break;
        case '\r':
          sb.append("\\r");
          break;
        case '\0':
          sb.append("\\x00");
          break;
        default:
          sb.append(c);
          break;
      }
    }
    return sb.toString();
  }

  /**
   * Formats raw bytes as a BigQuery GoogleSQL BYTES literal using {@code \xHH} hex escapes. Hex
   * encoding avoids platform-charset decoding corruption and prevents literal breakout regardless
   * of byte contents.
   */
  static String formatBinaryLiteral(byte[] bytes) {
    StringBuilder sb = new StringBuilder(bytes.length * 4 + 3);
    sb.append("B'");
    for (byte b : bytes) {
      sb.append("\\x");
      sb.append(HEX_DIGITS[(b >>> 4) & 0x0f]);
      sb.append(HEX_DIGITS[b & 0x0f]);
    }
    sb.append('\'');
    return sb.toString();
  }

  /** Format the value of the predicate (i.e. WHERE clause item) to be compatible with BigQuery. */
  private static String formatPredicateValue(TypeInfo typeInfo, Object value) {
    if (value == null) {
      return "NULL";
    }
    if (typeInfo.equals(stringTypeInfo)
        || typeInfo instanceof CharTypeInfo
        || typeInfo instanceof VarcharTypeInfo) {
      return "'" + escapeStringLiteral(value.toString()) + "'";
    }
    if (typeInfo.equals(binaryTypeInfo)) {
      byte[] bytes = (byte[]) value;
      return formatBinaryLiteral(bytes);
    }
    if (typeInfo.equals(dateTypeInfo)) {
      return "DATE'" + escapeStringLiteral(value.toString()) + "'";
    }
    if (typeInfo.equals(timestampTypeInfo)) {
      return "DATETIME'" + escapeStringLiteral(value.toString()) + "'";
    }
    if (typeInfo instanceof TimestampLocalTZTypeInfo) {
      return "TIMESTAMP'" + escapeStringLiteral(value.toString()) + "'";
    }
    if (typeInfo.equals(intervalDayTimeTypeInfo)) {
      HiveIntervalDayTime intervalDayTime = (HiveIntervalDayTime) value;
      return "INTERVAL '"
          + intervalDayTime.getTotalSeconds()
          + "."
          + (intervalDayTime.getNanos() / 1000)
          + "' SECOND";
    }
    if (SIMPLE_TYPES.contains(typeInfo.getTypeName()) || typeInfo instanceof DecimalTypeInfo) {
      return value.toString();
    }
    throw new RuntimeException("Unsupported predicate type: " + typeInfo.getTypeName());
  }

  @Override
  public String getExprString() {
    if (this.typeInfo.getCategory() == ObjectInspector.Category.PRIMITIVE) {
      return formatPredicateValue(this.typeInfo, this.getValue());
    } else {
      throw new RuntimeException("Unsupported predicate type: " + this.typeInfo.getTypeName());
    }
  }

  public static BigQueryConstantDesc translate(ExprNodeConstantDesc constantDesc) {
    return new BigQueryConstantDesc(constantDesc.getTypeInfo(), constantDesc.getValue());
  }
}
