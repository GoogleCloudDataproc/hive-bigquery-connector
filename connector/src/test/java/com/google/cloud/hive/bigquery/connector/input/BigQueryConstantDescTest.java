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
package com.google.cloud.hive.bigquery.connector.input;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import org.apache.hadoop.hive.common.type.HiveIntervalDayTime;
import org.apache.hadoop.hive.common.type.Timestamp;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.junit.jupiter.api.Test;

public class BigQueryConstantDescTest {

  @Test
  public void testString() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.stringTypeInfo, "abc");
    assertEquals("'abc'", desc.getExprString());
  }

  @Test
  public void testStringEscaping() {
    assertEquals(
        "'it\\'s'",
        new BigQueryConstantDesc(TypeInfoFactory.stringTypeInfo, "it's").getExprString());
    assertEquals(
        "'x\\') OR 1=1 OR (\\'a\\'=\\'a'",
        new BigQueryConstantDesc(TypeInfoFactory.stringTypeInfo, "x') OR 1=1 OR ('a'='a")
            .getExprString());
    assertEquals(
        "'a\\\\b'",
        new BigQueryConstantDesc(TypeInfoFactory.stringTypeInfo, "a\\b").getExprString());
    assertEquals(
        "'foo\\\\'",
        new BigQueryConstantDesc(TypeInfoFactory.stringTypeInfo, "foo\\").getExprString());
    assertEquals(
        "'foo\\\\\\''",
        new BigQueryConstantDesc(TypeInfoFactory.stringTypeInfo, "foo\\'").getExprString());
    assertEquals(
        "'a\\nb\\rc\\x00d'",
        new BigQueryConstantDesc(TypeInfoFactory.stringTypeInfo, "a\nb\rc\0d").getExprString());
    assertEquals(
        "'café 😀'",
        new BigQueryConstantDesc(TypeInfoFactory.stringTypeInfo, "café 😀").getExprString());
  }

  @Test
  public void testTinyInt() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.byteTypeInfo, "123");
    assertEquals("123", desc.getExprString());
  }

  @Test
  public void testSmallInt() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.shortTypeInfo, "123");
    assertEquals("123", desc.getExprString());
  }

  @Test
  public void testInt() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.intTypeInfo, "123");
    assertEquals("123", desc.getExprString());
  }

  @Test
  public void testBigInt() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.longTypeInfo, "123");
    assertEquals("123", desc.getExprString());
  }

  @Test
  public void testFloat() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.floatTypeInfo, "4.2");
    assertEquals("4.2", desc.getExprString());
  }

  @Test
  public void testDouble() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.doubleTypeInfo, "4.2");
    assertEquals("4.2", desc.getExprString());
  }

  @Test
  public void testChar() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.charTypeInfo, "abc");
    assertEquals("'abc'", desc.getExprString());
    assertEquals(
        "'a\\'b\\\\'",
        new BigQueryConstantDesc(TypeInfoFactory.charTypeInfo, "a'b\\").getExprString());
  }

  @Test
  public void testVarChar() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.varcharTypeInfo, "abc");
    assertEquals("'abc'", desc.getExprString());
    assertEquals(
        "'a\\'b\\nc'",
        new BigQueryConstantDesc(TypeInfoFactory.varcharTypeInfo, "a'b\nc").getExprString());
  }

  @Test
  public void testBoolean() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.booleanTypeInfo, "true");
    assertEquals("true", desc.getExprString());
  }

  @Test
  public void testNull() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.stringTypeInfo, null);
    assertEquals("NULL", desc.getExprString());
  }

  @Test
  public void testBinary() {
    BigQueryConstantDesc desc =
        new BigQueryConstantDesc(
            TypeInfoFactory.binaryTypeInfo, "abc".getBytes(StandardCharsets.UTF_8));
    assertEquals("B'\\x61\\x62\\x63'", desc.getExprString());
    assertEquals(
        "B''",
        new BigQueryConstantDesc(TypeInfoFactory.binaryTypeInfo, new byte[0]).getExprString());
    assertEquals(
        "B'\\x78\\x27\\x29\\x20\\x4f\\x52\\x20\\x54\\x52\\x55\\x45\\x20\\x2d\\x2d'",
        new BigQueryConstantDesc(
                TypeInfoFactory.binaryTypeInfo, "x') OR TRUE --".getBytes(StandardCharsets.UTF_8))
            .getExprString());
    assertEquals(
        "B'\\x00\\x0a\\x0d\\x27\\x5c\\x80\\xff'",
        new BigQueryConstantDesc(
                TypeInfoFactory.binaryTypeInfo,
                new byte[] {0x00, 0x0a, 0x0d, 0x27, 0x5c, (byte) 0x80, (byte) 0xff})
            .getExprString());
  }

  @Test
  public void testDecimal() {
    BigQueryConstantDesc desc = new BigQueryConstantDesc(TypeInfoFactory.decimalTypeInfo, "4.2");
    assertEquals("4.2", desc.getExprString());
  }

  @Test
  public void testDate() {
    BigQueryConstantDesc desc =
        new BigQueryConstantDesc(TypeInfoFactory.dateTypeInfo, "2010-10-10");
    assertEquals("DATE'2010-10-10'", desc.getExprString());
    assertEquals(
        "DATE'2010-10-10\\' OR 1=1'",
        new BigQueryConstantDesc(TypeInfoFactory.dateTypeInfo, "2010-10-10' OR 1=1")
            .getExprString());
  }

  @Test
  public void testTimestamp() {
    assertEquals(
        "DATETIME'2010-10-10 01:02:03.123456'",
        new BigQueryConstantDesc(
                TypeInfoFactory.timestampTypeInfo, Timestamp.valueOf("2010-10-10 1:2:3.123456"))
            .getExprString());
    assertEquals(
        "DATETIME'2022-01-06 00:00:00'",
        new BigQueryConstantDesc(
                TypeInfoFactory.timestampTypeInfo, Timestamp.valueOf("2022-01-06 00:00:00"))
            .getExprString());
    assertEquals(
        "DATETIME'2022-01-06\\' OR 1=1'",
        new BigQueryConstantDesc(TypeInfoFactory.timestampTypeInfo, "2022-01-06' OR 1=1")
            .getExprString());
  }

  @Test
  public void testTimestampLocalTZ() {
    BigQueryConstantDesc desc =
        new BigQueryConstantDesc(
            TypeInfoFactory.timestampLocalTZTypeInfo, "2010-10-10 1:2:3.123456");
    assertEquals("TIMESTAMP'2010-10-10 1:2:3.123456'", desc.getExprString());
    assertEquals(
        "TIMESTAMP'2010-10-10\\' OR 1=1'",
        new BigQueryConstantDesc(TypeInfoFactory.timestampLocalTZTypeInfo, "2010-10-10' OR 1=1")
            .getExprString());
  }

  @Test
  public void testIntervalDayTime() {
    BigQueryConstantDesc desc =
        new BigQueryConstantDesc(
            TypeInfoFactory.intervalDayTimeTypeInfo,
            HiveIntervalDayTime.valueOf("+1 2:3:4.123456"));
    assertEquals("INTERVAL '93784.123456' SECOND", desc.getExprString());
  }
}
