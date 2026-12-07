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
package com.google.cloud.hive.bigquery.connector.input.udfs;

/** Converts Hive's RLIKE/REGEXP operator to BigQuery's REGEXP_CONTAINS() function. */
public class BigQueryUDFRegExpContains extends BigQueryUDFBase {

  public BigQueryUDFRegExpContains() {}

  @Override
  public String getDisplayString(String[] children) {
    // Do not prepend `r` (raw string): string literals are already escaped as standard GoogleSQL
    // string literals in BigQueryConstantDesc.formatPredicateValue(), and non-literal pattern
    // expressions (such as columns) would also be broken by a raw-string prefix.
    return String.format("REGEXP_CONTAINS(%s, %s)", children[0], children[1]);
  }
}
