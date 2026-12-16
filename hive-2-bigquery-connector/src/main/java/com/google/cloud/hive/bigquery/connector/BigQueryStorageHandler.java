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
package com.google.cloud.hive.bigquery.connector;

import com.google.cloud.hive.bigquery.connector.config.TablePropertiesValidator;
import java.util.SortedSet;
import org.apache.hadoop.hive.metastore.HiveMetaHook;

public class BigQueryStorageHandler extends BigQueryStorageHandlerBase {

  @Override
  public HiveMetaHook getMetaHook() {
    return new Hive2BigQueryMetaHook(conf);
  }

  @Override
  protected String getDeniedTablePropertiesMessage(String tableName, SortedSet<String> deniedKeys) {
    // Hive 1 and 2 reject every ALTER TABLE on non-native tables, even UNSET TBLPROPERTIES
    return TablePropertiesValidator.readWriteErrorMessageWithoutAlterTable(tableName, deniedKeys);
  }
}
