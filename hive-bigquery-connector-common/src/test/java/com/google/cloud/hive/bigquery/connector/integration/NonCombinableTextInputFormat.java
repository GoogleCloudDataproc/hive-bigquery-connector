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
package com.google.cloud.hive.bigquery.connector.integration;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.io.CombineHiveInputFormat;
import org.apache.hadoop.mapred.TextInputFormat;

/**
 * A text input format that CombineHiveInputFormat doesn't combine, like the connector's own input
 * format. CombineHiveInputFormat then hands both tables to HiveInputFormat with one shared job
 * configuration, instead of reading the text table separately.
 */
public class NonCombinableTextInputFormat extends TextInputFormat
    implements CombineHiveInputFormat.AvoidSplitCombination {

  @Override
  public boolean shouldSkipCombine(Path path, Configuration conf) {
    return true;
  }
}
