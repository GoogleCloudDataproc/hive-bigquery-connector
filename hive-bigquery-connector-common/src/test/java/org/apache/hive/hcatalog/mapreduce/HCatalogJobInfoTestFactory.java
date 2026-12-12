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
package org.apache.hive.hcatalog.mapreduce;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.hive.metastore.api.Table;

/**
 * Builds HCatalog job info objects the same way HCatalog does, for tests. It lives in HCatalog's
 * package because the methods it needs are package-private.
 */
public class HCatalogJobInfoTestFactory {

  /**
   * Builds an InputJobInfo without populating {@code partitions} (matching HCatalog's {@code
   * InitializeInput.getInputJobInfo}, which calls {@code HCatUtil.getInputJobProperties} before
   * calling {@code inputJobInfo.setPartitions(...)}). On Hive 1.2.1, deserializing such an
   * InputJobInfo throws a NullPointerException inside {@code InputJobInfo.readObject}.
   */
  public static InputJobInfo createInputJobInfoWithNullPartitions(
      Table table, Properties properties) throws IOException {
    InputJobInfo inputJobInfo =
        InputJobInfo.create(table.getDbName(), table.getTableName(), null, properties);
    inputJobInfo.setTableInfo(HCatTableInfo.valueOf(table));
    return inputJobInfo;
  }

  public static InputJobInfo createInputJobInfo(Table table, Properties properties)
      throws IOException {
    InputJobInfo inputJobInfo = createInputJobInfoWithNullPartitions(table, properties);
    // Hive 1 and 2 fail to deserialize an InputJobInfo whose partitions are null. HCatalog always
    // sets them, to an empty list for an unpartitioned table, before writing the job conf.
    inputJobInfo.setPartitions(new ArrayList<>());
    return inputJobInfo;
  }

  /**
   * Builds an InputJobInfo whose compressed partitions list holds an arbitrary object (for testing
   * that BigQueryInputFormat never deserializes mapreduce.lib.hcat.job.info, which would open an
   * unfiltered nested ObjectInputStream inside InputJobInfo.readObject).
   */
  @SuppressWarnings({"rawtypes", "unchecked"})
  public static InputJobInfo createInputJobInfoWithPartitionElement(Object element) {
    InputJobInfo inputJobInfo = InputJobInfo.create("default", "t", null, new Properties());
    ArrayList raw = new ArrayList();
    raw.add(element);
    inputJobInfo.setPartitions(raw);
    return inputJobInfo;
  }

  public static OutputJobInfo createOutputJobInfo(Table table, Map<String, String> partitionValues)
      throws IOException {
    OutputJobInfo outputJobInfo =
        OutputJobInfo.create(table.getDbName(), table.getTableName(), partitionValues);
    HCatTableInfo tableInfo = HCatTableInfo.valueOf(table);
    outputJobInfo.setTableInfo(tableInfo);
    outputJobInfo.setOutputSchema(tableInfo.getDataColumns());
    return outputJobInfo;
  }
}
