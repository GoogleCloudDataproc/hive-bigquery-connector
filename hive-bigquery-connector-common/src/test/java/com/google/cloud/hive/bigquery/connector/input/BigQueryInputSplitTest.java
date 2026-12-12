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
package com.google.cloud.hive.bigquery.connector.input;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.apache.hadoop.hive.ql.plan.TableScanDesc;
import org.apache.hadoop.mapred.JobConf;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class BigQueryInputSplitTest {

  @Test
  public void testGetSelectedFieldsSelectsAllColumnsOnMrJob() {
    JobConf jobConf = new JobConf(false);
    jobConf.set("hive.execution.engine", "mr");
    jobConf.set("hive.exec.plan", "file:///nonexistent/plan");
    jobConf.set("has.map.work", "true");
    // Even if hive.io.file.readcolumn.names holds another table's columns (HIVE-27115), MR
    // selects all columns without deserializing hive.exec.plan.
    jobConf.set("hive.io.file.readcolumn.names", "other_col");
    List<String> columns = Arrays.asList("number", "text", "_partitiondate");
    assertThat(BigQueryInputSplit.getSelectedFields(jobConf, columns))
        .containsExactly("number", "text", "_PARTITIONDATE");
  }

  /**
   * On MapReduce, BigQueryInputSplit must not call Utilities.getMapWork(jobConf), which
   * Kryo-deserializes hive.exec.plan from the shared JobConf (where another table could inject it).
   */
  @Test
  public void testCreateSplitsOnMrDoesNotDeserializeExecPlan(@TempDir Path tempDir)
      throws Exception {
    Path bogusPlan = tempDir.resolve("map.xml");
    Files.write(bogusPlan, "not-a-valid-kryo-plan".getBytes(StandardCharsets.UTF_8));

    JobConf jobConf = new JobConf(false);
    jobConf.set("fs.defaultFS", "file:///");
    jobConf.set("hive.execution.engine", "mr");
    jobConf.set("has.map.work", "true");
    jobConf.set("hive.exec.plan", tempDir.toUri().toString());
    jobConf.set("hive.io.file.readcolumn.names", "other_col");
    // Invoke getSelectedFields directly so this stays 100% offline with no GCP project/ADC needed.
    Set<String> selected =
        BigQueryInputSplit.getSelectedFields(jobConf, Arrays.asList("number", "text"));
    assertEquals(new HashSet<>(Arrays.asList("number", "text")), selected);
  }

  @Test
  public void testGetSelectedFieldsPrunesColumnsOnTezAndFetchJobs() {
    JobConf tezConf = new JobConf(false);
    tezConf.set("hive.execution.engine", "tez");
    tezConf.set("hive.io.file.readcolumn.names", "text,_partitiontime");
    List<String> columns = Arrays.asList("number", "text", "_partitiontime");
    assertThat(BigQueryInputSplit.getSelectedFields(tezConf, columns))
        .containsExactly("text", "_PARTITIONTIME");

    // MR engine without hive.exec.plan (FetchTask or HCatalog) still prunes columns.
    JobConf fetchConf = new JobConf(false);
    fetchConf.set("hive.execution.engine", "mr");
    fetchConf.set("hive.io.file.readcolumn.names", "number");
    assertThat(BigQueryInputSplit.getSelectedFields(fetchConf, columns)).containsExactly("number");
  }

  @Test
  public void testTranslateFilterSkipsNullAndEmptySerializedExpression() {
    JobConf emptyConf = new JobConf(false);
    assertThat(BigQueryInputSplit.translateFilter(emptyConf)).isEqualTo(Optional.empty());

    emptyConf.set(TableScanDesc.FILTER_EXPR_CONF_STR, "");
    assertThat(BigQueryInputSplit.translateFilter(emptyConf)).isEqualTo(Optional.empty());
  }
}
