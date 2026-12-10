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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.hive.bigquery.connector.BigQueryStorageHandler;
import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import java.io.ByteArrayOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.DeflaterOutputStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.SerializationUtilities;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.plan.ExprNodeConstantDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeGenericFuncDesc;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDFOPEqual;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.JobConf;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class BigQueryInputSplitTest {

  private static final AtomicBoolean KRYO_TRIGGERED = new AtomicBoolean(false);

  /** Key whose hashCode flips a flag when Kryo reconstructs a HashMap containing it. */
  public static class KryoTrigger implements Serializable {
    private static final long serialVersionUID = 1L;

    @Override
    public int hashCode() {
      KRYO_TRIGGERED.set(true);
      return 1;
    }

    @Override
    public boolean equals(Object other) {
      return this == other;
    }
  }

  @BeforeEach
  public void resetTrigger() {
    KRYO_TRIGGERED.set(false);
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static String serializedPlanGadget() throws Exception {
    org.apache.hadoop.hive.ql.plan.MapWork mapWork = new org.apache.hadoop.hive.ql.plan.MapWork();
    // Put a HashMap keyed by KryoTrigger inside MapWork so Kryo invokes hashCode() during
    // Utilities.getMapWork deserialization.
    HashMap payload = new HashMap();
    payload.put(new KryoTrigger(), "x");
    ((Map) mapWork.getAliasToWork()).put("trigger", payload);
    KRYO_TRIGGERED.set(false);
    ByteArrayOutputStream raw = new ByteArrayOutputStream();
    try (DeflaterOutputStream deflater = new DeflaterOutputStream(raw)) {
      SerializationUtilities.serializePlan(mapWork, deflater);
    }
    return Base64.getEncoder().encodeToString(raw.toByteArray());
  }

  private static String serializedFilterGadget() {
    HashMap<Object, Object> payload = new HashMap<>();
    payload.put(new KryoTrigger(), "x");
    KRYO_TRIGGERED.set(false);
    ExprNodeConstantDesc constant =
        new ExprNodeConstantDesc(TypeInfoFactory.stringTypeInfo, payload);
    ExprNodeGenericFuncDesc expr =
        new ExprNodeGenericFuncDesc(
            TypeInfoFactory.booleanTypeInfo,
            new GenericUDFOPEqual(),
            Collections.singletonList(constant));
    return SerializationUtilities.serializeExpression(expr);
  }

  private static JobConf baseMrSplitJobConf() {
    Configuration compileConf = new Configuration(false);
    compileConf.set("hive.execution.engine", "mr");
    compileConf.set("bq.access.token", "not-a-real-token");
    JobConf jobConf = new JobConf(compileConf);
    jobConf.set("bq.table", "myproject.mydataset.mytable");
    jobConf.set("columns", "number,text");
    jobConf.set("columns.types", "bigint:string");
    jobConf.set("location", "/tmp/warehouse/mytable");
    jobConf.set("mapreduce.input.fileinputformat.inputdir", "/tmp/warehouse/mytable");
    jobConf
        .getCredentials()
        .addSecretKey(
            new Text(CredentialsDigest.SPLIT_CLAIM_KEY), "true".getBytes(StandardCharsets.UTF_8));
    jobConf
        .getCredentials()
        .addSecretKey(
            new Text(CredentialsDigest.DIGEST_KEY),
            CredentialsDigest.compute(compileConf, CredentialsDigest.Scope.CREDENTIALS)
                .getBytes(StandardCharsets.UTF_8));
    jobConf
        .getCredentials()
        .addSecretKey(
            new Text(CredentialsDigest.READ_DIGEST_KEY),
            CredentialsDigest.compute(compileConf, CredentialsDigest.Scope.READ)
                .getBytes(StandardCharsets.UTF_8));
    return jobConf;
  }

  /**
   * BigQueryInputSplit must not call Utilities.getMapWork(jobConf), which Kryo-deserializes a query
   * plan from conf keys (hive.exec.plan, hive.rpc.query.plan) that another table can control.
   */
  @Test
  public void testMrGetSplitsDoesNotDeserializePlanFromConf() throws Exception {
    JobConf jobConf = baseMrSplitJobConf();
    jobConf.set("has.map.work", "true");
    jobConf.set("hive.rpc.query.plan", "true");
    jobConf.set("hive.exec.plan", "/test-plan");
    jobConf.set(
        "mapred.mapper.class", org.apache.hadoop.hive.ql.exec.mr.ExecMapper.class.getName());
    jobConf.set("/test-plan/map.xml", serializedPlanGadget());
    // Stop before any network RPC with an invalid filter value after column projection runs.
    jobConf.set("hive.io.filter.expr.serialized", "not-valid-kryo");
    assertThrows(RuntimeException.class, () -> new BigQueryInputFormat().getSplits(jobConf, 1));
    assertFalse(
        KRYO_TRIGGERED.get(),
        "BigQueryInputSplit must not invoke Utilities.getMapWork Kryo deserialization");
  }

  /**
   * Simulates a cross-table self-join where another table wrote hive.io.filter.expr.serialized into
   * the shared JobConf and HiveInputFormat skipped pushFilters (tableScan == null).
   */
  @Test
  public void testSharedJobConfFilterFromOtherTableIsClearedBeforeGetSplits() throws Exception {
    String filterGadget = serializedFilterGadget();

    Properties bqProps = new Properties();
    bqProps.setProperty("name", "default.mytable");
    bqProps.setProperty("bq.table", "myproject.mydataset.mytable");
    bqProps.setProperty("columns", "number,text");
    bqProps.setProperty("columns.types", "bigint:string");
    bqProps.setProperty("location", "/tmp/warehouse/mytable");
    bqProps.setProperty("storage_handler", BigQueryStorageHandler.class.getName());
    TableDesc bqTableDesc =
        new TableDesc(BigQueryInputFormat.class, BigQueryOutputFormat.class, bqProps);

    Configuration compileConf = new Configuration(false);
    compileConf.set("hive.execution.engine", "mr");
    compileConf.set("bq.access.token", "not-a-real-token");
    BigQueryStorageHandler handler = new BigQueryStorageHandler();
    handler.setConf(compileConf);
    Map<String, String> jobProperties = new HashMap<>();
    Map<String, String> jobSecrets = new HashMap<>();
    handler.configureInputJobProperties(bqTableDesc, jobProperties);
    handler.configureInputJobCredentials(bqTableDesc, jobSecrets);
    bqTableDesc.setJobProperties(jobProperties);
    bqTableDesc.setJobSecrets(jobSecrets);

    // Another table planted hive.io.filter.expr.serialized into the shared MR job conf
    JobConf sharedConf = new JobConf(compileConf);
    sharedConf.set("hive.io.filter.expr.serialized", filterGadget);

    // HiveInputFormat.addSplitsForGroup copies the BigQuery table's properties and secrets, then
    // skips pushFilters when tableScan == null (self-join).
    Utilities.copyTablePropertiesToConf(bqTableDesc, sharedConf);
    assertEquals("", sharedConf.get("hive.io.filter.expr.serialized"));

    // Verify BigQueryInputSplit does not deserialize an empty serialized filter (if it did, Kryo
    // would fail or trigger on non-empty).
    assertFalse(BigQueryInputSplit.translateSerializedFilter(sharedConf).isPresent());
    assertFalse(KRYO_TRIGGERED.get());
  }

  @Test
  public void testGetSelectedFields() {
    List<String> allCols = Arrays.asList("number", "text", "_partitiontime", "_partitiondate");

    // MR job (hive.exec.plan set): selects all columns (HIVE-27115 workaround without getMapWork)
    JobConf mrJob = new JobConf(false);
    mrJob.set("hive.execution.engine", "mr");
    mrJob.set("hive.exec.plan", "/tmp/some-plan");
    mrJob.set("hive.io.file.read.all.columns", "false");
    mrJob.set("hive.io.file.readcolumn.names", "other_table_col");
    assertEquals(
        new HashSet<>(Arrays.asList("number", "text", "_PARTITIONTIME", "_PARTITIONDATE")),
        BigQueryInputSplit.getSelectedFields(mrJob, allCols));

    // Fetch task with engine=mr (hive.exec.plan unset): still prunes columns
    JobConf mrFetch = new JobConf(false);
    mrFetch.set("hive.execution.engine", "mr");
    mrFetch.set("hive.io.file.read.all.columns", "false");
    mrFetch.set("hive.io.file.readcolumn.names", "number,_partitiondate");
    assertEquals(
        new HashSet<>(Arrays.asList("number", "_PARTITIONDATE")),
        BigQueryInputSplit.getSelectedFields(mrFetch, allCols));

    // Tez: prunes columns
    JobConf tezJob = new JobConf(false);
    tezJob.set("hive.execution.engine", "tez");
    tezJob.set("hive.exec.plan", "/tmp/some-plan");
    tezJob.set("hive.io.file.read.all.columns", "false");
    tezJob.set("hive.io.file.readcolumn.names", "text");
    assertEquals(
        Collections.singleton("text"), BigQueryInputSplit.getSelectedFields(tezJob, allCols));

    // Tez COUNT(*): read.all.columns=false and empty readcolumn.names -> empty selected fields
    JobConf tezCount = new JobConf(false);
    tezCount.set("hive.execution.engine", "tez");
    tezCount.set("hive.io.file.read.all.columns", "false");
    tezCount.set("hive.io.file.readcolumn.names", "");
    assertTrue(BigQueryInputSplit.getSelectedFields(tezCount, allCols).isEmpty());
  }
}
