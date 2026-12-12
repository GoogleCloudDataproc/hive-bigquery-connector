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

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.hive.bigquery.connector.BigQuerySerDe;
import com.google.cloud.hive.bigquery.connector.BigQueryStorageHandlerBase;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;
import org.apache.hadoop.hive.serde.serdeConstants;
import org.apache.hive.common.util.HiveVersionInfo;
import org.apache.hive.hcatalog.common.HCatConstants;
import org.apache.hive.hcatalog.common.HCatUtil;
import org.apache.hive.hcatalog.mapreduce.HCatalogJobInfoTestFactory;
import org.apache.hive.hcatalog.mapreduce.InputJobInfo;
import org.apache.hive.hcatalog.mapreduce.OutputJobInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public abstract class HCatalogUtilsTestBase {

  /** Stands in for a deserialization gadget: records whether its readObject() ran. */
  static class Gadget implements Serializable {
    private static final long serialVersionUID = 1L;
    static volatile boolean deserialized = false;

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
      in.defaultReadObject();
      deserialized = true;
    }
  }

  static class SerializableInvocationHandler implements InvocationHandler, Serializable {
    private static final long serialVersionUID = 1L;

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) {
      return null;
    }
  }

  /** Returns the Hive-version-specific storage handler class, used as the table's handler. */
  protected abstract Class<? extends BigQueryStorageHandlerBase> getStorageHandlerClass();

  @BeforeEach
  public void resetGadget() {
    Gadget.deserialized = false;
  }

  private Table createTable() {
    // Covers all the column types the connector supports, so that the serialized schema contains
    // every type info class.
    String[][] columns = {
      {"tiny_int_val", "tinyint"},
      {"small_int_val", "smallint"},
      {"int_val", "int"},
      {"big_int_val", "bigint"},
      {"bl", "boolean"},
      {"fixed_char", "char(10)"},
      {"var_char", "varchar(10)"},
      {"str", "string"},
      {"day", "date"},
      {"ts", "timestamp"},
      {"bin", "binary"},
      {"fl", "float"},
      {"dbl", "double"},
      {"nums", "struct<min:decimal(38,9),max:decimal(38,9),pi:decimal(38,9),big_pi:decimal(38,9)>"},
      {"int_arr", "array<bigint>"},
      {"int_struct_arr", "array<struct<i:bigint>>"},
      {"mixed_struct", "struct<float_field:float,ts_field:timestamp>"},
      {"mp", "map<string,map<string,bigint>>"}
    };
    List<FieldSchema> fieldSchemas = new ArrayList<>();
    for (String[] column : columns) {
      fieldSchemas.add(new FieldSchema(column[0], column[1], null));
    }
    StorageDescriptor sd = new StorageDescriptor();
    sd.setCols(fieldSchemas);
    sd.setSerdeInfo(new SerDeInfo(null, BigQuerySerDe.class.getName(), new HashMap<>()));
    sd.setBucketCols(new ArrayList<>());
    sd.setSortCols(new ArrayList<>());
    sd.setParameters(new HashMap<>());
    Table table = new Table();
    table.setDbName("default");
    table.setTableName("all_types");
    table.setOwner("test");
    table.setTableType("EXTERNAL_TABLE");
    table.setSd(sd);
    table.setPartitionKeys(new ArrayList<>());
    Map<String, String> parameters = new HashMap<>();
    parameters.put("bq.table", "myproject.mydataset.all_types");
    parameters.put("EXTERNAL", "TRUE");
    parameters.put("storage_handler", getStorageHandlerClass().getName());
    table.setParameters(parameters);
    return table;
  }

  private static Configuration confWith(String key, String value) {
    Configuration conf = new Configuration(false);
    conf.set(key, value);
    return conf;
  }

  private static Set<String> recordResolvedClasses(String serialized) throws Exception {
    try (RecordingObjectInputStream in =
        new RecordingObjectInputStream(
            new ByteArrayInputStream(HCatUtil.decodeBytes(serialized)))) {
      in.readObject();
      return in.getResolvedClasses();
    }
  }

  /** Checks that every class in the serialized object is in the allowlist. */
  private static void assertAllClassesAllowed(String serialized) throws Exception {
    Set<String> resolvedClasses = recordResolvedClasses(serialized);
    // Printed so that the allowlist can be derived for each Hive version
    System.out.printf(
        "HCatalog job info classes (Hive %s): %s%n", HiveVersionInfo.getVersion(), resolvedClasses);
    Set<String> notAllowed = new TreeSet<>();
    for (String className : resolvedClasses) {
      if (!HCatalogObjectInputStream.isAllowed(className)) {
        notAllowed.add(className);
      }
    }
    assertWithMessage("Classes missing from the allowlist").that(notAllowed).isEmpty();
  }

  @Test
  public void testInputJobInfoRoundTrip() throws Exception {
    Properties properties = new Properties();
    properties.setProperty("some.property", "some value");
    InputJobInfo original =
        HCatalogJobInfoTestFactory.createInputJobInfo(createTable(), properties);
    String serialized = HCatUtil.serialize(original);
    assertAllClassesAllowed(serialized);

    InputJobInfo inputJobInfo = HCatalogUtils.deserializeHCatalogInputJobInfo(serialized);
    assertThat(inputJobInfo.getDatabaseName()).isEqualTo("default");
    assertThat(inputJobInfo.getTableName()).isEqualTo("all_types");
    assertThat(inputJobInfo.getProperties().getProperty("some.property")).isEqualTo("some value");
    assertThat(inputJobInfo.getTableInfo().getDataColumns().getFieldNames())
        .isEqualTo(original.getTableInfo().getDataColumns().getFieldNames());
    assertThat(inputJobInfo.getTableInfo().getDataColumns().get("mp").getTypeString())
        .isEqualTo("map<string,map<string,bigint>>");
    assertThat(inputJobInfo.getTableInfo().getStorerInfo().getProperties().getProperty("bq.table"))
        .isEqualTo("myproject.mydataset.all_types");
  }

  @Test
  public void testGetHCatalogInputJobInfoFromConfRoundTripAndRejectsGadget() throws Exception {
    Properties properties = new Properties();
    properties.setProperty("some.property", "some value");
    InputJobInfo original =
        HCatalogJobInfoTestFactory.createInputJobInfo(createTable(), properties);
    String serialized = HCatUtil.serialize(original);

    InputJobInfo inputJobInfo =
        HCatalogUtils.getHCatalogInputJobInfo(
            confWith(HCatConstants.HCAT_KEY_JOB_INFO, serialized));
    assertThat(inputJobInfo.getDatabaseName()).isEqualTo("default");
    assertThat(inputJobInfo.getTableName()).isEqualTo("all_types");

    String gadgetSerialized = HCatUtil.serialize(new Gadget());
    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () ->
                HCatalogUtils.getHCatalogInputJobInfo(
                    confWith(HCatConstants.HCAT_KEY_JOB_INFO, gadgetSerialized)));
    assertThat(exception).hasCauseThat().isInstanceOf(InvalidClassException.class);
    assertThat(Gadget.deserialized).isFalse();
  }

  @Test
  public void testPutTableInfoJobPropertiesHandlesNullAndPresentLocation() throws Exception {
    Table tableWithoutLocation = createTable();
    InputJobInfo infoWithoutLocation =
        HCatalogJobInfoTestFactory.createInputJobInfo(tableWithoutLocation, new Properties());
    Map<String, String> propsWithoutLocation = new HashMap<>();
    HCatalogUtils.putTableInfoJobProperties(
        propsWithoutLocation, infoWithoutLocation.getTableInfo());
    assertThat(propsWithoutLocation).doesNotContainKey(hive_metastoreConstants.META_TABLE_LOCATION);
    assertThat(propsWithoutLocation.get(serdeConstants.LIST_COLUMNS)).contains("tiny_int_val");
    assertThat(propsWithoutLocation.get(serdeConstants.LIST_COLUMN_TYPES)).contains("tinyint");

    Table tableWithLocation = createTable();
    tableWithLocation.getSd().setLocation("file:///warehouse/all_types");
    InputJobInfo infoWithLocation =
        HCatalogJobInfoTestFactory.createInputJobInfo(tableWithLocation, new Properties());
    Map<String, String> propsWithLocation = new HashMap<>();
    HCatalogUtils.putTableInfoJobProperties(propsWithLocation, infoWithLocation.getTableInfo());
    assertThat(propsWithLocation.get(hive_metastoreConstants.META_TABLE_LOCATION))
        .isEqualTo("file:///warehouse/all_types");
  }

  @Test
  public void testOutputJobInfoRoundTrip() throws Exception {
    OutputJobInfo original =
        HCatalogJobInfoTestFactory.createOutputJobInfo(createTable(), new HashMap<>());
    String serialized = HCatUtil.serialize(original);
    assertAllClassesAllowed(serialized);

    OutputJobInfo outputJobInfo =
        HCatalogUtils.getHCatalogOutputJobInfo(
            confWith(HCatConstants.HCAT_KEY_OUTPUT_INFO, serialized));
    assertThat(outputJobInfo.getDatabaseName()).isEqualTo("default");
    assertThat(outputJobInfo.getTableName()).isEqualTo("all_types");
    assertThat(outputJobInfo.getOutputSchema().getFieldNames())
        .isEqualTo(original.getOutputSchema().getFieldNames());
    assertThat(outputJobInfo.getTableInfo().getDataColumns().get("nums").getTypeString())
        .isEqualTo(
            "struct<min:decimal(38,9),max:decimal(38,9),pi:decimal(38,9),big_pi:decimal(38,9)>");
  }

  @Test
  public void testInputJobInfoRejectsGadget() throws IOException {
    String serialized = HCatUtil.serialize(new Gadget());
    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> HCatalogUtils.deserializeHCatalogInputJobInfo(serialized));
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Failed to deserialize HCatalog input job info configuration property"
                + " (mapreduce.lib.hcat.job.info): "
                + Gadget.class.getName()
                + "; Class not allowed in HCatalog job info objects");
    assertThat(exception).hasCauseThat().isInstanceOf(InvalidClassException.class);
    assertThat(Gadget.deserialized).isFalse();
  }

  @Test
  public void testOutputJobInfoRejectsGadget() throws IOException {
    String serialized = HCatUtil.serialize(new Gadget());
    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () ->
                HCatalogUtils.getHCatalogOutputJobInfo(
                    confWith(HCatConstants.HCAT_KEY_OUTPUT_INFO, serialized)));
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Failed to deserialize HCatalog output job info configuration property"
                + " (mapreduce.lib.hcatoutput.info): "
                + Gadget.class.getName()
                + "; Class not allowed in HCatalog job info objects");
    assertThat(Gadget.deserialized).isFalse();
  }

  @Test
  public void testRejectsGadgetNestedInAllowedClass() throws IOException {
    Properties properties = new Properties();
    properties.put("key", new Gadget());
    String serialized = HCatUtil.serialize(properties);
    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> HCatalogUtils.deserializeHCatalogInputJobInfo(serialized));
    assertThat(exception).hasMessageThat().contains(Gadget.class.getName());
    assertThat(Gadget.deserialized).isFalse();
  }

  @Test
  public void testDeserializeHCatalogPropertiesRoundTripAndRejectsGadget() throws IOException {
    Properties props = new Properties();
    props.setProperty("fs.gs.block.size", "134217728");
    String serialized = HCatUtil.serialize(props);
    Properties deserialized =
        HCatalogUtils.deserializeHCatalogProperties(
            serialized, "mapreduce.lib.hcatoutput.hive.conf");
    assertThat(deserialized.getProperty("fs.gs.block.size")).isEqualTo("134217728");

    Properties evil = new Properties();
    evil.put("k", new Gadget());
    String evilSerialized = HCatUtil.serialize(evil);
    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () ->
                HCatalogUtils.deserializeHCatalogProperties(
                    evilSerialized, "mapreduce.lib.hcatoutput.hive.conf"));
    assertThat(exception).hasMessageThat().contains(Gadget.class.getName());
    assertThat(Gadget.deserialized).isFalse();
  }

  @Test
  public void testRejectsProxy() throws IOException {
    Serializable proxy =
        (Serializable)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {Serializable.class, Runnable.class},
                new SerializableInvocationHandler());
    String serialized = HCatUtil.serialize(proxy);
    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> HCatalogUtils.deserializeHCatalogInputJobInfo(serialized));
    assertThat(exception)
        .hasMessageThat()
        .contains("Proxy classes are not allowed in HCatalog job info objects");
  }

  @Test
  public void testRejectsUnexpectedAllowedType() throws IOException {
    String serialized = HCatUtil.serialize(new ArrayList<>(Arrays.asList("a", "b")));
    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> HCatalogUtils.deserializeHCatalogInputJobInfo(serialized));
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Failed to deserialize HCatalog input job info configuration property"
                + " (mapreduce.lib.hcat.job.info): expected"
                + " org.apache.hive.hcatalog.mapreduce.InputJobInfo but got java.util.ArrayList");
  }

  @Test
  public void testIsAllowedRejectsArrays() {
    assertThat(HCatalogObjectInputStream.isAllowed("java.lang.Integer")).isTrue();
    assertThat(HCatalogObjectInputStream.isAllowed("[B")).isFalse();
    assertThat(HCatalogObjectInputStream.isAllowed("[[I")).isFalse();
    assertThat(HCatalogObjectInputStream.isAllowed("[Ljava.lang.Integer;")).isFalse();
    assertThat(HCatalogObjectInputStream.isAllowed("[L" + Gadget.class.getName() + ";")).isFalse();
    assertThat(HCatalogObjectInputStream.isAllowed(Gadget.class.getName())).isFalse();
  }

  @Test
  public void testRejectsArrayNestedInAllowedClass() throws IOException {
    Properties properties = new Properties();
    properties.put("key", new byte[] {1, 2, 3});
    String serialized = HCatUtil.serialize(properties);
    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> HCatalogUtils.deserializeHCatalogInputJobInfo(serialized));
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Failed to deserialize HCatalog input job info configuration property"
                + " (mapreduce.lib.hcat.job.info): [B; Class not allowed in HCatalog job info"
                + " objects");
  }
}
