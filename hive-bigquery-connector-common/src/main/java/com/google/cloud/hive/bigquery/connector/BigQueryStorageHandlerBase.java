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
package com.google.cloud.hive.bigquery.connector;

import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryClient.CreateTableOptions;
import com.google.cloud.bigquery.connector.common.BigQueryClientModule;
import com.google.cloud.bigquery.connector.common.BigQueryConnectorException.InvalidSchemaException;
import com.google.cloud.bigquery.connector.common.BigQueryCredentialsSupplier;
import com.google.cloud.bigquery.connector.common.BigQueryUtil;
import com.google.cloud.bigquery.connector.common.ComparisonResult;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConnectorModule;
import com.google.cloud.hive.bigquery.connector.config.TablePropertiesValidator;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputCommitter;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import com.google.cloud.hive.bigquery.connector.output.FailureExecHook;
import com.google.cloud.hive.bigquery.connector.utils.JobUtils;
import com.google.cloud.hive.bigquery.connector.utils.avro.AvroUtils;
import com.google.cloud.hive.bigquery.connector.utils.bq.BigQuerySchemaConverter;
import com.google.cloud.hive.bigquery.connector.utils.hcatalog.HCatalogUtils;
import com.google.cloud.hive.bigquery.connector.utils.hive.HiveUtils;
import com.google.common.base.Preconditions;
import com.google.inject.Guice;
import com.google.inject.Injector;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.SortedSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.ql.hooks.ExecuteWithHookContext;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.HiveStorageHandler;
import org.apache.hadoop.hive.ql.metadata.HiveStoragePredicateHandler;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeGenericFuncDesc;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.hive.ql.security.authorization.DefaultHiveAuthorizationProvider;
import org.apache.hadoop.hive.ql.security.authorization.HiveAuthorizationProvider;
import org.apache.hadoop.hive.serde2.AbstractSerDe;
import org.apache.hadoop.hive.serde2.Deserializer;
import org.apache.hadoop.hive.serde2.objectinspector.StructObjectInspector;
import org.apache.hadoop.mapred.InputFormat;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.JobContext;
import org.apache.hadoop.mapred.OutputFormat;
import org.apache.hive.hcatalog.common.HCatConstants;
import org.apache.hive.hcatalog.mapreduce.OutputJobInfo;

/** Main entrypoint for Hive/BigQuery interactions. */
@SuppressWarnings({"rawtypes", "deprecated"})
public abstract class BigQueryStorageHandlerBase
    implements HiveStoragePredicateHandler, HiveStorageHandler {

  Configuration conf;

  @Override
  public Class<? extends InputFormat> getInputFormatClass() {
    return BigQueryInputFormat.class;
  }

  @Override
  public Class<? extends OutputFormat> getOutputFormatClass() {
    return BigQueryOutputFormat.class;
  }

  @Override
  public Class<? extends AbstractSerDe> getSerDeClass() {
    return BigQuerySerDe.class;
  }

  @Override
  public HiveAuthorizationProvider getAuthorizationProvider() throws HiveException {
    return new DefaultHiveAuthorizationProvider();
  }

  @Override
  public DecomposedPredicate decomposePredicate(
      JobConf jobConf, Deserializer deserializer, ExprNodeDesc exprNodeDesc) {
    // TODO: See if we can dissociate the pushed predicates from the residual ones
    DecomposedPredicate predicate = new DecomposedPredicate();
    predicate.residualPredicate = (ExprNodeGenericFuncDesc) exprNodeDesc;
    predicate.pushedPredicate = (ExprNodeGenericFuncDesc) exprNodeDesc;
    return predicate;
  }

  @Override
  public void setConf(Configuration configuration) {
    conf = configuration;
    String engine = HiveConf.getVar(conf, HiveConf.ConfVars.HIVE_EXECUTION_ENGINE).toLowerCase();
    if (engine.equals("tez")) {
      // Tez does not use OutputCommitter. So we set up a failure hook to
      // simulate `OutputCommitter.abortJob()`
      addExecHook(ConfVars.ONFAILUREHOOKS.varname, FailureExecHook.class);
    }
  }

  @Override
  public Configuration getConf() {
    return conf;
  }

  /**
   * Keeps track of the table so we can properly clean things up later in the output committer. This
   * function might be called multiple times if the job outputs data to multiple tables.
   */
  protected void registerOutputTable(TableDesc tableDesc) {
    // Figure out the output table(s)
    String hmsDbTableName = tableDesc.getTableName();
    String tables = conf.get(HiveBigQueryConfig.OUTPUT_TABLES_KEY);
    tables =
        tables == null
            ? hmsDbTableName
            : tables + HiveBigQueryConfig.OUTPUT_TABLE_NAMES_SEPARATOR + hmsDbTableName;
    conf.set(HiveBigQueryConfig.OUTPUT_TABLES_KEY, tables);
  }

  /** Note: This function does not get called when using HCatalog. */
  @Override
  public void configureJobConf(TableDesc tableDesc, JobConf jobConf) {
    String engine = HiveConf.getVar(conf, HiveConf.ConfVars.HIVE_EXECUTION_ENGINE).toLowerCase();
    if ((engine.equals("tez") && HiveUtils.enableCommitterInTez(conf))) {
      // This version of Hive enables tez committer HIVE-24629
      conf.set(HiveBigQueryConfig.HADOOP_COMMITTER_CLASS_KEY, NoOpCommitter.class.getName());
    } else if (engine.equals("mr")) {
      if (conf.get(HiveBigQueryConfig.THIS_IS_AN_OUTPUT_JOB, "false").equals("true")) {
        // Only set the OutputCommitter class if we're dealing with an actual output job,
        // i.e. where data gets written to BigQuery. Otherwise, the "mr" engine will call
        // the OutputCommitter.commitJob() method even for some queries
        // (e.g. "select count(*)") that aren't actually supposed to output data.
        jobConf.set(
            HiveBigQueryConfig.HADOOP_COMMITTER_CLASS_KEY, BigQueryOutputCommitter.class.getName());
      }
    }
    // Keep track of the table so we can properly clean things up later in the output committer
    registerOutputTable(tableDesc);
  }

  /**
   * Committer with no-op job commit. Set this for Tez so it uses BigQueryMetaHook's
   * commitInsertTable to commit per table. For task commit/abort and job abort still use our
   * regular OutputCommitter.
   */
  static class NoOpCommitter extends BigQueryOutputCommitter {
    @Override
    public void commitJob(JobContext jobContext) throws IOException {
      // do nothing
    }
  }

  protected static void validateTempGcsPath(
      String tempGcsPath, BigQueryCredentialsSupplier credentialsSupplier) {
    if (tempGcsPath == null || tempGcsPath.trim().equals("")) {
      throw new RuntimeException(
          String.format(
              "The '%s' property must be set when using the '%s' write method.",
              HiveBigQueryConfig.TEMP_GCS_PATH_KEY, HiveBigQueryConfig.WRITE_METHOD_INDIRECT));
    } else if (!JobUtils.hasGcsWriteAccess(credentialsSupplier, tempGcsPath)) {
      throw new RuntimeException(
          String.format(
              "Does not have write access to the following GCS path, or bucket does not exist: %s",
              tempGcsPath));
    }
  }

  public static void configureJobDetailsForIndirectWrite(
      HiveBigQueryConfig opts,
      JobDetails jobDetails,
      BigQueryCredentialsSupplier credentialsSupplier) {
    // validate the temp GCS path to store the temporary Avro files
    validateTempGcsPath(opts.getTempGcsPath(), credentialsSupplier);
    // Convert BigQuery schema to Avro schema
    StructObjectInspector rowObjectInspector =
        BigQuerySerDe.getRowObjectInspector(jobDetails.getTableProperties());
    org.apache.avro.Schema avroSchema =
        AvroUtils.getAvroSchema(rowObjectInspector, jobDetails.getBigquerySchema().getFields());
    jobDetails.setAvroSchema(avroSchema);
  }

  /** Add the given hook to the appropriate configuration's pre/post/failure hooks property. */
  public void addExecHook(String hookType, Class<? extends ExecuteWithHookContext> hookCLass) {
    String hooks = conf.get(hookType, "").trim();
    if (!hooks.contains(hookCLass.getName())) {
      hooks = hooks.isEmpty() ? hookCLass.getName() : hooks + "," + hookCLass.getName();
      conf.set(hookType, hooks);
    }
  }

  /**
   * Appended to the error for tables with denied properties, on Hive versions that don't allow
   * ALTER TABLE on non-native tables at all (Hive 1.x and 2.x reject even UNSET TBLPROPERTIES).
   */
  protected static final String NO_ALTER_TABLE_REMEDIATION_NOTE =
      " This version of Hive doesn't allow ALTER TABLE on BigQuery tables, so instead remove the"
          + " properties directly in the Hive metastore, or drop and recreate the table (dropping a"
          + " managed table also deletes its BigQuery table).";

  /** Returns a note appended to the error for tables with denied properties. */
  protected String getDeniedTablePropertiesRemediationNote() {
    return "";
  }

  /**
   * Fails the query if the table has properties that must only come from the cluster configuration.
   * Hive calls the configure*JobProperties methods at compile time on HiveServer2, before it copies
   * the table properties into the job configuration, so this blocks those properties on every read
   * and write path. On executors, a table property can't be told apart from a cluster setting.
   */
  protected void assertNoDeniedTableProperties(TableDesc tableDesc) {
    SortedSet<String> deniedKeys =
        TablePropertiesValidator.findDeniedKeys(tableDesc.getProperties());
    if (!deniedKeys.isEmpty()) {
      throw new IllegalArgumentException(
          TablePropertiesValidator.readWriteErrorMessage(tableDesc.getTableName(), deniedKeys)
              + getDeniedTablePropertiesRemediationNote());
    }
  }

  @Override
  public void configureOutputJobProperties(TableDesc tableDesc, Map<String, String> jobProperties) {
    assertNoDeniedTableProperties(tableDesc);
    Properties tableProperties = tableDesc.getProperties();

    // Special treatment for HCatalog
    if (conf.get(HCatalogUtils.HCAT_OUTPUT_ID_HASH) != null
        && conf.get(HCatalogUtils.HCAT_OUTPUT_SCHEMA) == null) {
      registerOutputTable(tableDesc);
      // In this case, we're missing too much information to proceed. For example, somehow the
      // `pig.script.id` conf property is missing if you're using Pig.
      // This appears to be the case when HCatalog configures the OutputCommitter.
      conf.set("name", (String) tableDesc.getProperties().get("name"));
      return;
    }

    String engine = HiveConf.getVar(conf, HiveConf.ConfVars.HIVE_EXECUTION_ENGINE).toLowerCase();
    if (engine.equals("mr")) {
      // A workaround for mr mode, as MapRedTask.execute resets mapred.output.committer.class
      conf.set(HiveBigQueryConfig.THIS_IS_AN_OUTPUT_JOB, "true");
    }

    // Figure out the Hive table's corresponding BigQuery schema
    Schema bigQuerySchema = BigQuerySchemaConverter.toBigQuerySchema(conf, tableDesc);

    // More special treatment for HCatalog
    if (HCatalogUtils.isHCatalogOutputJob(conf)) {
      OutputJobInfo outputJobInfo = HCatalogUtils.getHCatalogOutputJobInfo(conf);
      HCatalogUtils.updateTablePropertiesForHCatalog(tableProperties, outputJobInfo.getTableInfo());
      conf.set(
          HiveBigQueryConfig.HADOOP_COMMITTER_CLASS_KEY, BigQueryOutputCommitter.class.getName());
    }

    // Save the job details file to disk
    JobDetails jobDetails = new JobDetails();
    HiveBigQueryConfig opts = HiveBigQueryConfig.from(conf, tableProperties);
    jobDetails.setWriteMethod(opts.getWriteMethod());
    jobDetails.setBigquerySchema(bigQuerySchema);
    jobDetails.setTableProperties(tableProperties);
    jobDetails.setTableId(
        BigQueryUtil.parseTableId(tableProperties.getProperty(HiveBigQueryConfig.TABLE_KEY)));

    if (opts.getWriteMethod().equals(HiveBigQueryConfig.WRITE_METHOD_INDIRECT)) {
      Injector injector =
          Guice.createInjector(
              new BigQueryClientModule(), new HiveBigQueryConnectorModule(conf, tableProperties));
      configureJobDetailsForIndirectWrite(
          opts, jobDetails, injector.getInstance(BigQueryCredentialsSupplier.class));
    }

    try {
      createBigQueryTableIfNotExist(jobDetails);
    } catch (Exception e) {
      throw new RuntimeException(e + ". The KMS key is: " + opts.getKmsKeyName());
    }

    // Save the job details file to disk
    jobDetails.writeFile(conf);
  }

  /**
   * This function determines whether the destination table exists: if it doesn't, then create it.
   */
  public void createBigQueryTableIfNotExist(JobDetails jobDetails) throws IllegalArgumentException {
    Injector injector =
        Guice.createInjector(new BigQueryClientModule(), new HiveBigQueryConnectorModule(conf));
    BigQueryClient bqClient = injector.getInstance(BigQueryClient.class);
    HiveBigQueryConfig opts = injector.getInstance(HiveBigQueryConfig.class);
    if (bqClient.tableExists(jobDetails.getTableId())) {
      // Check that the destination table's schema matches that of the insert query
      TableInfo destinationTable = bqClient.getTable(jobDetails.getTableId());
      Schema destinationTableSchema = destinationTable.getDefinition().getSchema();
      ComparisonResult comparisonResult =
          BigQueryUtil.schemaWritable(
              jobDetails.getBigquerySchema(),
              destinationTableSchema,
              false, /* regardFieldOrder */
              opts.getEnableModeCheckForSchemaFields());
      Preconditions.checkArgument(
          comparisonResult.valuesAreEqual(),
          new InvalidSchemaException(
              "Destination table's schema is not compatible with query's schema: "
                  + comparisonResult.makeMessage()));
      jobDetails.setDeleteTableOnAbort(false);
    } else {
      jobDetails.setDeleteTableOnAbort(true);
      bqClient
          .createTable(
              jobDetails.getTableId(),
              jobDetails.getBigquerySchema(),
              CreateTableOptions.of(opts.getKmsKeyName(), Collections.emptyMap(), Optional.empty()))
          .getTableId();
    }
  }

  @Override
  public void configureInputJobProperties(TableDesc tableDesc, Map<String, String> jobProperties) {
    assertNoDeniedTableProperties(tableDesc);
    // Special case for HCatalog
    if (tableDesc.getJobProperties() != null
        && tableDesc.getJobProperties().containsKey(HCatConstants.HCAT_KEY_JOB_INFO)) {
      // Set the table properties in the Hadoop conf. Hive normally does this automatically, however
      // this doesn't get done when using HCatalog (e.g. with Pig), so we do it explicitly here.
      for (String property : tableDesc.getProperties().stringPropertyNames()) {
        conf.set(property, tableDesc.getProperties().getProperty(property));
      }
    }
  }

  @Deprecated
  @Override
  public void configureTableJobProperties(TableDesc tableDesc, Map<String, String> map) {
    // Do nothing
  }
}
