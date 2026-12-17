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
import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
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
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.SortedSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;
import org.apache.hadoop.hive.ql.hooks.ExecuteWithHookContext;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.HiveStorageHandler;
import org.apache.hadoop.hive.ql.metadata.HiveStoragePredicateHandler;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeGenericFuncDesc;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.hive.ql.plan.TableScanDesc;
import org.apache.hadoop.hive.ql.security.authorization.DefaultHiveAuthorizationProvider;
import org.apache.hadoop.hive.ql.security.authorization.HiveAuthorizationProvider;
import org.apache.hadoop.hive.serde2.AbstractSerDe;
import org.apache.hadoop.hive.serde2.Deserializer;
import org.apache.hadoop.hive.serde2.objectinspector.StructObjectInspector;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.InputFormat;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.JobContext;
import org.apache.hadoop.mapred.OutputFormat;
import org.apache.hadoop.security.Credentials;
import org.apache.hive.hcatalog.common.HCatConstants;
import org.apache.hive.hcatalog.mapreduce.InputJobInfo;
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
    // Hive calls configureJobConf for both input and output tables in a job. Only
    // configureOutputJobProperties records DIGEST_KEY on tableDesc's job properties, so checking
    // for it ensures input tables never attach BigQueryOutputCommitter or register themselves in
    // bq.output.tables (even after an earlier write in the same session).
    boolean isBigQueryOutputTable =
        tableDesc != null
            && tableDesc.getJobProperties() != null
            && tableDesc.getJobProperties().containsKey(CredentialsDigest.DIGEST_KEY);
    if (!isBigQueryOutputTable) {
      return;
    }
    String engine = HiveConf.getVar(conf, HiveConf.ConfVars.HIVE_EXECUTION_ENGINE);
    if ("tez".equalsIgnoreCase(engine) && HiveUtils.enableCommitterInTez(conf)) {
      // This version of Hive enables tez committer HIVE-24629
      conf.set(HiveBigQueryConfig.HADOOP_COMMITTER_CLASS_KEY, NoOpCommitter.class.getName());
    } else if ("mr".equalsIgnoreCase(engine)) {
      jobConf.set(
          HiveBigQueryConfig.HADOOP_COMMITTER_CLASS_KEY, BigQueryOutputCommitter.class.getName());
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
   * Returns the error for a table that has denied properties. Hive versions that don't allow ALTER
   * TABLE on non-native tables (Hive 1.x and 2.x) override this so it doesn't suggest ALTER TABLE.
   */
  protected String getDeniedTablePropertiesMessage(String tableName, SortedSet<String> deniedKeys) {
    return TablePropertiesValidator.readWriteErrorMessage(tableName, deniedKeys);
  }

  /**
   * Fails the query if the table has properties that must only come from the cluster configuration.
   *
   * <p>Hive calls the configure*JobProperties methods at compile time on HiveServer2, before it
   * copies the table properties into the job configuration. On executors, a table property can't be
   * told apart from a cluster setting. Tables that name the connector's input or output format
   * directly, without the storage handler, skip this method: BigQueryInputFormat and
   * BigQueryOutputFormat refuse to run for them (see {@link StorageHandlerCheck}). HCatalog doesn't
   * copy the table properties into the job configuration, but it does copy the job properties,
   * which is why the storage handler is also recorded there.
   */
  protected void validateTableProperties(TableDesc tableDesc, boolean allowClearedFilter) {
    Properties tableProperties = tableDesc.getProperties();
    SortedSet<String> deniedKeys = TablePropertiesValidator.findDeniedKeys(tableProperties);
    if (allowClearedFilter
        && tableProperties != null
        && "".equals(tableProperties.getProperty(TableScanDesc.FILTER_EXPR_CONF_STR))) {
      // configureInputJobProperties sets FILTER_EXPR_CONF_STR="" on tableDesc.getProperties()
      // so Hive's copyTablePropertiesToConf wipes any value leaked by another table in a shared
      // MapReduce JobConf (e.g. a self-join where Hive skips pushFilters). Hive 3 calls
      // configureInputJobCredentials on the same TableDesc afterwards (and Hive may call
      // configureInputJobProperties more than once), so ignore that exact empty sentinel on reads.
      deniedKeys.remove(TableScanDesc.FILTER_EXPR_CONF_STR);
    }
    if (!deniedKeys.isEmpty()) {
      throw new IllegalArgumentException(
          getDeniedTablePropertiesMessage(tableDesc.getTableName(), deniedKeys));
    }
  }

  /**
   * Validates the table, then records the job secrets that BigQueryInputFormat requires on Hive 3
   * (see {@link StorageHandlerCheck#checkAndClaimSplitConf}). Called from Hive 3's
   * configureInputJobCredentials().
   */
  protected void validateTableAndRecordReadJobSecrets(
      TableDesc tableDesc, Map<String, String> jobSecrets) {
    validateTableProperties(tableDesc, /* allowClearedFilter= */ true);
    jobSecrets.putAll(StorageHandlerCheck.createReadJobSecrets(conf, tableDesc.getProperties()));
  }

  /**
   * HCatalog calls configureInputJobProperties() but not configureInputJobCredentials(), so on Hive
   * 3 the job secrets are added to its job configuration's credentials directly. Only HCatalog's
   * HCatUtil.getInputJobProperties() puts the HCatalog job info in the table descriptor's job
   * properties (table properties can't, and the key is a denied table property anyway), and it
   * configures the storage handler with the HCatalog job's own configuration.
   */
  private void recordReadJobSecretsForHCatalog(TableDesc tableDesc) {
    if (!StorageHandlerCheck.usesJobSecrets()
        || tableDesc.getJobProperties() == null
        || !tableDesc.getJobProperties().containsKey(HCatConstants.HCAT_KEY_JOB_INFO)) {
      return;
    }
    if (!(conf instanceof JobConf)) {
      throw new IllegalArgumentException(
          "Reading a BigQuery table through HCatalog on Hive 3 requires a JobConf (for example,"
              + " pass a MapReduce Job or JobConf to HCatInputFormat.setInput) so the connector"
              + " can record its read job secrets.");
    }
    JobConf jobConf = (JobConf) conf;
    Map<String, String> hiveConfOverrides =
        HiveCompat.getInstance().getHCatalogHiveConfOverrides(jobConf);
    Credentials credentials = jobConf.getCredentials();
    Map<String, String> secrets =
        StorageHandlerCheck.createReadJobSecrets(
            jobConf, tableDesc.getProperties(), hiveConfOverrides);
    if (!secrets.containsKey(CredentialsDigest.SPLIT_DIGEST_KEY)) {
      // Clear any stale split digest left in shared Credentials when no hive-site overrides apply.
      credentials.removeSecretKey(new Text(CredentialsDigest.SPLIT_DIGEST_KEY));
    }
    for (Map.Entry<String, String> secret : secrets.entrySet()) {
      credentials.addSecretKey(
          new Text(secret.getKey()), secret.getValue().getBytes(StandardCharsets.UTF_8));
    }
  }

  @Override
  public void configureOutputJobProperties(TableDesc tableDesc, Map<String, String> jobProperties) {
    validateTableProperties(tableDesc, /* allowClearedFilter= */ false);
    Properties tableProperties = tableDesc.getProperties();
    if (jobProperties != null) {
      jobProperties.put(
          hive_metastoreConstants.META_TABLE_STORAGE, StorageHandlerCheck.STORAGE_HANDLER_CLASS);
      // conf is the session's configuration, before Hive adds any table's properties to it. Hive
      // applies job properties after table properties, so another table in the query can't
      // override this. See CredentialsDigest.
      jobProperties.put(
          CredentialsDigest.DIGEST_KEY,
          CredentialsDigest.compute(conf, CredentialsDigest.Scope.WRITE));
    }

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
    validateTableProperties(tableDesc, /* allowClearedFilter= */ true);
    Properties tableProperties = tableDesc.getProperties();
    boolean isHCatalogInput =
        tableDesc.getJobProperties() != null
            && tableDesc.getJobProperties().containsKey(HCatConstants.HCAT_KEY_JOB_INFO);
    boolean canDeserializeInConfigure =
        HiveCompat.getInstance().canDeserializeInputJobInfoInConfigure();
    Configuration digestConf = conf;
    if (!canDeserializeInConfigure) {
      String hcatMarker = isHCatalogInput ? "true" : "false";
      digestConf = new Configuration(conf);
      digestConf.set(CredentialsDigest.HCAT_INPUT_MARKER_KEY, hcatMarker);
      if (jobProperties != null) {
        jobProperties.put(CredentialsDigest.HCAT_INPUT_MARKER_KEY, hcatMarker);
      }
    }
    if (jobProperties != null) {
      CredentialsDigest.pinReadTableProperties(tableProperties, jobProperties);
      jobProperties.put(
          hive_metastoreConstants.META_TABLE_STORAGE, StorageHandlerCheck.STORAGE_HANDLER_CLASS);
      jobProperties.put(
          CredentialsDigest.READ_DIGEST_KEY,
          CredentialsDigest.compute(digestConf, tableProperties, CredentialsDigest.Scope.READ));
      if (!StorageHandlerCheck.usesJobSecrets()) {
        // On Hive 1 and 2 (no job secrets), store the pre-overlay read session snapshot in
        // jobProperties so MR split computation can restore newjob after this table's splits.
        // On Hive 3 this snapshot is stored in jobSecrets instead.
        jobProperties.put(
            CredentialsDigest.READ_SESSION_VALUES_KEY,
            CredentialsDigest.encodeReadSessionValues(conf));
      }
    }
    // Special case for HCatalog: HCatalog puts InputJobInfo in tableDesc.getJobProperties()
    // in-process (table properties can't populate TableDesc.jobProperties, and the key is a denied
    // table property anyway). On Hive 2+, extract the needed table properties and schema/location
    // properties into jobProperties once here so BigQueryInputFormat never has to deserialize
    // mapreduce.lib.hcat.job.info from the job configuration at split or task time. On Hive 1.2.1,
    // HCatalog hasn't populated InputJobInfo.partitions yet (deserializing would NPE), so we copy
    // table properties here and defer InputJobInfo extraction to BigQueryInputFormat behind the
    // signed bq.connector.hcat.input marker.
    if (isHCatalogInput) {
      if (jobProperties != null) {
        if (tableProperties != null) {
          for (String property : tableProperties.stringPropertyNames()) {
            String trimmedProperty = property.trim();
            if (!trimmedProperty.equals(hive_metastoreConstants.META_TABLE_STORAGE)
                && !trimmedProperty.equals(CredentialsDigest.DIGEST_KEY)
                && !trimmedProperty.equals(CredentialsDigest.READ_DIGEST_KEY)
                && !trimmedProperty.equals(CredentialsDigest.SPLIT_CLAIM_KEY)
                && !trimmedProperty.equals(CredentialsDigest.SPLIT_DIGEST_KEY)
                && !trimmedProperty.equals(CredentialsDigest.HCAT_INPUT_MARKER_KEY)
                && !trimmedProperty.equals(CredentialsDigest.READ_SESSION_VALUES_KEY)
                && !trimmedProperty.equals(TableScanDesc.FILTER_EXPR_CONF_STR)) {
              jobProperties.put(property, tableProperties.getProperty(property));
            }
          }
        }
        if (canDeserializeInConfigure) {
          String serializedInputJobInfo =
              tableDesc.getJobProperties().get(HCatConstants.HCAT_KEY_JOB_INFO);
          InputJobInfo inputJobInfo =
              HCatalogUtils.deserializeHCatalogInputJobInfo(serializedInputJobInfo);
          if (inputJobInfo != null && inputJobInfo.getTableInfo() != null) {
            HCatalogUtils.putTableInfoJobProperties(jobProperties, inputJobInfo.getTableInfo());
          }
        }
      }
      recordReadJobSecretsForHCatalog(tableDesc);
    }
    if (tableProperties != null) {
      // Clear any serialized filter left in a shared MR/Tez JobConf by another table when
      // HiveInputFormat skips pushFilters (for example, on a self-join where aliases.size() > 1).
      // HiveInputFormat.addSplitsForGroup copies tableDesc.getProperties() unconditionally before
      // pushFilters, whereas FetchOperator copies it fill-only after pushFilters, so legitimate
      // WHERE filters are preserved on both paths.
      tableProperties.setProperty(TableScanDesc.FILTER_EXPR_CONF_STR, "");
    }
  }

  @Deprecated
  @Override
  public void configureTableJobProperties(TableDesc tableDesc, Map<String, String> map) {
    // Do nothing
  }
}
