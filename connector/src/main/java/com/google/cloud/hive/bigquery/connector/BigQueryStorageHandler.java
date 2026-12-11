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

import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryClientModule;
import com.google.cloud.bigquery.connector.common.BigQueryUtil;
import com.google.cloud.hive.bigquery.connector.config.CredentialsDigest;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConfig;
import com.google.cloud.hive.bigquery.connector.config.HiveBigQueryConnectorModule;
import com.google.cloud.hive.bigquery.connector.config.TablePropertiesValidator;
import com.google.cloud.hive.bigquery.connector.input.BigQueryInputFormat;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputCommitter;
import com.google.cloud.hive.bigquery.connector.output.BigQueryOutputFormat;
import com.google.cloud.hive.bigquery.connector.utils.JobUtils;
import com.google.cloud.hive.bigquery.connector.utils.bq.BigQueryUtils;
import com.google.cloud.hive.bigquery.connector.utils.hive.HiveUtils;
import com.google.inject.Guice;
import com.google.inject.Injector;
import java.io.IOException;
import java.util.Map;
import java.util.Properties;
import java.util.SortedSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaHook;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.HiveStorageHandler;
import org.apache.hadoop.hive.ql.metadata.HiveStoragePredicateHandler;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeGenericFuncDesc;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.hive.ql.plan.TableScanDesc;
import org.apache.hadoop.hive.ql.security.authorization.DefaultHiveAuthorizationProvider;
import org.apache.hadoop.hive.ql.security.authorization.HiveAuthorizationProvider;
import org.apache.hadoop.hive.ql.stats.Partish;
import org.apache.hadoop.hive.serde2.AbstractSerDe;
import org.apache.hadoop.hive.serde2.Deserializer;
import org.apache.hadoop.mapred.InputFormat;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.JobContext;
import org.apache.hadoop.mapred.OutputFormat;

/** Main entrypoint for Hive/BigQuery interactions. */
@SuppressWarnings({"rawtypes", "deprecated"})
public class BigQueryStorageHandler implements HiveStoragePredicateHandler, HiveStorageHandler {

  Configuration conf;

  /** Configure the GCS connector to use the Hive connector's credentials. */
  public static void setGCSAccessTokenProvider(Configuration conf) {
    conf.set("fs.gs.auth.type", "ACCESS_TOKEN_PROVIDER");
    conf.set(
        "fs.gs.auth.access.token.provider",
        "com.google.cloud.hive.bigquery.connector.GCSConnectorAccessTokenProvider");
    conf.set(
        "fs.gs.auth.access.token.provider.impl",
        "com.google.cloud.hive.bigquery.connector.GCSConnectorAccessTokenProvider");
  }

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
  public HiveMetaHook getMetaHook() {
    return new BigQueryMetaHook(conf);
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
    // Don't set GCS connector auth settings here or on shared job configurations: this is often
    // HiveServer2's session configuration, so other tables (including plain GCS tables) would
    // inherit the connector's GCS access token provider. StorageHandlerCheck.trustedGcsConf sets
    // them on isolated Configuration copies for the connector's own GCS writers and committers.
    this.conf = configuration;
  }

  @Override
  public Configuration getConf() {
    return conf;
  }

  @Override
  public void configureJobConf(TableDesc tableDesc, JobConf jobConf) {
    // Hive calls configureJobConf for both input PartitionDescs and output FileSinkOperators.
    // Only BigQuery output tables (marked at compile time by configureOutputJobProperties) should
    // attach the BigQuery committer and register in bq.output.tables.
    boolean isBigQueryOutputTable =
        tableDesc != null
            && tableDesc.getJobProperties() != null
            && tableDesc.getJobProperties().containsKey(CredentialsDigest.DIGEST_KEY);
    if (!isBigQueryOutputTable) {
      return;
    }
    String engine =
        HiveConf.getVar(conf != null ? conf : jobConf, HiveConf.ConfVars.HIVE_EXECUTION_ENGINE)
            .toLowerCase();
    if (engine.equals("mr")) {
      // Only set the OutputCommitter class on MR jobs that actually write to BigQuery. Otherwise
      // MapReduce would invoke OutputCommitter.commitJob() on read-only jobs (such as SELECT
      // COUNT(*)) or jobs that read BigQuery and write to a non-BigQuery table.
      jobConf.set(
          HiveBigQueryConfig.HADOOP_COMMITTER_CLASS_KEY, BigQueryOutputCommitter.class.getName());
    } else if ((conf != null && HiveUtils.enableCommitterInTez(conf))
        || HiveUtils.enableCommitterInTez(jobConf)) {
      // This version of Hive enables Tez committer (HIVE-24629)
      jobConf.set(
          HiveBigQueryConfig.HADOOP_COMMITTER_CLASS_KEY, BigQueryNoJobCommitter.class.getName());
    }
    String hmsDbTableName = tableDesc.getProperties().getProperty("name");
    String tables = jobConf.get(HiveBigQueryConfig.OUTPUT_TABLES_KEY);
    tables =
        tables == null
            ? hmsDbTableName
            : tables + HiveBigQueryConfig.TABLE_NAME_SEPARATOR + hmsDbTableName;
    jobConf.set(HiveBigQueryConfig.OUTPUT_TABLES_KEY, tables);
  }

  /**
   * Committer with no-op job commit. Set this for Tez so it uses BigQueryMetaHook's
   * commitInsertTable to commit per table. For task commit/abort and job abort still use
   * BigQueryOutputCommitter.
   */
  static class BigQueryNoJobCommitter extends BigQueryOutputCommitter {
    @Override
    public void commitJob(JobContext jobContext) throws IOException {
      // do nothing
    }
  }

  /**
   * Fails the query if the table or SerDe properties contain credential, impersonation, or
   * connector-internal keys. Hive calls the configure*JobProperties methods on HiveServer2 at
   * compile time, before any split or task is created and before Hive copies the table properties
   * into the job configuration, where they can no longer be told apart from cluster settings.
   */
  private static void validateTableProperties(TableDesc tableDesc, boolean allowClearedFilter) {
    Properties tableProperties = tableDesc.getProperties();
    SortedSet<String> deniedKeys = TablePropertiesValidator.findDeniedKeys(tableProperties);
    if (allowClearedFilter
        && tableProperties != null
        && tableDesc.getJobSecrets() != null
        && "true".equals(tableDesc.getJobSecrets().get(CredentialsDigest.SPLIT_CLAIM_KEY))
        && "".equals(tableProperties.getProperty(TableScanDesc.FILTER_EXPR_CONF_STR))) {
      // A previous compile-time call on this same TableDesc cleared the filter key below.
      deniedKeys.remove(TableScanDesc.FILTER_EXPR_CONF_STR);
    }
    if (!deniedKeys.isEmpty()) {
      String tableName = tableProperties.getProperty("name", tableDesc.getTableName());
      throw new IllegalArgumentException(
          TablePropertiesValidator.readWriteErrorMessage(tableName, deniedKeys));
    }
  }

  @Override
  public void configureOutputJobProperties(TableDesc tableDesc, Map<String, String> jobProperties) {
    validateTableProperties(tableDesc, /* allowClearedFilter= */ false);
    // Hive applies the output table's job properties after its table properties, and other tables
    // in the query can only fill in missing keys, so they can't override this. See
    // CredentialsDigest.
    Properties tableProperties = tableDesc.getProperties();
    jobProperties.put(
        CredentialsDigest.DIGEST_KEY,
        CredentialsDigest.compute(conf, CredentialsDigest.Scope.CREDENTIALS));

    JobDetails jobDetails = new JobDetails();
    jobDetails.setTableProperties(tableProperties);
    jobDetails.setTableId(
        BigQueryUtil.parseTableId(tableProperties.getProperty(HiveBigQueryConfig.TABLE_KEY)));
    jobDetails.setWriteMethod(HiveBigQueryConfig.getWriteMethod(conf, tableProperties));
    Path jobDetailsFilePath =
        JobUtils.getJobDetailsFilePath(conf, tableProperties.getProperty("name"));
    JobDetails.writeJobDetailsFile(conf, jobDetailsFilePath, jobDetails);
  }

  @Override
  public void configureInputJobProperties(TableDesc tableDesc, Map<String, String> jobProperties) {
    validateTableProperties(tableDesc, /* allowClearedFilter= */ true);
    Properties tableProperties = tableDesc.getProperties();
    if (tableProperties != null) {
      CredentialsDigest.pinReadTableProperties(tableProperties, jobProperties);
      // Clear any serialized filter left in a shared MR/Tez JobConf by another table when
      // HiveInputFormat skips pushFilters (for example, on a self-join where aliases.size() > 1).
      // HiveInputFormat.addSplitsForGroup copies tableDesc.getProperties() unconditionally before
      // pushFilters, whereas FetchOperator copies it fill-only after pushFilters, so legitimate
      // WHERE filters are preserved on both paths.
      tableProperties.setProperty(TableScanDesc.FILTER_EXPR_CONF_STR, "");
    }
  }

  /**
   * Records the proof that this storage handler was called for the table, and the digest of the
   * read settings, as job secrets. Hive copies them into the job's credentials, which table
   * properties can't set, so the input format can tell them apart from table properties. See
   * StorageHandlerCheck and CredentialsDigest.
   */
  @Override
  public void configureInputJobCredentials(TableDesc tableDesc, Map<String, String> secrets) {
    Properties tableProperties = tableDesc == null ? null : tableDesc.getProperties();
    secrets.put(CredentialsDigest.SPLIT_CLAIM_KEY, "true");
    secrets.put(
        CredentialsDigest.READ_DIGEST_KEY,
        CredentialsDigest.compute(conf, tableProperties, CredentialsDigest.Scope.READ));
    secrets.put(
        CredentialsDigest.READ_SESSION_VALUES_KEY, CredentialsDigest.encodeReadSessionValues(conf));
  }

  @Override
  public void configureTableJobProperties(TableDesc tableDesc, Map<String, String> map) {
    // Deprecated
  }

  /*
  The following API may not be available in Hive-3, check running Hive if they are available.
  */
  // @Override
  public boolean canProvideBasicStatistics() {
    return true;
  }

  // @Override
  public Map<String, String> getBasicStatistics(Partish partish) {
    org.apache.hadoop.hive.ql.metadata.Table hmsTable = partish.getTable();
    Injector injector =
        Guice.createInjector(
            new BigQueryClientModule(),
            new HiveBigQueryConnectorModule(conf, hmsTable.getParameters()));
    BigQueryClient bqClient = injector.getInstance(BigQueryClient.class);
    HiveBigQueryConfig config = injector.getInstance(HiveBigQueryConfig.class);
    return BigQueryUtils.getBasicStatistics(bqClient, config.getTableId());
  }
}
