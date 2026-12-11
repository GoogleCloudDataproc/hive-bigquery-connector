# Release Notes

## Next

* Security fix: the connector no longer reads credential, impersonation, HCatalog, write-mode,
  staging, or internal options from table or SerDe properties. `CREATE TABLE` and
  `ALTER TABLE ... SET TBLPROPERTIES` reject them (including `bq.work.dir.*`, `bq.temp.gcs.path`,
  `bq.write.method`, `bq.write.at.least.once`, `fs.*`, `google.cloud.*`, `hadoop.security.*`,
  `mapreduce.job.credentials.*`, `mapreduce.lib.hcat*`, `hive.bq.connector.*`, `hive.io.filter.*`,
  `hive.security.*`, `hive.added.*`, and Hive/Hadoop plan, hook, committer, query-ID,
  work-directory, and serialization keys), and reads and writes of existing tables that have them
  fail until the properties are removed: with `ALTER TABLE ... UNSET TBLPROPERTIES` for table
  properties, or by dropping and recreating the table for `SERDEPROPERTIES`. Hive 1.x and 2.x don't
  allow `ALTER TABLE` on BigQuery tables, so with those versions remove the properties directly in
  the Hive metastore, or drop and recreate the table. Set these options in the cluster configuration
  instead. The connector's input and output formats also refuse to run for tables that don't use
  its storage handler, or when another table in the query injects covered settings (split into
  read and write scopes so view/materialization table properties keep working on BigQuery tables,
  including across multi-table MapReduce queries, while other tables cannot inject read or write
  settings). Hive 1.x and 2.x get weaker read checks than Hive 3.x, because they have no job
  secrets for storage handlers. See the "Security" section of the README for details and the full
  list of keys.
* Security fix: stop deserializing `mapreduce.lib.hcat.job.info` in `BigQueryInputFormat` on Hive
  2.x/3.x (extracting table metadata once in `configureInputJobProperties` through an allowlisted
  `ObjectInputStream`, and on Hive 1.x deferring allowlisted extraction behind the digest-protected
  `bq.connector.hcat.input` marker), ignore `mapreduce.lib.hcatoutput.info` on Hive writes, block
  Kryo deserialization via `hive.io.filter.*` (including cross-table MapReduce self-joins), remove
  `Utilities.getMapWork` plan deserialization in `BigQueryInputSplit`, prefer `hive.query.id` over
  `bq.connector.query.id`, validate table names and query IDs against path traversal, verify
  `StorageHandlerCheck` and HS2-resolved `writeMethod` on loaded `JobDetails`, and fix Hive 3
  HCatalog reads when `hive-site.xml` sets covered properties. Because HIVE-27115 makes
  `hive.io.file.readcolumn.names` unreliable across multi-table MapReduce map works, MapReduce jobs
  now select all columns of BigQuery tables (Tez, fetch tasks, and HCatalog still prune columns).
* Fix Kerberos MapReduce tasks reading BigQuery when `mapreduce.job.credentials.binary` differs
  from the task's `HADOOP_TOKEN_FILE_LOCATION`.
* Upgraded bundled dependencies, added shading verification, and updated Maven Central publishing URL to remediate CVEs.
* Added support for Dataproc 2.2.
* Added support for customer-managed encryption key (CMEK).
* Added support for Pig and HCatalog.
* Added support for Hive 1.x.x and Hive 2.x.x.
* Fixed case sensitivity bug with column names. This particularly affected pseudo columns like
  `_PARTITIONTIME` and `_PARTITIONDATE` in time-ingestion partitioned BigQuery tables.
* **Backward-incompatible change:** The type of the `_PARTITION_TIME` pseudo-column in
  time-ingestion partitioned tables was fixed from `timestamp` to `timestamp with local time zone`.
  Unfortunately, Hive doesn't allow change column types in external table definitions, so you must
  drop the external table and then recreate it.

## 2.0.3 - 2023-06-22

* GA release.

## 2.0.2-preview - 2023-06-08

* PR #85: Remove support for deprecated table properties bq.project and bq.dataset
* PR #83: Add BigQuery BigNumeric type into decimal support
* PR #82: Upgrade BigQuery-Connector-Common to 0.31.0. Add Impersonation support.
* PR #80: Fixed indirect write on not-null fields failure.

## 2.0.1-preview - 2023-05-17

* PR #69: Fixed dependency shading, reduced the distributable jar size

## 2.0.0-preview - 2023-04-12

* The first preview release.
