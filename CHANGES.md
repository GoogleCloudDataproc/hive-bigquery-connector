# Release Notes

## Next

* Escape string and binary literals in pushed-down BigQuery predicates (backport of PR #133).
* Upgrade bundled dependencies, shading verification, and Maven Central publishing URL to remediate CVEs.
* Support Dataproc 2.2 (GCS connector 3.x).
* Security fix: the connector no longer reads credential, impersonation, or internal options from
  table or SerDe properties. `CREATE TABLE` and `ALTER TABLE ... SET TBLPROPERTIES` reject them, and
  reads and writes of existing tables that have them fail until the properties are removed: with
  `ALTER TABLE ... UNSET TBLPROPERTIES` for table properties, or by dropping and recreating the table
  for `SERDEPROPERTIES`. Set these options in the cluster configuration instead. See the "Security"
  section of the README for the full list of keys.
* Table and SerDe properties can no longer set `bq.work.dir.*`, `fs.*`, `google.cloud.*`,
  `hadoop.security.*`, `mapreduce.job.credentials.*`, `hive.io.filter.*`, `hive.security.*`,
  `hive.added.*`, or Hive/Hadoop plan, hook, committer, serialization, and work-directory path keys.
  Set the connector's work directory and GCS connector options in the cluster configuration instead.
* Security fix: block Kryo deserialization via `hive.io.filter.*` table properties (including
  cross-table self-join filter smuggling) and remove `Utilities.getMapWork` plan deserialization in
  `BigQueryInputSplit`. Because HIVE-27115 makes `hive.io.file.readcolumn.names` unreliable across
  multi-table MapReduce map works, MapReduce jobs now select all columns of the BigQuery table
  (fetch tasks and Tez still prune columns).
* Security fix: extend the compile-time configuration digest to cover `hive.bq.connector.*` and
  view materialization keys on reads (while still allowing those keys on the BigQuery table being
  read), persist the HiveServer2-resolved write method in `JobDetails` so writers and committers
  ignore write-mode/staging keys from other tables, validate query IDs, table names, and
  work-directory paths against path traversal, and check `StorageHandlerCheck` everywhere
  `JobDetails` is loaded.
* The connector no longer sets the GCS connector's `fs.gs.auth.*` properties on the HiveServer2
  session or shared job configurations, and no longer attaches `BigQueryOutputCommitter` to jobs
  that do not write to BigQuery. Instead, the connector configures `GCSConnectorAccessTokenProvider`
  only on isolated, uncached GCS `FileSystem` configurations authenticated with a per-JVM token, so
  other tables queried in the same session or job keep their own credentials and committers
  (including Kerberos MapReduce tasks that read BigQuery and write to GCS).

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
