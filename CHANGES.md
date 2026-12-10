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
  `mapreduce.job.credentials.*`, or `hadoop.security.credential.provider.path`. Set the connector's
  work directory and GCS connector options in the cluster configuration instead.
* The connector no longer sets the GCS connector's `fs.gs.auth.*` properties on the HiveServer2
  session configuration, only on its own jobs' configurations, so other GCS tables queried in the
  same session keep their own credentials.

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
