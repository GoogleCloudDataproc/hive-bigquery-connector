# Release Notes

## Next

* Escape string and binary literals in pushed-down BigQuery predicates (backport of PR #133).
* Upgrade bundled dependencies, shading verification, and Maven Central publishing URL to remediate CVEs.
* Support Dataproc 2.2 (GCS connector 3.x).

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
