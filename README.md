## SparkSession with the Polaris catalog

**Which component answered each of the two `SHOW NAMESPACES` commands? How can you tell?**

Spark answers `SHOW NAMESPACES IN lab` by listing the directories of the Hadoop catalog in the bucket. Polaris answers `SHOW NAMESPACES IN polaris` through its REST API. If the Polaris service is stopped, only the second command fails.

## Register the Silver table in Polaris

**What did `register_table` write, in Polaris and in the,bucket?**

Polaris stores a pointer from `silver.orders` to `v1.metadata.json` in its PostgreSQL database. Nothing is written in the bucket: the number of objects under `warehouse/silver/orders/` does not change.

**Why is it dangerous to keep writing to this table through the `lab` catalog once it is registered in `polaris`?**

Each catalog keeps its own pointer to the current metadata file. A commit through `lab` writes `v2.metadata.json`, but Polaris still points to `v1`. Readers through Polaris miss the change, and the next commit through Polaris starts again from `v1`.

## Create tables as `dev`

**Where did Polaris store the files for `silver.users`, and why?**

Under `s3://<bucket>/warehouse/silver/users/`. Polaris builds the location from the `default-base-location` of the catalog, then the namespace and the table name. Its metadata files are named `00000-<uuid>.metadata.json`.

**What is the difference between "registered" and "created through Polaris" for the data files?**

A registered table keeps the files written by Spark through the Hadoop catalog: Polaris only adopts its metadata file. A table created through Polaris is written from the start at a location chosen by Polaris. In both cases the files stay in the student's bucket.

## Schema change as `dev`

**Which metadata file records the change? Is it the same file that `register_table` pointed to?**

`00001-<uuid>.metadata.json`, with schema 1 and the `country` column. It belongs to `silver.users`, not to `silver.orders`. Its current snapshot is the same as in `00000`: no data file is written.

**Which privilege does Polaris check for this statement?**

`TABLE_WRITE_PROPERTIES`, for the `ADD_TABLE_SCHEMA` operation. `dev` has it through `CATALOG_MANAGE_METADATA`, granted to `catalog_contributor`.

## Read as the analyst

**Which privilege is missing for the `INSERT`? Which privileges does `catalog_reader` provide?**

`TABLE_WRITE_DATA` is missing. `catalog_reader` provides `TABLE_READ_DATA`, `TABLE_READ_PROPERTIES` and `CATALOG_READ_PROPERTIES`.

**Did the failed `INSERT` create a snapshot?**

No. Polaris refuses the commit, so the list of snapshots of `silver.orders` is unchanged. The data file written by Spark before the commit stays in the bucket as an orphan file.

## What Polaris cannot enforce

Polaris only controls the requests that go through the catalog. There is no credential vending on this storage, so a user with the S3 keys can read or overwrite the Parquet files directly.

## Exercises

### 1. Remove the `country` column

`DROP COLUMN` writes a new metadata file where schema 0 is current again. No snapshot is added. It is a metadata operation: Iceberg tracks columns by id, so the Parquet files are not rewritten and readers ignore the removed column.

### 2. `silver_reader` role

The `silver_reader` catalog role receives `NAMESPACE_READ_PROPERTIES`, `TABLE_LIST`, `TABLE_READ_PROPERTIES` and `TABLE_READ_DATA` on the `silver` namespace only. It is granted to the `silver_reader_role` principal role, assigned to a new principal `silver_test`. As `silver_test`, listing and reading `silver` work, while `SHOW NAMESPACES`, reading `gold.test_access` and writing to `silver.orders` are denied with `Forbidden`. Privileges granted on a namespace apply to every table in it.

## Cleanup

`silver.users` created through Polaris is dropped, then the Spark version is registered again from `v1.metadata.json`, because the Trino lab reads both silver tables through Polaris.
