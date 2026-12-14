#!/usr/bin/env python3
import requests
import os
from pyspark.sql import SparkSession

POLARIS_PRINCIPAL = "dev"  # "dev" or "analyst"
POLARIS_CREDENTIAL = os.environ[f"POLARIS_{POLARIS_PRINCIPAL.upper()}_CREDENTIAL"]

BUCKET = os.environ["LAB_BUCKET_NAME"]
POLARIS_URI = os.environ["POLARIS_URI"]
POLARIS_CATALOG = os.environ["POLARIS_CATALOG"]
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"

spark = (
    SparkSession.builder
    .appName("lab-polaris")
    .master("local[*]")
    # S3 access, identical to the Spark lab
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config(
        "spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_REGION"),
    )
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    # Hadoop catalog of the Spark lab
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    # Polaris catalog, REST API, principal chosen by POLARIS_PRINCIPAL
    .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.polaris.type", "rest")
    .config("spark.sql.catalog.polaris.uri", f"{POLARIS_URI}/api/catalog")
    .config("spark.sql.catalog.polaris.warehouse", POLARIS_CATALOG)
    .config("spark.sql.catalog.polaris.credential", POLARIS_CREDENTIAL)
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    # No credential vending on Ceph RGW: files are read with the S3A keys above
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
print("Polaris principal:", POLARIS_PRINCIPAL)
spark

print(spark.sparkContext.getConf().get("spark.hadoop.fs.s3.impl", None))

spark.sql("SHOW NAMESPACES IN lab").show()
spark.sql("SHOW NAMESPACES IN polaris").show()


def switch_principal(name, credential):
    global spark, POLARIS_PRINCIPAL
    conf = spark.sparkContext.getConf()
    spark.stop()
    conf.set("spark.sql.catalog.polaris.credential", credential)
    POLARIS_PRINCIPAL = name
    spark = SparkSession.builder.config(conf=conf).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    print("Polaris principal:", POLARIS_PRINCIPAL)


def check_denied(statement, error):
    assert "Forbidden" in str(error), str(error)[:500]
    print("Denied by Polaris:", statement)


def snapshot_ids(table):
    return {row.snapshot_id for row in spark.sql(f"SELECT snapshot_id FROM {table}.snapshots").collect()}


spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.silver")

silver_tables = [row.tableName for row in spark.sql("SHOW TABLES IN polaris.silver").collect()]
if "orders" not in silver_tables:
    spark.sql(f"""
        CALL polaris.system.register_table(
          table => 'silver.orders',
          metadata_file => 's3a://{BUCKET}/warehouse/silver/orders/metadata/v1.metadata.json'
        )
    """).show()

spark.sql("SELECT count(*) AS orders FROM polaris.silver.orders").show()

spark.sql("SHOW TABLES IN polaris.silver").show()
spark.sql("SELECT snapshot_id, operation, committed_at FROM polaris.silver.orders.snapshots").show(truncate=False)

stg_users = spark.table("lab.silver.users")
stg_users.writeTo("polaris.silver.users").createOrReplace()

spark.sql("SELECT count(*) AS users FROM polaris.silver.users").show()

spark.sql("ALTER TABLE polaris.silver.users ADD COLUMN country STRING")
spark.sql("DESCRIBE polaris.silver.users").show()

switch_principal("analyst", os.environ["POLARIS_ANALYST_CREDENTIAL"])

spark.sql("SHOW TABLES IN polaris.silver").show()
spark.sql("SELECT product, count(*) FROM polaris.silver.orders GROUP BY product").show()

orders_snapshots = snapshot_ids("polaris.silver.orders")
try:
    spark.sql("INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1")
except Exception as error:
    check_denied("INSERT", error)
else:
    raise AssertionError("INSERT allowed for analyst")
try:
    spark.sql("ALTER TABLE polaris.silver.users ADD COLUMN phone STRING")
except Exception as error:
    check_denied("ALTER", error)
else:
    raise AssertionError("ALTER allowed for analyst")
assert snapshot_ids("polaris.silver.orders") == orders_snapshots
print("Snapshots of silver.orders after the denied INSERT:", len(orders_snapshots))

switch_principal("dev", os.environ["POLARIS_DEV_CREDENTIAL"])

spark.sql("ALTER TABLE polaris.silver.users DROP COLUMN country")
spark.sql("DESCRIBE polaris.silver.users").show()
spark.sql("SELECT snapshot_id, operation, committed_at FROM polaris.silver.users.snapshots").show(truncate=False)
spark.sql("SELECT timestamp, file FROM polaris.silver.users.metadata_log_entries ORDER BY timestamp").show(truncate=False)

API = f"{POLARIS_URI}/api/management/v1"
token = requests.post(
    f"{POLARIS_URI}/api/catalog/v1/oauth/tokens",
    data={
        "grant_type": "client_credentials",
        "client_id": "root",
        "client_secret": os.environ.get("POLARIS_ROOT_SECRET", "s3cr3t"),
        "scope": "PRINCIPAL_ROLE:ALL",
    },
).json()["access_token"]
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def management(method, path, body=None):
    response = requests.request(method, f"{API}{path}", headers=headers, json=body)
    if response.status_code != 409:
        response.raise_for_status()
    return response


management("POST", f"/catalogs/{POLARIS_CATALOG}/catalog-roles", {"catalogRole": {"name": "silver_reader", "properties": {}}})
for privilege in ("NAMESPACE_READ_PROPERTIES", "TABLE_LIST", "TABLE_READ_PROPERTIES", "TABLE_READ_DATA"):
    management(
        "PUT",
        f"/catalogs/{POLARIS_CATALOG}/catalog-roles/silver_reader/grants",
        {"grant": {"type": "namespace", "namespace": ["silver"], "privilege": privilege}},
    )
management("POST", "/principal-roles", {"principalRole": {"name": "silver_reader_role", "properties": {}}})
management("PUT", f"/principal-roles/silver_reader_role/catalog-roles/{POLARIS_CATALOG}", {"catalogRole": {"name": "silver_reader"}})
response = management("POST", "/principals", {"principal": {"name": "silver_test", "properties": {}}, "credentialRotationRequired": False})
if response.status_code == 409:
    response = management("POST", "/principals/silver_test/reset")
credentials = response.json()["credentials"]
management("PUT", "/principals/silver_test/principal-roles", {"principalRole": {"name": "silver_reader_role"}})
print(management("GET", f"/catalogs/{POLARIS_CATALOG}/catalog-roles/silver_reader/grants").json())

spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.gold")
spark.sql("CREATE TABLE IF NOT EXISTS polaris.gold.test_access (id INT) USING iceberg")
spark.sql("INSERT INTO polaris.gold.test_access VALUES (1)")

switch_principal("silver_test", f"{credentials['clientId']}:{credentials['clientSecret']}")

spark.sql("SHOW TABLES IN polaris.silver").show()
spark.sql("SELECT count(*) AS orders FROM polaris.silver.orders").show()
for statement in (
    "SHOW NAMESPACES IN polaris",
    "SELECT * FROM polaris.gold.test_access",
    "INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1",
):
    try:
        spark.sql(statement).collect()
    except Exception as error:
        check_denied(statement, error)
    else:
        raise AssertionError(f"Allowed for silver_test: {statement}")

switch_principal("dev", os.environ["POLARIS_DEV_CREDENTIAL"])

spark.sql("DROP TABLE IF EXISTS polaris.gold.test_access")
spark.sql("DROP TABLE IF EXISTS polaris.silver.users")
spark.sql("DROP NAMESPACE IF EXISTS polaris.gold")

spark.sql(f"""
    CALL polaris.system.register_table(
      table => 'silver.users',
      metadata_file => 's3a://{BUCKET}/warehouse/silver/users/metadata/v1.metadata.json'
    )
""").show()
spark.sql("SHOW TABLES IN polaris.silver").show()

spark.stop()
exit()
