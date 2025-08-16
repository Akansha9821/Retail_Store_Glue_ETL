import sys
from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from awsglue.context import GlueContext
from pyspark.context import SparkContext

# Args: output path + catalog db
args = getResolvedOptions(sys.argv, ["OUTPUT_S3_PATH", "CATALOG_DB"])
OUTPUT_S3_PATH = args["OUTPUT_S3_PATH"]
CATALOG_DB = args["CATALOG_DB"]

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# --- Read tables from Glue Data Catalog (which read from RDS) ---
customers = glueContext.create_dynamic_frame.from_catalog(
    database=CATALOG_DB, table_name="customers"
).toDF()

products = glueContext.create_dynamic_frame.from_catalog(
    database=CATALOG_DB, table_name="products"
).toDF()

sales = glueContext.create_dynamic_frame.from_catalog(
    database=CATALOG_DB, table_name="sales"
).toDF()

# Normalize column names just in case crawler applied case transforms
def normalize_cols(df):
    for c in df.columns:
        df = df.withColumnRenamed(c, c.strip().replace(" ", ""))
    return df

customers = normalize_cols(customers)
products = normalize_cols(products)
sales = normalize_cols(sales)

# Redact PII from customers
pii_cols = [c for c in ["FirstName", "LastName", "Email"] if c in customers.columns]
customers_redacted = customers.drop(*pii_cols) if pii_cols else customers

# Derive region code: prefer ZipCode if it exists; else use City
if "ZipCode" in customers_redacted.columns:
    customers_redacted = customers_redacted.withColumn("RegionCode", F.col("ZipCode"))
elif "City" in customers_redacted.columns:
    customers_redacted = customers_redacted.withColumn("RegionCode", F.col("City"))
else:
    customers_redacted = customers_redacted.withColumn("RegionCode", F.lit("UNKNOWN"))

# Basic sanity casting for numeric/date fields (in case crawler inferred strings)
if "Price" in products.columns:
    products = products.withColumn("Price", F.col("Price").cast("double"))

for colname in ["Quantity", "TotalAmount"]:
    if colname in sales.columns:
        sales = sales.withColumn(colname, F.col(colname).cast("double"))

if "SaleDate" in sales.columns:
    # Handle both date and string
    sales = sales.withColumn("SaleDate", F.to_date(F.col("SaleDate").cast("string")))

# Join: sales -> products (ProductID), sales -> customers (CustomerID)
joined = (sales.alias("s")
          .join(products.alias("p"), F.col("s.ProductID") == F.col("p.ProductID"), "left")
          .join(customers_redacted.alias("c"), F.col("s.CustomerID") == F.col("c.CustomerID"), "left"))

# Aggregate: performance by RegionCode x Category, basic metrics
agg = (joined
       .groupBy("RegionCode", "Category")
       .agg(
           F.count("*").alias("OrderCount"),
           F.sum(F.col("Quantity")).alias("TotalQuantity"),
           F.sum(F.col("TotalAmount")).alias("TotalSalesAmount"),
           F.avg(F.col("TotalAmount")).alias("AvgOrderValue")
       )
       .orderBy("RegionCode", "Category"))

# Optional marketing filter: focus on categories needing awareness (e.g., Electronics, Sports)
# Remove/adjust filter as needed
filtered = agg  # e.g., .where(F.col("Category").isin("Electronics", "Sports"))

# Write curated output to S3 (Parquet), partition by RegionCode and Category
# and update Glue Catalog (new table: sales_performance_by_region)
sink = glueContext.getSink(
    path=OUTPUT_S3_PATH,
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=["RegionCode", "Category"],
    enableUpdateCatalog=True
)
sink.setFormat("glueparquet")
sink.setCatalogInfo(catalogDatabase=CATALOG_DB, catalogTableName="sales_performance_by_region")
sink.writeFrame(glueContext.create_dynamic_frame.fromDF(filtered, glueContext, "filtered"))

print("Wrote curated dataset and updated Glue Catalog table 'sales_performance_by_region'.")
