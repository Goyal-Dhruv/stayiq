from pyspark import pipelines as dp     # older docs show "import dlt"; same idea
from pyspark.sql import functions as F

ROOT = "/Volumes/stayiq/raw/landing"
TABLES = ["users", "hosts", "properties", "destinations", "bookings",
          "booking_updates", "payments", "reviews", "clickstream",
          "customer_support_logs"]

def make_bronze(t):
    @dp.table(name=f"stayiq.bronze.{t}", comment=f"Raw {t} exactly as landed")
    def _bronze():
        return (spark.readStream.format("cloudFiles")        # Auto Loader
                .option("cloudFiles.format", "json")
                .option("cloudFiles.inferColumnTypes", "true")
                .load(f"{ROOT}/{t}/")
                .select("*",
                        F.col("_metadata.file_path").alias("_source_file"),
                        F.current_timestamp().alias("_ingested_at")))

for t in TABLES:
    make_bronze(t)