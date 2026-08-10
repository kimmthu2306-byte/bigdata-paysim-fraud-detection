from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("PaySim_CSV_to_Parquet") \
    .master("local[*]") \
    .getOrCreate()

raw_path = "hdfs://localhost:9000/data_lake/raw/paysim/PS_20174392719_1491204439457_log.csv"

df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(raw_path)

df.printSchema()
print("So dong:", df.count())

df_clean = df.select(
    col("step").cast("int"),
    col("type").cast("string"),
    col("amount").cast("double"),
    col("nameOrig").cast("string"),
    col("oldbalanceOrg").cast("double"),
    col("newbalanceOrig").cast("double"),
    col("nameDest").cast("string"),
    col("oldbalanceDest").cast("double"),
    col("newbalanceDest").cast("double"),
    col("isFraud").cast("int"),
    col("isFlaggedFraud").cast("int")
)

processed_path = "hdfs://localhost:9000/data_lake/processed/paysim_parquet"

df_clean.write \
    .mode("overwrite") \
    .partitionBy("type") \
    .parquet(processed_path)

print("Ghi Parquet thanh cong tai:", processed_path)

spark.stop()