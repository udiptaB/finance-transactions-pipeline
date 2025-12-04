import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, when, round, count, sum as _sum

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'S3_INPUT_PATH'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Step 1: Read raw data from S3
input_s3_path = args.get('S3_INPUT_PATH')
# fallback to default if none provided
if not input_s3_path:
    input_s3_path = "s3://financial-transactions-data-udip/raw/"
df = spark.read.option("header", True).csv(input_s3_path, inferSchema=True)

# Step 2: Clean and transform
df = df.filter(df.amount > 0)
df = df.withColumn("balance_change", col("newbalanceOrig") - col("oldbalanceOrg"))

# Step 3: Fraud rate per transaction type
fraud_stats = df.groupBy("type").agg(
    count("*").alias("total_txn"),
    _sum(when(col("isFraud") == 1, 1).otherwise(0)).alias("fraud_txn"),
    round(_sum(when(col("isFraud") == 1, 1).otherwise(0)) / count("*"), 4).alias("fraud_rate")
)

# Step 4: Write curated data to S3 (Parquet)
output_path = "s3://financial-transactions-data-udip/curated/fraud_stats/"
fraud_stats.write.mode("overwrite").parquet(output_path)

job.commit()
