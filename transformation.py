import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, trim, upper, sum as spark_sum, count, avg, broadcast

logger = logging.getLogger(__name__)

class SilverTransformer:
    """
    Silver Layer: Cleans, transforms, and quarantines data.
    """
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def process(self, bronze_path: str, silver_path: str, quarantine_path: str) -> DataFrame:
        logger.info("Starting Silver layer transformation...")
        df = self.spark.read.format("delta").load(bronze_path)
        
        # 1. Data Cleaning
        # Remove exact duplicates based on transaction_id
        df_clean = df.dropDuplicates(["transaction_id"])
        
        # Standardize strings (trim spaces, uppercase)
        df_clean = df_clean.withColumn("country", upper(trim(col("country"))))
        df_clean = df_clean.withColumn("status", upper(trim(col("status"))))
        
        # 2. Validation / Quarantine
        valid_statuses = ["COMPLETED", "PENDING", "CANCELLED", "REFUNDED"]
        
        # Segregate good vs bad records based on critical business rules
        # Rules: amount > 0, amount not null, status in valid_statuses
        condition = (col("amount").isNotNull()) & (col("amount") > 0) & (col("status").isin(valid_statuses))
        
        df_good = df_clean.filter(condition)
        df_bad = df_clean.filter(~condition)
        
        # Save Quarantine
        logger.info(f"Quarantining {df_bad.count()} bad records to {quarantine_path}")
        df_bad.write.format("delta").mode("overwrite").save(quarantine_path)
        
        # Save Silver
        logger.info(f"Saving {df_good.count()} clean records to {silver_path}")
        # OPTIMIZATION: Partition Pruning
        # Partitioning by transaction_date ensures future queries filtering by date skip unrelated data
        df_good.write.format("delta").mode("overwrite").partitionBy("transaction_date").save(silver_path)
        
        return df_good


class GoldTransformer:
    """
    Gold Layer: Generates business-level aggregations and ML features.
    """
    def __init__(self, spark: SparkSession):
        self.spark = spark
        
    def process(self, silver_path: str, gold_agg_path: str, gold_ml_path: str, user_dim_df: DataFrame):
        logger.info("Starting Gold layer transformation...")
        
        # Read from Silver
        df = self.spark.read.format("delta").load(silver_path)
        
        # OPTIMIZATION: Caching
        # We cache the silver dataframe as it will be used for two separate target outputs,
        # preventing Spark from reading and computing the DAG twice.
        df.cache()
        
        # 1. Dashboard-Ready Aggregation (Business Level)
        # OPTIMIZATION: Predicate Pushdown
        # The filter condition below is pushed down to the storage layer, only reading 'COMPLETED' records
        daily_revenue = df.filter(col("status") == "COMPLETED") \
                          .groupBy("transaction_date", "country") \
                          .agg(
                              spark_sum("amount").alias("total_revenue"),
                              count("transaction_id").alias("transaction_count"),
                              avg("amount").alias("avg_transaction_value")
                          )
        
        logger.info(f"Saving Gold Aggregation to {gold_agg_path}")
        daily_revenue.write.format("delta").mode("overwrite").save(gold_agg_path)
        
        # 2. ML-Ready Dataset (Feature Engineering)
        # OPTIMIZATION: Broadcast Join
        # user_dim_df is a small dimension table. Broadcasting it prevents an expensive shuffle over the network.
        df_features = df.join(broadcast(user_dim_df), "user_id", "left")
        
        # Calculate user lifetime value (LTV) up to this point
        user_features = df_features.groupBy("user_id", "segment") \
                                   .agg(
                                       spark_sum("amount").alias("lifetime_value"),
                                       count("transaction_id").alias("total_purchases")
                                   )
        
        logger.info(f"Saving Gold ML Features to {gold_ml_path}")
        user_features.write.format("delta").mode("overwrite").save(gold_ml_path)
        
        df.unpersist()
        return daily_revenue, user_features
