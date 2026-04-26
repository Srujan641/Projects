import logging
import time
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

from data_generator import create_sample_data
from ingestion import BronzeIngestor
from transformation import SilverTransformer, GoldTransformer
from validation import DataValidator

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def get_spark_session():
    # Setup Spark session with Delta Lake configurations
    builder = SparkSession.builder.appName("MedallionPipeline") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    
    return builder.getOrCreate()

def run_pipeline():
    """
    Main orchestration logic. Simulates how Airflow or Databricks Workflows would schedule steps.
    """
    logger.info("Initializing Spark Session...")
    spark = get_spark_session()
    
    # Paths (simulated datalake paths)
    base_dir = "/tmp/datalake"
    input_csv = f"{base_dir}/landing/transactions.csv"
    bronze_path = f"{base_dir}/bronze/transactions"
    silver_path = f"{base_dir}/silver/transactions"
    quarantine_path = f"{base_dir}/silver/quarantine"
    gold_agg_path = f"{base_dir}/gold/daily_revenue"
    gold_ml_path = f"{base_dir}/gold/user_features"
    
    # Try/Except block demonstrates Error Handling & basic Retry concepts
    try:
        # Step 0: Generate Data
        logger.info("--- Step 0: Generating Mock Data ---")
        create_sample_data(spark, input_csv, num_records=50000)
        
        # Step 1: Bronze Layer Ingestion
        logger.info("--- Step 1: Bronze Layer ---")
        start_time = time.time()
        bronze_ingestor = BronzeIngestor(spark)
        df_bronze = bronze_ingestor.ingest_csv(input_csv, bronze_path)
        logger.info(f"Bronze ingestion completed in {time.time() - start_time:.2f} seconds")
        
        # Step 2: Quality checks & Silver Layer Transformation
        logger.info("--- Step 2: Data Validation & Silver Layer ---")
        start_time = time.time()
        
        # Run Data Validations Framework
        validator = DataValidator(df_bronze)
        validator.check_null_percentage("amount", 0.1)
        validator.check_duplicates(["transaction_id"])
        validator.check_type_mismatch("amount", "double")
        validator.check_values_in_list("status", ["COMPLETED", "PENDING", "CANCELLED", "REFUNDED", "unknown", None])
        is_valid, errors = validator.validate_all()
        if not is_valid:
            logger.warning(f"Data Quality checks found issues: {errors}")
            
        silver_transformer = SilverTransformer(spark)
        df_silver = silver_transformer.process(bronze_path, silver_path, quarantine_path)
        logger.info(f"Silver transformation completed in {time.time() - start_time:.2f} seconds")
        
        # Step 3: Gold Layer Aggregations
        logger.info("--- Step 3: Gold Layer ---")
        start_time = time.time()
        
        # Mock User Dimension to demonstrate Broadcast Join
        user_schema = StructType([StructField("user_id", IntegerType()), StructField("segment", StringType())])
        user_data = [(i, "Premium" if i % 5 == 0 else "Standard") for i in range(1000, 5000)]
        df_user_dim = spark.createDataFrame(user_data, user_schema)
        
        gold_transformer = GoldTransformer(spark)
        df_agg, df_ml = gold_transformer.process(silver_path, gold_agg_path, gold_ml_path, df_user_dim)
        logger.info(f"Gold aggregations completed in {time.time() - start_time:.2f} seconds")
        
        # --- Final Outputs and Metrics ---
        logger.info("--- Pipeline Metrics ---")
        logger.info(f"Total Raw Records Ingested: {df_bronze.count()}")
        logger.info(f"Clean Records in Silver: {df_silver.count()}")
        
        quarantine_count = spark.read.format("delta").load(quarantine_path).count()
        logger.info(f"Quarantined Bad Records: {quarantine_count}")
        
        logger.info("Sample Daily Revenue Dashboard (Gold):")
        df_agg.orderBy("transaction_date", ascending=False).show(5)
        
        logger.info("Sample ML Features Dataset (Gold):")
        df_ml.orderBy("lifetime_value", ascending=False).show(5)
        
        logger.info("Pipeline executed successfully!")
        
    except Exception as e:
        logger.error(f"Pipeline failed: {str(e)}", exc_info=True)
        logger.info("If running in Databricks/Airflow, this would trigger a retry based on policy.")
    finally:
        spark.stop()

if __name__ == "__main__":
    run_pipeline()
