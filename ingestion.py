import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

logger = logging.getLogger(__name__)

class BronzeIngestor:
    """
    Bronze Layer: Ingests raw data as-is into Delta format.
    Adds an ingestion timestamp for tracking lineage.
    """
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def ingest_csv(self, input_path: str, output_path: str):
        logger.info(f"Ingesting raw data from {input_path}")
        
        # Read Raw Data (Infer schema for flexibility in Bronze)
        df = self.spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)
        
        # Add Ingestion Metadata
        df_bronze = df.withColumn("ingestion_timestamp", current_timestamp())
        
        # Save to Bronze Delta Table
        logger.info(f"Saving Bronze layer to {output_path}")
        df_bronze.write.format("delta").mode("overwrite").save(output_path)
        
        return df_bronze
