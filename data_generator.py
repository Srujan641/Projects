import random
import uuid
import os
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, DateType

def create_sample_data(spark: SparkSession, output_path: str, num_records: int = 50000):
    """
    Simulates a real-world dataset (e.g., e-commerce transactions) with dirty data.
    Generates 50k-100k records, includes nulls, negatives, duplicates, and schema issues.
    """
    data = []
    base_date = datetime.now() - timedelta(days=365)
    statuses = ['COMPLETED', 'PENDING', 'CANCELLED', 'REFUNDED', 'unknown', None]
    
    for _ in range(num_records):
        tx_id = str(uuid.uuid4())
        user_id = random.randint(1000, 5000)
        
        # Introduce dirty data: occasionally make amount negative or null
        amount = round(random.uniform(10.0, 1000.0), 2)
        if random.random() < 0.05:
            amount = -amount # Invalid negative
        elif random.random() < 0.05:
            amount = None # Null
            
        status = random.choice(statuses)
        
        # Introduce duplicate transaction logic occasionally
        if random.random() < 0.02 and len(data) > 0:
            data.append(data[-1]) # Duplicate the last record
        else:
            tx_date = base_date + timedelta(days=random.randint(0, 365), hours=random.randint(0, 23))
            
            data.append((
                tx_id,
                user_id,
                amount,
                status,
                tx_date.date(),
                "US" if random.random() < 0.9 else " CA " # Spaces to clean
            ))

    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("amount", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("transaction_date", DateType(), True),
        StructField("country", StringType(), True)
    ])
    
    df = spark.createDataFrame(data, schema)
    
    # Write to CSV
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.write.mode("overwrite").csv(output_path, header=True)
    print(f"Sample data generated at {output_path} with {num_records} records.")
