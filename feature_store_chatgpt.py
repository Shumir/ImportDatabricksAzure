# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as _sum, avg as _avg, count as _count, col, row_number
from pyspark.sql.window import Window
import uuid

# COMMAND ----------

# Import necessary libraries
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, FloatType, DateType
)
from datetime import datetime

# Sample transaction data
data = [
    {
        'transaction_id': 'TXN001',
        'customer_id': 1,
        'product_id': 'PROD_A',
        'transaction_amount': 100.0,
        'transaction_date': datetime.strptime('2023-10-01', '%Y-%m-%d').date(),
        'store_id': 'STORE_1',
        'payment_type': 'Credit Card'
    },
    {
        'transaction_id': 'TXN002',
        'customer_id': 1,
        'product_id': 'PROD_B',
        'transaction_amount': 150.0,
        'transaction_date': datetime.strptime('2023-10-05', '%Y-%m-%d').date(),
        'store_id': 'STORE_2',
        'payment_type': 'Cash'
    },
    {
        'transaction_id': 'TXN003',
        'customer_id': 2,
        'product_id': 'PROD_C',
        'transaction_amount': 200.0,
        'transaction_date': datetime.strptime('2023-10-02', '%Y-%m-%d').date(),
        'store_id': 'STORE_1',
        'payment_type': 'Debit Card'
    },
    {
        'transaction_id': 'TXN004',
        'customer_id': 2,
        'product_id': 'PROD_A',
        'transaction_amount': 250.0,
        'transaction_date': datetime.strptime('2023-10-06', '%Y-%m-%d').date(),
        'store_id': 'STORE_3',
        'payment_type': 'Credit Card'
    }
]

# Define the schema
schema = StructType([
    StructField('transaction_id', StringType(), True),
    StructField('customer_id', IntegerType(), True),
    StructField('product_id', StringType(), True),
    StructField('transaction_amount', FloatType(), True),
    StructField('transaction_date', DateType(), True),
    StructField('store_id', StringType(), True),
    StructField('payment_type', StringType(), True)
])

# Create the DataFrame
raw_transactions_df = spark.createDataFrame(data, schema)

# Display the DataFrame
raw_transactions_df.show()


# COMMAND ----------

# Compute customer-level aggregated features
customer_agg_df = raw_transactions_df.groupBy('customer_id').agg(
    _sum('transaction_amount').alias('total_spend'),
    _avg('transaction_amount').alias('avg_transaction_amount'),
    _count('transaction_id').alias('num_transactions')
)

# COMMAND ----------


# Compute counts of payment methods per customer
payment_counts_df = raw_transactions_df.groupBy('customer_id', 'payment_type').agg(
    _count('transaction_id').alias('payment_count')
)

# Define window specification to rank payment methods by count
window_spec = Window.partitionBy('customer_id').orderBy(col('payment_count').desc())

# Assign rank to payment methods per customer
ranked_payment_df = payment_counts_df.withColumn(
    'rank', row_number().over(window_spec)
)

# Filter to get the preferred payment method (rank == 1)
preferred_payment_df = ranked_payment_df.filter(col('rank') == 1).select(
    'customer_id', col('payment_type').alias('preferred_payment_method')
)


# COMMAND ----------

# Combine all customer features
customer_features_df = customer_agg_df.join(
    preferred_payment_df, on='customer_id', how='left'
)

# Display the customer features
customer_features_df.show()


# COMMAND ----------

spark.sql("USE CATALOG ml")
spark.sql("CREATE SCHEMA IF NOT EXISTS customer_db")
spark.sql("USE SCHEMA customer_db")

# Create a unique table name for each run. This prevents errors if you run the notebook multiple times.
table_name = f"ml.customer_db.customer_table_" + str(uuid.uuid4())[:6]
print(table_name)

# COMMAND ----------

from databricks.feature_store import FeatureStoreClient
# Initialize the Feature Store client
fs = FeatureStoreClient()
# Define the feature table name

feature_table_name = table_name

# Create or update the feature table in the feature store
fs.create_table(
    name=feature_table_name,
    primary_keys=['customer_id'],
    df=customer_features_df,
    description='Customer-level transaction features including total spend, average transaction amount, number of transactions, and preferred payment method.'
)

# Optionally, write the feature data to the table
fs.write_table(
    name=feature_table_name,
    df=customer_features_df,
    mode='overwrite'
)


# COMMAND ----------

