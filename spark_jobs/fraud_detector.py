import json
import pickle
import numpy as np
import os
import sqlite3
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, udf
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, BooleanType, IntegerType
)

with open('/opt/models/isolation_forest.pkl', 'rb') as f:
    model = pickle.load(f)

with open('/opt/models/scaler.pkl', 'rb') as f:
    scaler = pickle.load(f)

schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("user_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("amount", DoubleType()),
    StructField("merchant", StringType()),
    StructField("merchant_category", StringType()),
    StructField("device_id", StringType()),
    StructField("device_type", StringType()),
    StructField("location_lat", DoubleType()),
    StructField("location_lon", DoubleType()),
    StructField("ip_address", StringType()),
    StructField("card_last4", StringType()),
    StructField("is_new_merchant", BooleanType()),
    StructField("txn_count_last_hour", IntegerType()),
    StructField("fraud_pattern", StringType())
])

def detect_fraud(amount, txn_count, lat, lon, is_new_merchant, timestamp):
    try:
        hour_of_day = datetime.fromisoformat(timestamp).hour if timestamp else 12
        is_new = 1 if is_new_merchant else 0
        amount = amount or 0.0
        txn_count = txn_count or 1

        features = np.array([[amount, txn_count, lat or 0.0,
                               lon or 0.0, is_new, hour_of_day]])
        scaled = scaler.transform(features)
        score = float(model.decision_function(scaled)[0])
        prediction = int(model.predict(scaled)[0])

        rule_fraud = False
        reason = ""

        if amount > 50000:
            rule_fraud = True
            reason = "high_amount"
        elif txn_count > 20:
            rule_fraud = True
            reason = "velocity"
        elif is_new and amount > 10000:
            rule_fraud = True
            reason = "new_merchant_high_amount"
        elif lat and (lat < 8.0 or lat > 35.0):
            rule_fraud = True
            reason = "location_anomaly"

        is_fraud = (prediction == -1) or rule_fraud
        if is_fraud and not reason:
            reason = "ml_anomaly"

        return json.dumps({
            "is_fraud": is_fraud,
            "anomaly_score": round(score, 4),
            "reason": reason
        })
    except Exception as e:
        return json.dumps({
            "is_fraud": False,
            "anomaly_score": 0.0,
            "reason": f"error: {str(e)}"
        })

fraud_udf = udf(detect_fraud, StringType())

def write_to_sqlite(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    try:
        db_path = '/opt/spark_jobs/fraud_data.db'
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()

        cursor.execute('''
            CREATE TABLE IF NOT EXISTS transactions (
                transaction_id TEXT,
                user_id TEXT,
                amount REAL,
                merchant TEXT,
                timestamp TEXT,
                is_fraud INTEGER,
                anomaly_score REAL,
                reason TEXT,
                batch_id INTEGER
            )
        ''')

        for row in rows:
            try:
                fraud_result = json.loads(row.fraud_result)
                cursor.execute('''
                    INSERT INTO transactions VALUES (?,?,?,?,?,?,?,?,?)
                ''', (
                    row.transaction_id,
                    row.user_id,
                    row.amount,
                    row.merchant,
                    row.timestamp,
                    1 if fraud_result.get('is_fraud') else 0,
                    fraud_result.get('anomaly_score', 0.0),
                    fraud_result.get('reason', ''),
                    batch_id
                ))
            except Exception as e:
                print(f"Row error: {e}")

        conn.commit()
        conn.close()

        total = len(rows)
        fraud_count = sum(1 for r in rows if '"is_fraud": true' in r.fraud_result)
        print(f"Batch {batch_id} — {total} transactions, {fraud_count} fraud alerts written to DB")

    except Exception as e:
        print(f"DB write error: {e}")

spark = SparkSession.builder \
    .appName("FraudDetectionPipeline") \
    .master("spark://spark-master:7077") \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

raw_stream = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("kafka.security.protocol", "PLAINTEXT") \
    .option("subscribe", "raw-transactions") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

parsed = raw_stream.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

detected = parsed.withColumn(
    "fraud_result",
    fraud_udf(
        col("amount"),
        col("txn_count_last_hour"),
        col("location_lat"),
        col("location_lon"),
        col("is_new_merchant"),
        col("timestamp")
    )
)

console_query = detected \
    .selectExpr(
        "transaction_id",
        "user_id",
        "amount",
        "merchant",
        "fraud_result"
    ) \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .trigger(processingTime='30 seconds') \
    .start()

db_query = detected \
    .selectExpr(
        "transaction_id",
        "user_id",
        "amount",
        "merchant",
        "timestamp",
        "fraud_result"
    ) \
    .writeStream \
    .outputMode("append") \
    .foreachBatch(write_to_sqlite) \
    .trigger(processingTime='30 seconds') \
    .start()

print("Fraud Detection pipeline started. Writing to console + SQLite...")
db_query.awaitTermination()