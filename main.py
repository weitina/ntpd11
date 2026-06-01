import os
import sys
import subprocess

venv_base = sys.prefix
pyspark_home = os.path.join(venv_base, "Lib", "site-packages", "pyspark")

os.environ["JAVA_HOME"] = r"C:\Studia\jdk17"
os.environ["HADOOP_HOME"] = r"C:\Studia\hadoop"
os.environ["SPARK_HOME"] = pyspark_home

spark_bin = os.path.join(pyspark_home, "bin")
venv_scripts = os.path.join(venv_base, "Scripts")
windows_sys = r"C:\Windows\system32;C:\Windows;C:\Windows\System32\Wbem;"

os.environ["PATH"] = (
    r"C:\Studia\jdk17\bin;"
    r"C:\Studia\hadoop\bin;"
    f"{spark_bin};"
    f"{venv_scripts};"
    f"{windows_sys}"
    + os.environ.get("PATH", "")
)

#zadanie 1
from pyspark.sql import SparkSession
spark = SparkSession.builder \
    .appName("LAB11_StructuredStreaming") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Zadanie 1")
print(f"Wersja Spark/PySpark: {spark.version}")
print(f"Sposób uruchomienia (Master): {spark.conf.get('spark.master')}")

#Zadanie 2
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, to_timestamp

print("Zadanie 2")

schema = StructType([
    StructField("event_time", StringType()),
    StructField("user_id", StringType()),
    StructField("category", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
])

df = spark.readStream \
    .schema(schema) \
    .option("header", True) \
    .csv(r"C:\Studia\lab11\data\input_stream")

df = df.withColumn("event_time", to_timestamp(col("event_time")))

print(f"Czy DataFrame 'df' jest strumieniowy? {df.isStreaming}")

print("Zweryfikowany schemat danych potoku:")
df.printSchema()

#Zadanie 3
from pyspark.sql.functions import count, sum

print("Zadanie 3")
summary_df = df \
    .filter(col("status") == "paid") \
    .groupBy("category") \
    .agg(
        count("*").alias("events_count"),
        sum("amount").alias("total_amount")
    )

# query_basic = summary_df.writeStream \
#     .queryName("Agregacja_Kategorii_Zadanie_3") \
#     .outputMode("complete") \
#     .format("console") \
#     .option("truncate", False) \
#     .start()

#Zadanie 4
from pyspark.sql.functions import window

print("Zadanie 4")
window_tumbling = df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "10 minutes"),
        col("category")
    ) \
    .agg(count("*").alias("events_count"))

window_sliding = df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "10 minutes", "5 minutes"),
        col("category")
    ) \
    .agg(count("*").alias("events_count"))

# query_windows = window_sliding.writeStream \
#     .queryName("Okna_Przesuwne_Zadanie_4") \
#     .outputMode("update") \
#     .format("console") \
#     .option("truncate", False) \
#     .start()

# query_windows.awaitTermination()

#Zadanie 5
print("Zadanie 5")

output_path = r"C:\Studia\lab11\data\output_stream"
checkpoint_path = r"C:\Studia\lab11\data\metadata_checkpoint"

processed_stream = df.filter(col("status") == "paid")

query_file_sink = processed_stream.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", output_path) \
    .option("checkpointLocation", checkpoint_path) \
    .trigger(processingTime='1 second') \
    .start()

print("Strumień Zadania 5 wystartował pomyślnie!")
print("Monitoruję katalog wejściowy...")

query_file_sink.awaitTermination()