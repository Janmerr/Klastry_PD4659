from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract

spark = SparkSession.builder.appName("ApacheLogs").getOrCreate()

# Wczytanie logów jako tekst
logs_df = spark.read.text("apache_logs.txt")

# Wydobycie IP za pomocą regex
logs_df = logs_df.withColumn("ip", regexp_extract("value", r'^(\S+)', 1))

# Liczba unikalnych IP
unique_ips = logs_df.select("ip").distinct().count()
print(f"Liczba unikalnych użytkowników (IP): {unique_ips}")