from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("GenomicDataAnalysis").getOrCreate()

# Ścieżka do pliku VCF
genomic_file_path = "/home/ubuntu/ALL.chr22.phase3_shapeit2_mvncall_integrated_v5a.20130502.genotypes.vcf.gz"

# Definicja schematu kolumn VCF
schema = StructType([
    StructField("CHROM", StringType(), True),
    StructField("POS", IntegerType(), True),
    StructField("ID", StringType(), True),
    StructField("REF", StringType(), True),
    StructField("ALT", StringType(), True),
    StructField("QUAL", StringType(), True),
    StructField("FILTER", StringType(), True),
    StructField("INFO", StringType(), True)
])

# Wczytanie pliku VCF z pominięciem komentarzy (#)
genomic_df = spark.read.csv(
    genomic_file_path,
    sep="\t",
    comment="#",
    schema=schema
)

# Filtrowanie SNP po kolumnie INFO (typ VT=SNP)
snp_df = genomic_df.filter(col("INFO").contains("VT=SNP"))

# Liczenie całkowitej liczby mutacji SNP
snp_count = snp_df.count()
print(f"Całkowita liczba mutacji SNP: {snp_count}")

spark.stop()