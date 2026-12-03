import io
import json
from datetime import datetime
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, from_json, row_number, desc, asc, count, sum as spark_sum, when
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType

topic = "bicing_abastecimiento_catalinaamairaajuju-alt"
schema = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("last_reported", LongType(), True)
])

spark = SparkSession.builder.appName("EvaluacionKafkaBicing").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", topic)
    .option("startingOffsets", "earliest")
    .load()
)

query = (
    stream.selectExpr("CAST(value AS STRING) AS mensaje", "partition", "offset")
    .writeStream.format("console")
    .option("numRows", 3)
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/checkpoint_bicing_console_final")
    .trigger(processingTime="5 seconds")
    .start()
)

print("STREAMING ACTIVO")
query.awaitTermination(15000)
query.stop()
print("STREAMING FINALIZADO")

batch = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", topic)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

events = (
    batch.select(from_json(col("value").cast("string"), schema).alias("d"))
    .select("d.*")
    .filter(col("station_id").isNotNull())
)

w = Window.partitionBy("station_id").orderBy(
    desc("last_reported"), asc("num_bikes_available"), desc("num_docks_available")
)
latest = events.withColumn("rn", row_number().over(w)).filter(col("rn") == 1)
summary = latest.agg(
    count("*").alias("total"),
    spark_sum(when(col("num_bikes_available") == 0, 1).otherwise(0)).alias("sin")
).first()

total = int(summary["total"] or 0)
sin_bicis = int(summary["sin"] or 0)
result = {
    "fecha_calculo": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
    "total_estaciones": total,
    "estaciones_sin_bicicletas": sin_bicis,
    "estaciones_con_bicicletas": total - sin_bicis,
    "porcentaje_estaciones_sin_bicicletas": round(sin_bicis * 100.0 / total, 2) if total else None
}

with io.open("/tmp/indicadores.json", "w", encoding="utf-8") as f:
    f.write(json.dumps(result, ensure_ascii=False, indent=2))

print("EVENTOS:", events.count())
print("INDICADORES:", json.dumps(result, ensure_ascii=False))
spark.stop()
