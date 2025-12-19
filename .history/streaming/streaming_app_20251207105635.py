import os
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, regexp_replace, to_json, struct
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)

from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator

# ============================================================
# 1) Spark Session Oluşturma
# ============================================================
def create_spark_session():
    spark = (
        SparkSession.builder
        .appName("AirQualityStreaming")
        .master("local[*]")
        # Scala 2.13 uyumlu paket (Hata almamak için önemli)
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.0"
        )
        # Windows dosya sistemi ayarları
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .config("spark.hadoop.fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem")
        .config("spark.hadoop.fs.nativeio.enabled", "false")
        .config("spark.sql.warehouse.dir", "/tmp")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    return spark

# ============================================================
# 2) MODELİ EĞİT (CSV'den)
# ============================================================
def train_model_for_streaming(spark):
    """
    Modeli eğitir ve döndürür. Verilerdeki virgülleri noktaya çevirir.
    """
    base_dir = Path(__file__).resolve().parents[1]
    data_path = base_dir / "data" / "air_quality.csv"

    print(f"\n[MODEL] Veri okunuyor: {data_path}")

    # CSV Okuma
    df_raw = (
        spark.read
        .option("header", "true")
        .option("sep", ";")
        .option("inferSchema", "true")
        .csv(str(data_path))
    )

    # İlgili kolonlar
    raw_cols = ["Time", "RH", "CO(GT)", "C6H6(GT)", "NOx(GT)", "NO2(GT)"]
    
    # Target (NO2) feature listesinden çıkarıldı!
    feature_cols = ["RH", "CO(GT)", "C6H6(GT)", "NOx(GT)"] 
    label_col = "NO2(GT)"

    # Sadece gerekli kolonları seç
    df = df_raw.select(*raw_cols)

    # Virgül (,) -> Nokta (.) dönüşümü ve Double cast
    for c in raw_cols:
        if c != "Time":
            df = df.withColumn(c, regexp_replace(col(c).cast("string"), ",", ".").cast("double"))

    # Eksik verileri temizle
    df_clean = df.na.drop()

    print(f"[MODEL] Eğitim için satır sayısı: {df_clean.count()}")

    # Train/Test ayır
    train_df, test_df = df_clean.randomSplit([0.8, 0.2], seed=42)

    # Feature Vector Oluşturucu
    assembler = VectorAssembler(
        inputCols=feature_cols,
        outputCol="features",
        handleInvalid="skip"
    )

    # Lineer Regresyon Modeli
    lr = LinearRegression(
        featuresCol="features",
        labelCol=label_col,
        predictionCol="prediction",
        maxIter=50
    )

    pipeline = Pipeline(stages=[assembler, lr])

    print("[MODEL] Eğitim başladı...")
    model = pipeline.fit(train_df)
    print("[MODEL] Eğitim tamamlandı.")

    # Performans Testi
    preds = model.transform(test_df)
    evaluator_r2 = RegressionEvaluator(labelCol=label_col, predictionCol="prediction", metricName="r2")
    r2 = evaluator_r2.evaluate(preds)
    print(f"--- Model R2 Skoru: {r2:.4f} ---")

    return model, feature_cols, label_col

# ============================================================
# 3) KAFKA STREAMING PIPELINE (GÜNCELLENDİ: Kafka'ya Yazar)
# ============================================================
def build_streaming_pipeline(spark, model, feature_cols, label_col):
    kafka_bootstrap = "localhost:9092"
    input_topic = "air_quality"
    output_topic = "prediction_results"  # Sonuçları buraya yazacağız

    print(f"\n[STREAM] Kafka'ya bağlanılıyor: {kafka_bootstrap}")
    print(f"[STREAM] Girdi Topic: {input_topic} -> Çıktı Topic: {output_topic}")

    # 1. Kafka'dan Oku
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", input_topic)
        .option("startingOffsets", "latest")
        .load()
    )

    value_df = raw_stream.selectExpr("CAST(value AS STRING) as value")

    # 2. Veriyi Parse Et
    schema = StructType([
        StructField("Date", StringType(), True),
        StructField("Time", StringType(), True),
        StructField("CO(GT)", StringType(), True),
        StructField("C6H6(GT)", StringType(), True),
        StructField("NOx(GT)", StringType(), True),
        StructField("NO2(GT)", StringType(), True),
        StructField("RH", StringType(), True),
    ])

    json_df = value_df.select(from_json(col("value"), schema).alias("data")).select("data.*")

    # 3. Virgül düzeltme ve Cast işlemleri
    cols_to_cast = ["RH", "CO(GT)", "C6H6(GT)", "NOx(GT)", "NO2(GT)"]
    for c in cols_to_cast:
        json_df = json_df.withColumn(c, regexp_replace(col(c), ",", ".").cast("double"))

    json_df = json_df.na.drop(subset=feature_cols)

    # 4. Tahmin Yap
    pred_df = model.transform(json_df)

    # 5. Sonuçları Hazırla (Zaman, Gerçek, Tahmin)
    final_df = pred_df.select(
        col("Time"),
        col("NO2(GT)").alias("GERCEK"),
        col("prediction").alias("TAHMIN")
    )

    # 6. Kafka'ya Geri Yaz
    # Veriyi 'value' isimli tek bir JSON string kolonu haline getiriyoruz
    kafka_output = final_df.selectExpr("to_json(struct(*)) AS value")

    print("[STREAM] Streaming başladı. Sonuçlar 'prediction_results' topic'ine gönderiliyor...")
    
    query = (
        kafka_output.writeStream
        .outputMode("append")
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("topic", output_topic)
        .option("checkpointLocation", "/tmp/spark_checkpoint_dashboard_v1")
        .start()
    )

    query.awaitTermination()

# ============================================================
# 4) MAIN
# ============================================================
def main():
    spark = create_spark_session()
    
    # Modeli eğit
    model, f_cols, l_col = train_model_for_streaming(spark)
    
    # Streaming'i başlat
    build_streaming_pipeline(spark, model, f_cols, l_col)

if __name__ == "__main__":
    main()