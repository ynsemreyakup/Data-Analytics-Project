import streamlit as st
import json
import pandas as pd
from kafka import KafkaConsumer
import time

# Sayfa Ayarları
st.set_page_config(page_title="Hava Kalitesi Tahmin Paneli", layout="wide")

st.title(" Gerçek Zamanlı Hava Kalitesi (NO2) Tahmin Sistemi")
st.markdown("Apache Kafka & Spark Streaming ile Canlı Veri Analizi")

# Metrik Kutuları 
col1, col2, col3 = st.columns(3)
metric_real = col1.empty()
metric_pred = col2.empty()
metric_diff = col3.empty()

# Grafik Alanı
st.subheader("Canlı Sensör Verisi vs Yapay Zeka Tahmini")
chart_holder = st.empty()

KAFKA_TOPIC = "prediction_results"
BOOTSTRAP_SERVERS = "localhost:9092"

def get_consumer():
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        auto_offset_reset='latest'
    )

# Verileri tutmak için liste
data_cache = []

try:
    consumer = get_consumer()
    st.success(f"Kafka'ya bağlandı! '{KAFKA_TOPIC}' dinleniyor...")
    
    for message in consumer:
        record = message.value
        
        # Gelen veriyi listeye ekle
        new_row = {
            "Time": record.get("Time"),
            "Gerçek Değer": record.get("GERCEK"),
            "Tahmin": record.get("TAHMIN")
        }
        data_cache.append(new_row)
        
        # Son 50 veriyi tut
        if len(data_cache) > 50:
            data_cache.pop(0)
            
        # Pandas DataFrame'e çevir
        df = pd.DataFrame(data_cache)

        # 1. Metrikleri Güncelle
        last_real = new_row["Gerçek Değer"]
        last_pred = new_row["Tahmin"]
        diff = last_real - last_pred
        
        metric_real.metric("Son Gerçek NO2", f"{last_real:.2f}")
        metric_pred.metric("Son Tahmin", f"{last_pred:.2f}")
        metric_diff.metric("Fark (Hata)", f"{diff:.2f}", delta_color="inverse")

        # 2. Grafiği Güncelle
        # Streamlit line_chart sadece sayısal verileri çizer, Time'ı index yapıyoruz
        chart_data = df[["Gerçek Değer", "Tahmin"]]
        chart_holder.line_chart(chart_data)

        

except Exception as e:
    st.error(f"Bir hata oluştu: {e}")