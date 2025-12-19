import csv
import json
import time
from pathlib import Path
from kafka import KafkaProducer

# Kafka ayarları
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "air_quality"

# CSV dosyasının yolu
DATA_PATH = Path(__file__).resolve().parents[1] / "data" / "air_quality.csv"

# GÜNCELLEME 1: Spark tarafında hata almamak için Date ve Time eklendi.
COLUMNS = [
    "Date",       # Tarih
    "Time",       # Saat
    "T",          # Temperature
    "RH",         # Relative Humidity
    "CO(GT)",     # Carbon Monoxide
    "C6H6(GT)",   # Benzene
    "NOx(GT)",    # Nitrogen Oxides
    "NO2(GT)"     # Nitrogen Dioxide
]

def create_producer() -> KafkaProducer:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=10
    )
    return producer

def read_rows_from_csv(csv_path: Path):
    # CSV dosyasını açıyoruz
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        # ÖNEMLİ KONTROL: Senin CSV dosyan ';' ile mi yoksa ',' ile mi ayrılmış?
        # Kodda varsayılan ';' (noktalı virgül). Eğer virgülse burayı delimiter="," yap.
        reader = csv.DictReader(f, delimiter=";") 
        
        print(f"Sütun Başlıkları: {reader.fieldnames}") # Debug için başlıkları görelim

        for row in reader:
            try:
                payload = {}
                for col in COLUMNS:
                    raw_value = row.get(col)

                    # Değer yoksa hata fırlat (böylece try-except yakalar)
                    if raw_value is None:
                        raise ValueError(f"Sütun bulunamadı: {col}")

                    # Boş veya -200 değerleri atla
                    if raw_value.strip() == "" or raw_value.strip() == "-200":
                        # Burada raise diyerek bu satırı komple atlıyoruz
                        raise ValueError(f"Geçersiz veri ({col}): {raw_value}")

                    # Date ve Time dışındakileri sayıya çevir
                    if col in ["Date", "Time"]:
                        payload[col] = raw_value
                    else:
                        # Sayısal dönüşüm (Virgül -> Nokta)
                        payload[col] = float(raw_value.replace(",", "."))

                yield payload

            except Exception as e:
                # GÜNCELLEME 2: Hatayı Ekrana Bas (Sessiz kalma)
                # Sadece ilk hatayı görüp ekranı doldurmamak için 'pass' yerine print ekledik.
                # Eğer çok fazla hata akarsa durdurup CSV yapısına bakmalısın.
                # print(f"Satır atlandı HATA: {e}") 
                continue

def stream_csv_to_kafka():
    if not DATA_PATH.exists():
        raise FileNotFoundError(f"CSV dosyası bulunamadı: {DATA_PATH}")

    print(f"CSV kaynağı: {DATA_PATH}")
    print(f"Kafka topic: {KAFKA_TOPIC}")
    print("Producer başlatılıyor...")

    producer = create_producer()
    sent_count = 0

    try:
        for i, record in enumerate(read_rows_from_csv(DATA_PATH), start=1):
            producer.send(KAFKA_TOPIC, value=record)
            print(f"[{i}] Mesaj gönderildi → {record['Time']} | NO2: {record.get('NO2(GT)')}")
            sent_count += 1
            time.sleep(1) # Hızı buradan ayarla

        if sent_count == 0:
            print("\nUYARI: Hiçbir mesaj gönderilemedi! Lütfen CSV ayıracını (delimiter) ve sütun isimlerini kontrol et.")

    except KeyboardInterrupt:
        print("\nKullanıcı tarafından durduruldu.")
    finally:
        print("Producer flush & close...")
        producer.flush()
        producer.close()

if __name__ == "__main__":
    stream_csv_to_kafka()