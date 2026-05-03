# 🌤️ Canlı Hava Durumu — Kafka Stream

Confluent Cloud Kafka üzerinden gerçek zamanlı hava durumu verisi akışı. OpenWeatherMap API'den veri çeken bir Producer, Kafka topic'inden okuyan bir Consumer ve WebSocket üzerinden güncellenen bir web dashboard'undan oluşur.

---

## 📁 Proje Yapısı

```
weather-kafka/
├── producer.py        # OpenWeatherMap → Kafka
├── consumer.py        # Kafka → Flask API + WebSocket
├── config.py          # Ortam değişkenleri
├── dashboard.html     # Gerçek zamanlı web arayüzü
├── requirements.txt   # Python bağımlılıkları
└── .env               # API anahtarları (git'e ekleme!)
```

---

## 🏗️ Mimari

```
OpenWeatherMap API
       ↓
  producer.py   →   Confluent Cloud Kafka (topic_0)   →   consumer.py
                                                               ↓
                                                        Flask REST API
                                                        WebSocket (SocketIO)
                                                               ↓
                                                        dashboard.html
```

---

## ⚙️ Kurulum

### 1. Gereksinimler

- Python 3.9+
- Homebrew (Mac)
- Confluent Cloud hesabı (ücretsiz)
- OpenWeatherMap API anahtarı (ücretsiz)

### 2. librdkafka Kurulumu (Mac)

```bash
brew install librdkafka
```

### 3. Python Bağımlılıkları

```bash
python3 -m venv .venv
source .venv/bin/activate
C_INCLUDE_PATH=/opt/homebrew/include LIBRARY_PATH=/opt/homebrew/lib pip3 install confluent-kafka==2.3.0
pip3 install -r requirements.txt
```

### 4. .env Dosyası

```env
OPENWEATHER_API_KEY=your_openweathermap_api_key
KAFKA_BOOTSTRAP_SERVERS=pkc-xxxxx.aws.confluent.cloud:9092
KAFKA_API_KEY=your_confluent_api_key
KAFKA_API_SECRET=your_confluent_api_secret
WEATHER_TOPIC=topic_0
FETCH_INTERVAL_SECONDS=30
```

---

## 🚀 Çalıştırma

### Terminal 1 — Consumer (önce başlat)

```bash
source .venv/bin/activate
python3 consumer.py
```

Consumer `http://localhost:5001` adresinde çalışır.

### Terminal 2 — Producer (isteğe bağlı)

```bash
source .venv/bin/activate
python3 producer.py
```

Varsayılan şehirler: İstanbul, Ankara, Trabzon, İzmir

Başlangıçta şehir belirtmek için:
```bash
python3 producer.py Istanbul Ankara Trabzon Izmir Van Paris
```

Çalışırken yeni şehir eklemek için producer terminaline şehir adı yazıp Enter'a bas.

### Dashboard

`dashboard.html` dosyasını tarayıcıda aç ya da terminalde:
```bash
open dashboard.html
```

---

## 🌍 Özellikler

- **Gerçek zamanlı veri** — Kafka WebSocket üzerinden her 30 saniyede güncellenir
- **Dinamik şehir ekleme** — Dashboard'dan veya producer terminalinden istediğin şehri ekle
- **Fallback** — Producer çalışmasa bile consumer direkt OpenWeatherMap API'den çeker
- **Demo modu** — consumer.py olmadan da dashboard simüle verilerle çalışır
- **Kafka Stream Log** — Dashboard'da canlı mesaj akışını izle

---

## 🛠️ Teknik Detaylar

| Bileşen | Teknoloji |
|---|---|
| Message Broker | Confluent Cloud Kafka |
| Kafka Client | confluent-kafka 2.3.0 |
| Hava Durumu API | OpenWeatherMap |
| Backend | Flask + Flask-SocketIO |
| Frontend | Vanilla JS + Socket.IO |
| Python | 3.9+ |

---

## 🔧 Sorun Giderme

**Port 5000 meşgul (Mac)**
```bash
# System Settings → General → AirDrop & Handoff → AirPlay Receiver → Kapat
# Ya da consumer.py'de portu 5001 olarak ayarla
```

**confluent-kafka kurulum hatası**
```bash
brew install librdkafka
C_INCLUDE_PATH=/opt/homebrew/include LIBRARY_PATH=/opt/homebrew/lib pip3 install confluent-kafka==2.3.0
```

**Şehir verisi gelmiyor**
- Şehir adının İngilizce olduğundan emin ol (Istanbul, Trabzon, vb.)
- `.env` dosyasındaki `OPENWEATHER_API_KEY` değerini kontrol et

---

## 📋 API Endpointleri

| Method | Endpoint | Açıklama |
|---|---|---|
| GET | `/api/weather` | Tüm şehirlerin verisi |
| GET | `/api/weather/<city>` | Tek şehir verisi |
| GET | `/api/weather/<city>/history` | Şehrin geçmiş verileri |
| GET | `/api/cities` | İzlenen şehirler listesi |

---

## 📌 Notlar

- `.env` dosyasını asla git'e ekleme
- Confluent Cloud Basic tier ücretsizdir, production için uygun değildir
- OpenWeatherMap ücretsiz plan dakikada 60 istek limitine sahiptir# weather-kafka
