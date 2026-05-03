import json, time, logging
from datetime import datetime
from confluent_kafka import Producer
import requests
from config import KAFKA_CONFIG, OPENWEATHER_API_KEY, WEATHER_TOPIC, FETCH_INTERVAL_SECONDS

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def delivery_report(err, msg):
    if err is not None:
        logger.error(f"Mesaj gonderilemedi: {err}")
    else:
        logger.info(f"Gonderildi → topic={msg.topic()}, offset={msg.offset()}")

def fetch_weather(city):
    url = "https://api.openweathermap.org/data/2.5/weather"
    params = {"q": city, "appid": OPENWEATHER_API_KEY, "units": "metric", "lang": "tr"}
    try:
        r = requests.get(url, params=params, timeout=10)
        r.raise_for_status()
        d = r.json()
        return {
            "city": d["name"], "country": d["sys"]["country"],
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "temperature": round(d["main"]["temp"], 1),
            "feels_like": round(d["main"]["feels_like"], 1),
            "temp_min": round(d["main"]["temp_min"], 1),
            "temp_max": round(d["main"]["temp_max"], 1),
            "humidity": d["main"]["humidity"],
            "pressure": d["main"]["pressure"],
            "description": d["weather"][0]["description"],
            "icon": d["weather"][0]["icon"],
            "wind_speed": d["wind"]["speed"],
            "wind_deg": d["wind"].get("deg", 0),
            "visibility": d.get("visibility", 0),
            "cloudiness": d["clouds"]["all"],
            "lat": d["coord"]["lat"],
            "lon": d["coord"]["lon"],
        }
    except Exception as e:
        logger.error(f"Hata: {e}")
        return None

def run_producer(cities):
    city_set = list(cities)
    producer = Producer(KAFKA_CONFIG)
    logger.info(f"Producer basladi | {city_set}")
    logger.info("Yeni şehir eklemek için terminale şehir adı yazıp Enter'a basın.")

    import threading
    def listen_input():
        while True:
            try:
                new_city = input().strip()
                if new_city and new_city not in city_set:
                    city_set.append(new_city)
                    logger.info(f"✅ '{new_city}' listeye eklendi! Toplam: {city_set}")
                elif new_city in city_set:
                    logger.info(f"'{new_city}' zaten listede.")
            except EOFError:
                break

    t = threading.Thread(target=listen_input, daemon=True)
    t.start()

    try:
        while True:
            for city in list(city_set):
                w = fetch_weather(city)
                if w:
                    producer.produce(
                        topic=WEATHER_TOPIC,
                        key=city.lower().replace(" ", "_"),
                        value=json.dumps(w, ensure_ascii=False),
                        callback=delivery_report
                    )
                    producer.poll(0)
                    logger.info(f"{city}: {w['temperature']}C, {w['description']}")
                time.sleep(1)
            producer.flush()
            logger.info(f"{FETCH_INTERVAL_SECONDS}s bekleniyor... | Şehirler: {city_set}")
            time.sleep(FETCH_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        producer.flush()

if __name__ == "__main__":
    import sys
    cities = sys.argv[1:] if len(sys.argv) > 1 else ["Istanbul", "Ankara", "Trabzon", "Izmir"]
    run_producer(cities)