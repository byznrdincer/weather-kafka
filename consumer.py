import json, threading, logging, os
from collections import defaultdict
from datetime import datetime
from confluent_kafka import Consumer, KafkaError
from flask import Flask, jsonify
from flask_cors import CORS
from flask_socketio import SocketIO, emit
import requests
from config import KAFKA_CONSUMER_CONFIG, WEATHER_TOPIC

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

app = Flask(__name__)
app.config["SECRET_KEY"] = "weather-kafka-secret"
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")
weather_cache = {}
weather_history = defaultdict(list)

def fetch_from_api(city):
    """OpenWeather'dan direkt veri çek"""
    api_key = os.getenv("OPENWEATHER_API_KEY")
    url = "https://api.openweathermap.org/data/2.5/weather"
    params = {"q": city, "appid": api_key, "units": "metric", "lang": "tr"}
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
        logger.error(f"API hatasi ({city}): {e}")
        return None

def consume_weather():
    consumer = Consumer(KAFKA_CONSUMER_CONFIG)
    consumer.subscribe([WEATHER_TOPIC])
    logger.info(f"Consumer basladi | Topic: {WEATHER_TOPIC}")
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Kafka hatasi: {msg.error()}")
                continue
            try:
                w = json.loads(msg.value().decode("utf-8"))
                key = w["city"].lower().replace(" ", "_")
                weather_cache[key] = w
                weather_history[key].append({
                    "timestamp": w["timestamp"],
                    "temperature": w["temperature"],
                    "humidity": w["humidity"]
                })
                if len(weather_history[key]) > 20:
                    weather_history[key].pop(0)
                logger.info(f"Alindi: {w['city']} → {w['temperature']}C")
                socketio.emit("weather_update", {"city": key, "data": w})
            except Exception as e:
                logger.error(f"Parse hatasi: {e}")
    finally:
        consumer.close()

@app.route("/api/weather")
def get_all():
    return jsonify({"status": "ok", "data": list(weather_cache.values())})

@app.route("/api/weather/<city>")
def get_city(city):
    k = city.lower().replace(" ", "_")
    if k in weather_cache:
        return jsonify({"status": "ok", "data": weather_cache[k]})
    # Cache'de yoksa direkt OpenWeather'dan çek
    logger.info(f"Cache'de yok, API'den çekiliyor: {city}")
    w = fetch_from_api(city)
    if w:
        key = w["city"].lower().replace(" ", "_")
        weather_cache[key] = w
        return jsonify({"status": "ok", "data": w})
    return jsonify({"status": "error", "message": "Şehir bulunamadı"}), 404

@app.route("/api/weather/<city>/history")
def get_history(city):
    k = city.lower().replace(" ", "_")
    return jsonify({"status": "ok", "history": weather_history.get(k, [])})

@app.route("/api/cities")
def get_cities():
    return jsonify({"status": "ok", "cities": list(weather_cache.keys())})

@socketio.on("connect")
def on_connect():
    emit("initial_data", {"cities": list(weather_cache.values())})

@socketio.on("subscribe_city")
def on_sub(data):
    k = data.get("city", "").lower().replace(" ", "_")
    if k in weather_cache:
        emit("weather_update", {"city": k, "data": weather_cache[k]})
    else:
        # Cache'de yoksa API'den çek ve gönder
        city_name = data.get("city", "")
        w = fetch_from_api(city_name)
        if w:
            key = w["city"].lower().replace(" ", "_")
            weather_cache[key] = w
            emit("weather_update", {"city": key, "data": w})

if __name__ == "__main__":
    threading.Thread(target=consume_weather, daemon=True).start()
    logger.info("Web sunucu baslıyor: http://localhost:5001")
    socketio.run(app, host="0.0.0.0", port=5001, debug=False)