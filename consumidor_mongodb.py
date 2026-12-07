import json
from kafka import KafkaConsumer
from pymongo import MongoClient

KAFKA_SERVER = "localhost:9092"
MONGO_URI = "mongodb://localhost:27017/"
TOPIC = "alertas-criticas"

client = MongoClient(MONGO_URI)
db = client["invernadero_db"]
coleccion = db["alertas_temperatura"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[KAFKA_SERVER],
    auto_offset_reset="earliest",
    group_id="grupo-mongo-alertas",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print(f"Escuchando '{TOPIC}' y guardando alertas en MongoDB (alertas_temperatura)...")

try:
    for msg in consumer:
        alerta = msg.value
        coleccion.insert_one(alerta.copy())
        print(f"[Insertado en MongoDB] {alerta}")
except KeyboardInterrupt:
    print("\nConsumidor MongoDB detenido.")
finally:
    consumer.close()
    client.close()
