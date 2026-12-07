import json
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient

KAFKA_SERVER = "localhost:9092"
MONGO_URI = "mongodb://localhost:27017/"
TOPIC = "telemetria-iot"

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

client = MongoClient(MONGO_URI)
db = client["invernadero_db"]
coleccion = db["telemetria_enriquecida"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[KAFKA_SERVER],
    auto_offset_reset="earliest",
    group_id="grupo-enriquecimiento-iot",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print(f"Escuchando '{TOPIC}' y guardando en MongoDB (telemetria_enriquecida)...")

try:
    for msg in consumer:
        datos = msg.value
        sensor_id = datos["sensor_id"]
        meta = sensores_info.get(
            sensor_id, {"ubicacion": "Desconocida", "responsable": "Sin asignar"}
        )

        documento = {
            "sensor_id": sensor_id,
            "temperatura": datos["temperatura"],
            "ubicacion": meta["ubicacion"],
            "responsable": meta["responsable"],
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }

        coleccion.insert_one(documento)
        print(f"[Guardado] {documento}")
except KeyboardInterrupt:
    print("\nConsumidor detenido.")
finally:
    consumer.close()
    client.close()
