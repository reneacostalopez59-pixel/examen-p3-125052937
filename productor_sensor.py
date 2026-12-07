import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

KAFKA_SERVER = "localhost:9092"
TOPIC = "telemetria-bruta"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Enviando telemetría bruta a '{TOPIC}' cada 1 segundo... (Ctrl+C para detener)")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(SENSORES),
            "temperatura": round(random.uniform(15.0, 38.0), 1),
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        producer.send(TOPIC, value=mensaje)
        producer.flush()
        print(f"[Bruto] {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\nProductor detenido.")
finally:
    producer.close()
