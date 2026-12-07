import json
import random
import time
from kafka import KafkaProducer

KAFKA_SERVER = "localhost:9092"
TOPIC = "telemetria-iot"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Enviando telemetría a '{TOPIC}' cada 2 segundos... (Ctrl+C para detener)")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(SENSORES),
            "temperatura": round(random.uniform(15.0, 38.0), 1),
        }
        producer.send(TOPIC, value=mensaje)
        producer.flush()
        print(f"[Enviado] {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("\nProductor detenido.")
finally:
    producer.close()
