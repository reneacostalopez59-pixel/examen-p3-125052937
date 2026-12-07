import json
from kafka import KafkaConsumer, KafkaProducer

KAFKA_SERVER = "localhost:9092"
TOPIC_ENTRADA = "telemetria-bruta"
TOPIC_SALIDA = "alertas-criticas"
UMBRAL_TEMP = 30.0

consumer = KafkaConsumer(
    TOPIC_ENTRADA,
    bootstrap_servers=[KAFKA_SERVER],
    auto_offset_reset="latest",
    group_id="grupo-filtro-alertas",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Filtrando '{TOPIC_ENTRADA}' -> '{TOPIC_SALIDA}' (solo temp > {UMBRAL_TEMP}°C)...")

try:
    for msg in consumer:
        datos = msg.value
        temp = datos.get("temperatura", 0)

        if temp > UMBRAL_TEMP:
            producer.send(TOPIC_SALIDA, value=datos)
            producer.flush()
            print(f"[ALERTA REENVIADA] {datos}")
        else:
            print(f"[Descartado] {datos['sensor_id']} -> {temp}°C")
except KeyboardInterrupt:
    print("\nFiltro detenido.")
finally:
    consumer.close()
    producer.close()
