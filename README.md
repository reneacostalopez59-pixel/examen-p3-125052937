# Actividades de Apache Kafka y Spark Structured Streaming

Pipeline de mensajería y procesamiento en tiempo real con Apache Kafka, MongoDB y PySpark Structured Streaming sobre sensores IoT de temperatura.

## Estructura del repositorio

### Actividad 1: Enriquecimiento de datos en vuelo
- **`productor_iot.py`**: envía cada 2 segundos un evento JSON (`sensor_id`, `temperatura`) al topic `telemetria-iot`.
- **`consumidor_iot.py`**: consume de `telemetria-iot`, enriquece cada lectura con `ubicacion`, `responsable` y `timestamp`, y la inserta en la colección `telemetria_enriquecida` de MongoDB.

### Actividad 2: Pipeline de dos topics
- **`productor_sensor.py`**: genera telemetría cada segundo (`sensor_id`, `temperatura`, `timestamp`) hacia el topic `telemetria-bruta`.
- **`filtro_alertas.py`**: actúa como consumidor y productor; lee de `telemetria-bruta`, descarta lecturas menores o iguales a 30 °C y reenvía únicamente las alertas con `temperatura > 30` al topic `alertas-criticas`.
- **`consumidor_mongodb.py`**: consume exclusivamente de `alertas-criticas` e inserta los documentos en la colección `alertas_temperatura` de MongoDB.

### Actividad 3: Análisis con Spark Structured Streaming
- **`spark_conteo.py`**: lee en streaming desde `alertas-criticas` y calcula el conteo acumulado de alertas por `sensor_id` cada 5 segundos (`outputMode("complete")`).
- **`spark_ventana.py`**: convierte el `timestamp` del evento, aplica un watermark de 30 segundos y calcula la temperatura media por sensor en ventanas deslizantes de 30 segundos actualizadas cada 10 segundos (`outputMode("update")`).

## Ejecución rápida

1. Instalar dependencias de Python:

```bash
pip install kafka-python-ng pymongo
```

2. Crear los topics `telemetria-iot`, `telemetria-bruta` y `alertas-criticas` en el bróker de Kafka.

3. Ejecutar los scripts de Python en terminales paralelas según la actividad:
   - **Actividad 1**: `consumidor_iot.py` y `productor_iot.py`.
   - **Actividad 2**: `consumidor_mongodb.py`, `filtro_alertas.py` y `productor_sensor.py`.

4. Para la **Actividad 3**, mantener activos `productor_sensor.py` y `filtro_alertas.py`, y lanzar los scripts de PySpark con el conector de Kafka:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_conteo.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_ventana.py
```