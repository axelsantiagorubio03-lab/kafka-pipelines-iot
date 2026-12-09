# Pipelines de Datos en Tiempo Real con Apache Kafka, MongoDB y Spark

Práctica de procesamiento de flujos de eventos en tiempo real simulando una red de sensores IoT de temperatura en un invernadero.

## Requisitos e Infraestructura
* **Apache Kafka (modo KRaft)** corriendo en `localhost:9092` (Topics: `telemetria-iot`, `telemetria-bruta`, `alertas-criticas`).
* **MongoDB** corriendo en `localhost:27017` (Base de datos: `invernadero`).
* **Python 3** con `kafka-python-ng`, `pymongo` y `pyspark==3.5.0`.
* **Java 17** configurado para la ejecución de Spark Structured Streaming.

---

## Estructura y Descripción de los Scripts

### Actividad 1: Enriquecimiento de Datos en Vuelo
* `Actividad 1/productor_iot.py`: Simula 4 sensores IoT (`S-01` a `S-04`) enviando cada 2 segundos su identificador y una temperatura aleatoria (15°C – 38°C) al topic `telemetria-iot`.
* `Actividad 1/consumidor_iot.py`: Lee los eventos desde `telemetria-iot`, los enriquece cruzando el `sensor_id` con su ubicación, responsable y marca de tiempo (`timestamp`), y almacena el documento resultante en la colección `telemetria_enriquecida` de MongoDB.

### Actividad 2: Pipeline Desacoplado de Filtrado de Alertas
* `Actividad 2/productor_sensor.py`: Emite lecturas crudas de temperatura junto con su `timestamp` cada segundo hacia el topic `telemetria-bruta`.
* `Actividad 2/filtro_alertas.py`: Actúa como consumidor y productor simultáneamente; lee de `telemetria-bruta`, descarta las lecturas normales y reenvía únicamente las críticas (`temperatura > 30°C`) al topic `alertas-criticas`.
* `Actividad 2/consumidor_mongodb.py`: Escucha exclusivamente el topic `alertas-criticas` y persiste los eventos críticos en la colección `alertas_temperatura` de MongoDB.

### Actividad 3: Analítica en Tiempo Real con PySpark Structured Streaming
* `Actividad 3/spark_conteo.py`: Se conecta en streaming al topic `alertas-criticas` y calcula el conteo acumulado de alertas generadas por cada sensor, mostrando los resultados en consola cada 5 segundos.
* `Actividad 3/spark_ventana.py`: Procesa el flujo de `alertas-criticas` utilizando *watermarks* y ventanas deslizantes de 30 segundos (actualizadas cada 10 segundos) para calcular la temperatura media por sensor según la hora del evento.

---

## Ejecución Rápida (Demo en Vivo)

1. **Levantar servicios y crear topics:**
   ```bash
   docker compose up -d
   docker start mongodb-clase
