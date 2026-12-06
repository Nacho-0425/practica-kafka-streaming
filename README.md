# Práctica: Streaming en Tiempo Real con Apache Kafka, MongoDB y PySpark

Implementación de pipelines de procesamiento de telemetría IoT en tiempo real utilizando Apache Kafka (KRaft), MongoDB y Apache Spark Structured Streaming.

## Descripción de los Scripts

### Actividad 1: Ingestión, Enriquecimiento y Persistencia
* **`Actividad_1/productor_iot.py`**: Simula sensores IoT generando lecturas aleatorias de temperatura (entre 15.0 °C y 38.0 °C) cada 2 segundos y las envía en formato JSON al topic `telemetria-iot`.
* **`Actividad_1/consumidor_iot.py`**: Consume los mensajes de `telemetria-iot`, enriquece cada lectura agregando la ubicación física del sensor, el responsable asignado y un timestamp, y almacena el documento resultante en MongoDB (`invernadero_db.telemetria_enriquecida`).

### Actividad 2: Pipeline Multi-Topic y Filtrado de Alertas
* **`Actividad_2/productor_sensor.py`**: Emite lecturas crudas de temperatura cada segundo con su marca de tiempo hacia el topic `telemetria-bruta`.
* **`Actividad_2/filtro_alertas.py`**: Lee el flujo continuo desde `telemetria-bruta`, filtra únicamente las lecturas con temperatura crítica (`> 30 °C`) y las publica en el topic `alertas-criticas`.
* **`Actividad_2/consumidor_mongodb.py`**: Escucha el topic `alertas-criticas` y persiste todas las alertas recibidas en MongoDB (`invernadero_db.alertas_temperatura`).

### Actividad 3: Analítica en Tiempo Real con Spark Structured Streaming
* **`Actividad_3/spark_conteo.py`**: Se conecta al topic `alertas-criticas` mediante Structured Streaming y calcula el conteo acumulado de alertas por cada `sensor_id`, mostrando la tabla actualizada en consola cada 5 segundos.
* **`Actividad_3/spark_ventana.py`**: Procesa el flujo de `alertas-criticas` utilizando marcas de agua (`watermarks`) y ventanas deslizantes de 30 segundos con desplazamiento cada 10 segundos para calcular la temperatura media por sensor en tiempo real.

---

## Ejecución Rápida

1. **Levantar contenedores:**
   ```bash
   docker compose up -d