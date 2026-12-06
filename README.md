# Arquitectura de Streaming en Tiempo Real con Apache Kafka, MongoDB y PySpark

## Descripción General
Este proyecto implementa una arquitectura completa de ingestión, enrutamiento, persistencia y análisis de eventos en tiempo real simulando una red de sensores IoT en un entorno de invernadero inteligente. 

El flujo de datos integra tres tecnologías fundamentales del ecosistema Big Data:
1. **Apache Kafka (Modo KRaft):** Actúa como el bus de mensajería distribuido de alto rendimiento, eliminando la dependencia de ZooKeeper y gestionando los flujos de eventos mediante *topics* desacoplados.
2. **MongoDB:** Funciona como almacén documental NoSQL para la persistencia de telemetría enriquecida y el registro histórico de anomalías térmicas.
3. **Apache Spark (Structured Streaming):** Procesa los flujos en tiempo real mediante micro-lotes (*micro-batches*), realizando agregaciones con estado y cálculos sobre ventanas deslizantes con tolerancia a eventos tardíos (*watermarks*).

---

## Arquitectura y Flujo de Datos

```text
[Sensores IoT] ---> (Topic: telemetria-iot) ---> [Consumidor Enriquecedor] ---> [MongoDB: telemetria_enriquecida]

[Sensores IoT] ---> (Topic: telemetria-bruta) ---> [Filtro > 30°C] ---> (Topic: alertas-criticas)
                                                                                 |
                                                     +---------------------------+---------------------------+
                                                     |                                                       |
                                                     v                                                       v
                                     [Consumidor Persistencia]                               [Spark Structured Streaming]
                                 [MongoDB: alertas_temperatura]                      (Conteo Acumulado y Ventanas 30s/10s)