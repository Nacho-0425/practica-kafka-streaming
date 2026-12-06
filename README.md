# Pipeline de Streaming en Tiempo Real: Apache Kafka, MongoDB y PySpark

Proyecto práctico de procesamiento de telemetría IoT en tiempo real utilizando Apache Kafka (en modo KRaft), MongoDB para persistencia documental y Apache Spark Structured Streaming para análisis continuo.

## Estructura del Proyecto

```text
Kafka/
├── docker-compose.yml              # Infraestructura de Kafka (KRaft) y MongoDB
├── README.md                       # Documentación e instrucciones de ejecución
├── Actividad_1/
│   ├── productor_iot.py            # Simulador de sensores hacia 'telemetria-iot'
│   └── consumidor_iot.py           # Enriquecimiento de datos y carga a MongoDB
├── Actividad_2/
│   ├── productor_sensor.py         # Emisión continua hacia 'telemetria-bruta'
│   ├── filtro_alertas.py           # Filtrado de temperaturas > 30°C hacia 'alertas-criticas'
│   └── consumidor_mongodb.py       # Persistencia de alertas críticas en MongoDB
└── Actividad_3/
    ├── spark_conteo.py             # Conteo acumulado por sensor (Structured Streaming)
    └── spark_ventana.py            # Temperatura media en ventanas deslizantes (30s / 10s)