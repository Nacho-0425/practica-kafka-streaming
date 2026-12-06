import json
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    group_id='grupo-filtro-alertas',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Filtro de alertas activo (> 30°C)...")
for mensaje in consumer:
    dato = mensaje.value
    if dato["temperatura"] > 30.0:
        producer.send('alertas-criticas', value=dato)
        producer.flush()
        print(f"[ALERTA ENVIADA] {dato}")
    else:
        print(f"[Descartado] Temp normal: {dato['temperatura']}°C")