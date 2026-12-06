import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensores = ["S-01", "S-02", "S-03", "S-04"]

print("Iniciando emisión de telemetría bruta...")
try:
    while True:
        mensaje = {
            "sensor_id": random.choice(sensores),
            "temperatura": round(random.uniform(15.0, 38.0), 2),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        producer.send('telemetria-bruta', value=mensaje)
        print(f"Emitido: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("Emisión detenida.")
finally:
    producer.close()