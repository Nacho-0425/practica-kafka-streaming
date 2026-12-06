import json
from kafka import KafkaConsumer
from pymongo import MongoClient

mongo_client = MongoClient("mongodb://localhost:27017/")
db = mongo_client["invernadero_db"]
coleccion = db["alertas_temperatura"]

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    group_id='grupo-guardado-alertas',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Escuchando alertas críticas para guardar en MongoDB...")
for mensaje in consumer:
    alerta = mensaje.value
    coleccion.insert_one(alerta)
    print(f"Alerta persistida en Mongo: {alerta}")