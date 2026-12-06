import json
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient

mongo_client = MongoClient("mongodb://localhost:27017/")
db = mongo_client["invernadero_db"]
coleccion = db["telemetria_enriquecida"]

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"}
}

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    group_id='grupo-enriquecimiento-iot',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Esperando telemetría para enriquecer y guardar en MongoDB...")
for mensaje in consumer:
    dato = mensaje.value
    s_id = dato["sensor_id"]
    
    meta = sensores_info.get(s_id, {"ubicacion": "Desconocida", "responsable": "Sin asignar"})
    documento_final = {
        "sensor_id": s_id,
        "temperatura": dato["temperatura"],
        "ubicacion": meta["ubicacion"],
        "responsable": meta["responsable"],
        "timestamp": datetime.now().isoformat()
    }
    
    coleccion.insert_one(documento_final)
    print(f"Guardado en Mongo: {documento_final}")