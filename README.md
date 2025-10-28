
# Importar la biblioteca de cliente de Kafka
from kafka import KafkaProducer
import json
import time

# Configurar el productor
# Reemplaza 'localhost:9092' con la dirección de tu broker Kafka
producer = KafkaProducer(bootstrap_servers=['localhost:9092'],
                          value_serializer=lambda x: json.dumps(x).encode('utf-8'))

# Datos de ejemplo de calidad del aire (podrían provenir de sensores reales)
datos_calidad_aire = [
    {"sensor_id": "sensor001", "timestamp": int(time.time()), "latitud": -74.0060, "longitud": 40.7128, "pm25": 15.2, "o3": 30.5},
    {"sensor_id": "sensor002", "timestamp": int(time.time()), "latitud": -74.0100, "longitud": 40.7200, "pm25": 18.1, "o3": 28.9},
    # ... más datos
]

# Publicar los datos en un "topic" de Kafka llamado "calidad_aire"
for data in datos_calidad_aire:
    print(f"Enviando datos: {data}")
    # El método send() publica el mensaje. El topic es el primer argumento.
    future = producer.send('calidad_aire', value=data)
    # Opcional: esperar a que el mensaje sea enviado
    result = future.get(timeout=60)
    print(f"Mensaje enviado con éxito. Topic: {result.topic}, Partición: {result.partition}, Offset: {result.offset}")

# Cerrar el productor
