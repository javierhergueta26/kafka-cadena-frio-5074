import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    acks='all',
    key_serializer=lambda k: k.encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic = 'telemetria-frio'
vehiculos = ['CAM-01', 'CAM-02', 'CAM-03', 'CAM-04']
total_mensajes = 60

# Inyectamos 8 anomalías (la tarea exige entre 6 y 10)
indices_anomalos = set(random.sample(range(total_mensajes), 8))
anomalias_emitidas = 0

print("Iniciando emisión de telemetría de flota...\n")

for i in range(total_mensajes):
    vehiculo = vehiculos[i % len(vehiculos)]

    if i in indices_anomalos:
        temp_c = round(random.uniform(-17.5, -14.0), 2)
        anomalias_emitidas += 1
    else:
        temp_c = round(random.uniform(-22.0, -18.5), 2)

    evento = {
        "vehiculo": vehiculo,
        "temp_c": temp_c,
        "lat": round(random.uniform(37.35, 37.42), 4),
        "lon": round(random.uniform(-6.02, -5.95), 4),
        "timestamp_iso": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    }

    future = producer.send(topic, key=vehiculo, value=evento)
    record_metadata = future.get(timeout=10)

    print(f"[{i+1:02d}/{total_mensajes}] Vehículo: {vehiculo} | Temp: {temp_c:>6}°C | "
          f"Partición: {record_metadata.partition} | Offset: {record_metadata.offset}")

    time.sleep(0.5)

producer.flush()
producer.close()
print(f"\n--- RESUMEN FINAL ---")
print(f"Total mensajes enviados: {total_mensajes}")
print(f"Total anomalías emitidas (> -18.0°C): {anomalias_emitidas}")