import json
import os
from kafka import KafkaConsumer

os.makedirs('evidencias', exist_ok=True)
log_path = 'evidencias/alertas_detectadas.log'

consumer = KafkaConsumer(
    'telemetria-frio',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-alertas-frio',
    auto_offset_reset='earliest',
    enable_auto_commit=False,
    key_deserializer=lambda k: k.decode('utf-8') if k else None,
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print("Consumidor activo en 'grupo-alertas-frio'. Esperando telemetría... (Ctrl+C para detener)\n")

try:
    with open(log_path, 'a', encoding='utf-8') as log_file:
        for msg in consumer:
            datos = msg.value
            vehiculo = msg.key
            temp = datos.get('temp_c')

            print(f"[Partición {msg.partition} | Offset {msg.offset}] Vehículo: {vehiculo} | Temp: {temp}°C")

            if temp > -18.0:
                alerta_str = (f"ALERTA FRÍO | Partición: {msg.partition} | Offset: {msg.offset} | "
                              f"Datos: {json.dumps(datos)}")
                print(f"  >>> ⚠️  {alerta_str}")
                log_file.write(alerta_str + "\n")
                log_file.flush()

            # Confirmación manual tras procesar y guardar (at-least-once)
            consumer.commit()

except KeyboardInterrupt:
    print("\nConsumidor detenido manualmente.")
finally:
    consumer.close()