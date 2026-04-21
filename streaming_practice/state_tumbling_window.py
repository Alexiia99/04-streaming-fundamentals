import time
import json
import os
from confluent_kafka.avro import AvroConsumer
from confluent_kafka.avro.serializer import SerializerError

conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'streaming-group-5',
    'auto.offset.reset': 'latest',
    'schema.registry.url': 'http://localhost:8081'
}

consumer = AvroConsumer(conf)
consumer.subscribe(['iot_events'])

STATE_FILE = "window_state.json"
WINDOW_SIZE = 30

# Cargar estado al inicio si existe
if os.path.exists(STATE_FILE):
    with open(STATE_FILE, "r") as f:
        # Las claves JSON son siempre strings → convertir a int
        window_state = {int(k): v for k, v in json.load(f).items()}
    print(f"✅ Estado recuperado desde {STATE_FILE}: {len(window_state)} ventanas cargadas")
    for ws, data in window_state.items():
        print(f"   Ventana {ws}: sum={data['sum']:.1f}, count={data['count']}")
else:
    window_state = {}
    print("ℹ️  No hay estado previo. Empezando desde cero.")

last_save_time = time.time()
print("\nConsumidor iniciado. Esperando mensajes...\n")

try:
    while True:
        try:
            msg = consumer.poll(1.0)

            if msg is None:
                current_time = int(time.time())

                # Cerrar ventanas expiradas
                windows_to_process = [ws for ws in window_state if ws + WINDOW_SIZE < current_time]
                if windows_to_process:
                    windows_to_process.sort()
                    for window_start in windows_to_process:
                        data = window_state.pop(window_start)
                        avg_temp = data['sum'] / data['count']
                        print(f"\n{'='*50}")
                        print(f"  RESULTADO VENTANA [{window_start} → {window_start + WINDOW_SIZE}]")
                        print(f"  Temperatura media: {avg_temp:.2f}°C ({data['count']} eventos)")
                        print(f"{'='*50}\n")

                # Guardar estado periódicamente cada 5 segundos
                if time.time() - last_save_time > 5:
                    with open(STATE_FILE, "w") as f:
                        json.dump(window_state, f)
                    print(f"🌼 Estado guardado en disco ({len(window_state)} ventanas activas)")
                    last_save_time = time.time()
                continue

            if msg.error():
                print(f"Error: {msg.error()}")
                continue

            event_time_unix = msg.value().get('event_time') // 1000
            temperature = msg.value().get('temperature')

            window_start_time = (event_time_unix // WINDOW_SIZE) * WINDOW_SIZE

            if window_start_time not in window_state:
                window_state[window_start_time] = {'sum': 0.0, 'count': 0}

            window_state[window_start_time]['sum'] += temperature
            window_state[window_start_time]['count'] += 1

            print(f"Evento → ventana [{window_start_time}, {window_start_time + WINDOW_SIZE}): "
                  f"Temp={temperature:.1f}°C | "
                  f"count={window_state[window_start_time]['count']}")

        except SerializerError as e:
            print(f"Error de deserialización: {e}")
        except KeyboardInterrupt:
            break

finally:
    # Guardar estado una última vez al salir
    with open(STATE_FILE, "w") as f:
        json.dump(window_state, f)
    print(f"\n🌸 Estado final guardado en {STATE_FILE}")
    consumer.close()
    print("Consumidor detenido.")