import time
from confluent_kafka.avro import AvroConsumer
from confluent_kafka.avro.serializer import SerializerError

conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'streaming-group-4',
    'auto.offset.reset': 'latest',  # Solo eventos nuevos para ver la asignación en tiempo real
    'schema.registry.url': 'http://localhost:8081'
}

consumer = AvroConsumer(conf)
consumer.subscribe(['iot_events'])

print("Consumidor iniciado. Esperando mensajes...")

window_state = {}
WINDOW_SIZE = 30     # Tamaño de la ventana en segundos
SLIDE_INTERVAL = 10  # Intervalo de deslizamiento en segundos

try:
    while True:
        try:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                continue

            event_time_unix = msg.value().get('event_time') // 1000
            temperature = msg.value().get('temperature')
            machine = msg.value().get('machine_id')

            print(f"\nEvento: máquina={machine}, t={event_time_unix}, Temp={temperature:.1f}°C")

            # 1. Calcula la primera ventana a la que pertenece el evento
            start_of_first_window = ((event_time_unix - WINDOW_SIZE + SLIDE_INTERVAL) // SLIDE_INTERVAL) * SLIDE_INTERVAL

            # 2. Itera para encontrar TODAS las ventanas a las que pertenece
            current_window_start = start_of_first_window
            windows_assigned = 0

            while current_window_start <= event_time_unix:
                if event_time_unix < current_window_start + WINDOW_SIZE:
                    # El evento pertenece a esta ventana
                    if current_window_start not in window_state:
                        window_state[current_window_start] = {'sum': 0.0, 'count': 0}

                    window_state[current_window_start]['sum'] += temperature
                    window_state[current_window_start]['count'] += 1
                    windows_assigned += 1

                    avg = window_state[current_window_start]['sum'] / window_state[current_window_start]['count']
                    print(f"  → Ventana [{current_window_start}, {current_window_start + WINDOW_SIZE})  "
                          f"count={window_state[current_window_start]['count']}  "
                          f"avg_temp={avg:.1f}°C")

                current_window_start += SLIDE_INTERVAL

            print(f"  Total ventanas asignadas: {windows_assigned}")

        except KeyboardInterrupt:
            break

finally:
    consumer.close()
    print("\nConsumidor detenido.")