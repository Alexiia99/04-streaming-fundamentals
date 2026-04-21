import time
from confluent_kafka.avro import AvroConsumer
from confluent_kafka.avro.serializer import SerializerError

conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'streaming-group-3',
    'auto.offset.reset': 'earliest',
    'schema.registry.url': 'http://localhost:8081'
}

consumer = AvroConsumer(conf)
consumer.subscribe(['iot_events'])

print("Consumidor iniciado. Esperando mensajes...")

# Diccionario para guardar el estado de las ventanas
# Ejemplo: {1712000010: {'sum': 150.0, 'count': 2}, ...}
window_state = {}
WINDOW_SIZE = 30  # Tamaño de la ventana en segundos

try:
    while True:
        try:
            msg = consumer.poll(1.0)

            if msg is None:
                # Sin mensajes: comprobamos si hay ventanas que cerrar
                current_time = int(time.time())
                windows_to_process = []

                for window_start, data in window_state.items():
                    # Una ventana se cierra cuando su tiempo de fin ya ha pasado
                    if window_start + WINDOW_SIZE < current_time:
                        windows_to_process.append(window_start)

                if windows_to_process:
                    windows_to_process.sort()
                    for window_start in windows_to_process:
                        data = window_state.pop(window_start)
                        avg_temp = data['sum'] / data['count']
                        window_end = window_start + WINDOW_SIZE
                        print(f"\n{'='*50}")
                        print(f"  RESULTADO VENTANA [{window_start} → {window_end}]")
                        print(f"  Temperatura media: {avg_temp:.2f}°C")
                        print(f"  Eventos procesados: {data['count']}")
                        print(f"{'='*50}\n")
                continue

            if msg.error():
                print(f"Error: {msg.error()}")
                continue

            # event_time viene en milisegundos → convertir a segundos
            event_time_unix = msg.value().get('event_time') // 1000
            temperature = msg.value().get('temperature')

            # 1. Calcula a qué ventana pertenece este evento
            #    División entera: ventana de 0-29s empieza en 0, de 30-59s en 30, etc.
            window_start_time = (event_time_unix // WINDOW_SIZE) * WINDOW_SIZE

            # 2. Actualiza el estado de esa ventana
            if window_start_time not in window_state:
                window_state[window_start_time] = {'sum': 0.0, 'count': 0}

            window_state[window_start_time]['sum'] += temperature
            window_state[window_start_time]['count'] += 1

            print(f"Evento → ventana [{window_start_time}, {window_start_time + WINDOW_SIZE}): "
                  f"Máquina={msg.value()['machine_id']}, "
                  f"Temp={temperature:.1f}°C | "
                  f"Estado ventana: sum={window_state[window_start_time]['sum']:.1f}, "
                  f"count={window_state[window_start_time]['count']}")

        except SerializerError as e:
            print(f"Error de deserialización: {e}")
        except KeyboardInterrupt:
            break

finally:
    consumer.close()
    print("\nConsumidor detenido.")