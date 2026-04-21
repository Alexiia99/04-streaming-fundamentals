import time
from confluent_kafka.avro import AvroConsumer
from confluent_kafka.avro.serializer import SerializerError

conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'streaming-group-2',
    'auto.offset.reset': 'earliest',
    'schema.registry.url': 'http://localhost:8081'
}

consumer = AvroConsumer(conf)
consumer.subscribe(['iot_events'])

print("Consumidor iniciado. Esperando mensajes...")

# Variable para guardar el máximo event_time visto (nuestro "watermark" manual)
max_event_time = 0

try:
    while True:
        try:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                print(f"Error: {msg.error()}")
                continue

            event_time_unix = msg.value().get('event_time')

            # 1. Comprueba si el evento actual es un "late event"
            #    Un evento es tardío si su event_time es MENOR que el max_event_time visto
            is_late = event_time_unix < max_event_time

            # 2. Actualiza el max_event_time
            max_event_time = max(max_event_time, event_time_unix)

            # 3. Imprime el resultado indicando si es tardío
            late_str = "⚠️  [LATE EVENT]" if is_late else "           ✅  "
            print(f"{late_str} Máquina: {msg.value()['machine_id']}, "
                  f"Event Time: {event_time_unix}, "
                  f"Max Event Time Visto: {max_event_time}, "
                  f"Diferencia: {max_event_time - event_time_unix} ms")

        except SerializerError as e:
            print(f"Error de deserialización: {e}")
        except KeyboardInterrupt:
            break

finally:
    consumer.close()
    print("\nConsumidor detenido.")