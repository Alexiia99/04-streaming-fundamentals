import time
from confluent_kafka.avro import AvroConsumer
from confluent_kafka.avro.serializer import SerializerError

# Configuración del consumidor
conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'streaming-group-1',
    'auto.offset.reset': 'earliest',
    'schema.registry.url': 'http://localhost:8081'
}

consumer = AvroConsumer(conf)
consumer.subscribe(['iot_events'])

print("Consumidor iniciado. Esperando mensajes...")

try:
    while True:
        try:
            msg = consumer.poll(1.0)  # Espera 1 segundo por un mensaje

            if msg is None:
                continue
            if msg.error():
                print(f"Error en el consumidor: {msg.error()}")
                continue

            # 1. Obtén el timestamp del evento del mensaje
            #    El campo se llama 'event_time' y es un timestamp Unix en milisegundos
            event_time_unix = msg.value().get('event_time')

            # 2. Obtén el timestamp actual del sistema (processing time) en milisegundos
            processing_time_unix = int(time.time() * 1000)

            # 3. Calcula la diferencia en milisegundos
            delay = processing_time_unix - event_time_unix

            # 4. Imprime los resultados
            print(f"Máquina: {msg.value()['machine_id']}, "
                  f"Temp: {msg.value()['temperature']:.1f}°C, "
                  f"Event Time: {event_time_unix}, "
                  f"Processing Time: {processing_time_unix}, "
                  f"Retraso: {delay} ms")

        except SerializerError as e:
            print(f"Error de deserialización: {e}")
        except KeyboardInterrupt:
            break

finally:
    consumer.close()
    print("\nConsumidor detenido.")