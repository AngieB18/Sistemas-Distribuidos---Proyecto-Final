import json, logging                                         # Import json and logging modules - Importa los módulos json y logging
from kafka import KafkaConsumer                              # Import KafkaConsumer from kafka - Importa KafkaConsumer desde kafka

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")  # Configure basic logging - Configura el registro básico

KAFKA_BROKER = "kafka:29092"                                # Kafka broker address - Dirección del broker de Kafka
TOPIC = "match_events"                                      # Kafka topic name - Nombre del tema de Kafka

consumer = KafkaConsumer(                                   # Create Kafka consumer - Crea el consumidor de Kafka
    TOPIC,                                                  # Topic to subscribe to - Tema al que se suscribe
    bootstrap_servers=[KAFKA_BROKER],                       # Kafka broker list - Lista de brokers de Kafka
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),  # Deserialize message values - Deserializa los valores del mensaje
    key_deserializer=lambda k: k.decode("utf-8"),                # Deserialize message keys - Deserializa las claves del mensaje
    group_id="archiver_group"                               # Consumer group ID - ID del grupo de consumidores
)

for msg in consumer:                                        # Iterate over messages from Kafka - Itera sobre los mensajes de Kafka
    event = msg.value                                       # Get message value (event data) - Obtiene el valor del mensaje (datos del evento)
    logging.info(f"🗄️ Archiving event: {event}")            # Log archived event - Registra el evento archivado
