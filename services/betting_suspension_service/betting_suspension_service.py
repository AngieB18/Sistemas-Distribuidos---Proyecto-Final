import json, logging                            # Import JSON and logging modules - Importa los módulos JSON y logging
from kafka import KafkaConsumer                 # Import KafkaConsumer from kafka - Importa KafkaConsumer desde kafka
import pika                                     # Import pika for RabbitMQ - Importa pika para usar RabbitMQ

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")  # Configure basic logging - Configura el registro básico

KAFKA_BROKER = "kafka:29092"                   # Kafka broker address - Dirección del broker de Kafka
TOPIC = "match_events"                         # Kafka topic name - Nombre del tema de Kafka
RABBITMQ_HOST = "rabbitmq"                     # RabbitMQ host name - Nombre del host de RabbitMQ
QUEUE = "betting_commands"                     # RabbitMQ queue name - Nombre de la cola de RabbitMQ

connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))  # Create connection to RabbitMQ - Crea la conexión con RabbitMQ
channel = connection.channel()                 # Create channel for communication - Crea un canal de comunicación
channel.queue_declare(queue=QUEUE)             # Declare queue in RabbitMQ - Declara la cola en RabbitMQ

consumer = KafkaConsumer(                      # Create Kafka consumer - Crea el consumidor de Kafka
    TOPIC,                                     # Topic to subscribe to - Tema al que se suscribe
    bootstrap_servers=[KAFKA_BROKER],          # Kafka broker list - Lista de brokers de Kafka
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),  # Deserialize message values - Deserializa los valores del mensaje
    key_deserializer=lambda k: k.decode("utf-8"),                 # Deserialize message keys - Deserializa las claves del mensaje
    group_id="betting_group"                   # Consumer group ID - ID del grupo de consumidores
)

def handle_event(event):                       # Define event handler function - Define la función que maneja eventos
    etype = event["event_type"]                # Get event type - Obtiene el tipo de evento
    match_id = event["match_id"]               # Get match ID - Obtiene el ID del partido

    if etype in ["GOAL", "VAR_CHECK"]:         # If event is goal or VAR check - Si el evento es gol o revisión VAR
        cmd = f"SUSPEND_BETS for match {match_id}"  # Create suspend command - Crea el comando para suspender apuestas
    elif etype in ["GOAL_ANNULLED", "MATCH_CONTINUES"]:  # If goal annulled or match continues - Si el gol se anula o el partido continúa
        cmd = f"RESUME_BETS for match {match_id}"        # Create resume command - Crea el comando para reanudar apuestas
    else:                                     # Otherwise do nothing - En otro caso, no hacer nada
        return

    channel.basic_publish(exchange="", routing_key=QUEUE, body=cmd)  # Publish command to RabbitMQ - Publica el comando en RabbitMQ
    logging.info(f"Sent betting command: {cmd}")                     # Log sent command - Registra el comando enviado

for msg in consumer:                          # Iterate over Kafka messages - Itera sobre los mensajes de Kafka
    handle_event(msg.value)                   # Handle each received event - Maneja cada evento recibido
