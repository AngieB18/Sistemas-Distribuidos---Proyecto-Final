import json, logging                                         # Import json and logging modules - Importa los módulos json y logging
from kafka import KafkaConsumer                              # Import KafkaConsumer from kafka - Importa KafkaConsumer desde kafka
import pika                                                  # Import pika for RabbitMQ - Importa pika para usar RabbitMQ

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")  # Configure basic logging - Configura el registro básico

KAFKA_BROKER = "kafka:29092"                                # Kafka broker address - Dirección del broker de Kafka
TOPIC = "match_events"                                      # Kafka topic name - Nombre del tema de Kafka
RABBITMQ_HOST = "rabbitmq"                                  # RabbitMQ host name - Nombre del host de RabbitMQ
EXCHANGE_TOPIC = "live_updates"                             # Topic exchange name - Nombre del exchange tipo "topic"
EXCHANGE_FANOUT = "live_alerts"                             # Fanout exchange name - Nombre del exchange tipo "fanout"

# Connect to RabbitMQ                                         # Conectar con RabbitMQ
connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))  # Create RabbitMQ connection - Crea la conexión con RabbitMQ
channel = connection.channel()                              # Create communication channel - Crea el canal de comunicación
channel.exchange_declare(exchange=EXCHANGE_TOPIC, exchange_type="topic")    # Declare topic exchange - Declara el exchange tipo "topic"
channel.exchange_declare(exchange=EXCHANGE_FANOUT, exchange_type="fanout")  # Declare fanout exchange - Declara el exchange tipo "fanout"

# Connect to Kafka                                            # Conectar con Kafka
consumer = KafkaConsumer(                                   # Create Kafka consumer - Crea el consumidor de Kafka
    TOPIC,                                                  # Topic to subscribe to - Tema al que se suscribe
    bootstrap_servers=[KAFKA_BROKER],                       # Kafka broker list - Lista de brokers de Kafka
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),  # Deserialize JSON messages - Deserializa los mensajes JSON
    key_deserializer=lambda k: k.decode("utf-8"),                # Deserialize message keys - Deserializa las claves del mensaje
    group_id="match_state_group"                            # Consumer group ID - ID del grupo de consumidores
)

match_state = {}  # Keeps the current score per match         # Mantiene el marcador actual por partido
goal_map = {}     # Maps goal event_id to team                # Asocia el ID del gol con el equipo

def update_score(match_id, event):                           # Define score update function - Define la función para actualizar el marcador
    if match_id not in match_state:                          # If match not in state, initialize - Si el partido no está en el estado, inicialízalo
        match_state[match_id] = {"home": 0, "away": 0}       # Initialize home and away scores - Inicializa los marcadores local y visitante

    if event["event_type"] == "GOAL":                        # If event is goal - Si el evento es gol
        team = event.get("team")                             # Get team name - Obtiene el nombre del equipo
        goal_map[event["event_id"]] = team                   # Save goal ID with team - Guarda el ID del gol con el equipo
        match_state[match_id][team] += 1                     # Increase team's score - Incrementa el marcador del equipo
        alert = f"⚽ GOAL for {team.upper()} team!"           # Create goal alert message - Crea el mensaje de alerta de gol
    elif event["event_type"] == "GOAL_ANNULLED":             # If goal annulled - Si el gol es anulado
        annul_id = event.get("annuls_event_id")              # Get annulled event ID - Obtiene el ID del evento anulado
        team = goal_map.get(annul_id)                        # Get team associated to goal - Obtiene el equipo asociado al gol
        if team:                                             # If team found - Si se encuentra el equipo
            match_state[match_id][team] -= 1                 # Decrease team's score - Reduce el marcador del equipo
        alert = "🚨 GOAL ANNULLED BY VAR!"                   # Create annulment alert - Crea la alerta de gol anulado
    else:                                                    # For other events - Para otros eventos
        alert = f"Event: {event['event_type']}"              # Generic event alert - Alerta genérica del evento

    # Publish state update (topic exchange)                  # Publicar actualización de marcador (exchange tipo topic)
    routing_key = f"score.match_{match_id}"                  # Define routing key per match - Define la clave de enrutamiento por partido
    state_msg = json.dumps({                                 # Create JSON state message - Crea el mensaje JSON del estado
        "match_id": match_id,                                # Match ID - ID del partido
        "home": match_state[match_id]["home"],               # Home score - Marcador local
        "away": match_state[match_id]["away"]                # Away score - Marcador visitante
    })
    channel.basic_publish(exchange=EXCHANGE_TOPIC, routing_key=routing_key, body=state_msg)  # Publish score update - Publica la actualización del marcador

    # Publish alert (fanout)                                 # Publicar alerta (exchange tipo fanout)
    channel.basic_publish(exchange=EXCHANGE_FANOUT, routing_key="", body=alert)  # Broadcast alert to all queues - Envía la alerta a todas las colas

    logging.info(f"Updated score {match_state} | Alert: {alert}")  # Log updated score and alert - Registra el marcador actualizado y la alerta

for message in consumer:                                     # Iterate over Kafka messages - Itera sobre los mensajes de Kafka
    event = message.value                                   # Get event data - Obtiene los datos del evento
    match_id = event["match_id"]                            # Get match ID from event - Obtiene el ID del partido del evento
    update_score(match_id, event)                           # Update score and send alerts - Actualiza el marcador y envía alertas
