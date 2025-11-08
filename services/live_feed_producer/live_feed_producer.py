import json, time, random, logging                           # Import json, time, random, and logging modules - Importa los módulos json, time, random y logging
from kafka import KafkaProducer                              # Import KafkaProducer from kafka - Importa KafkaProducer desde kafka

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")  # Configure logging format and level - Configura el formato y nivel del registro

KAFKA_BROKER = "kafka:29092"                                 # Kafka broker address - Dirección del broker de Kafka
TOPIC = "match_events"                                       # Kafka topic name - Nombre del tema de Kafka

producer = KafkaProducer(                                    # Create Kafka producer - Crea el productor de Kafka
    bootstrap_servers=KAFKA_BROKER,                          # Kafka broker list - Lista de brokers de Kafka
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),  # Serialize values to JSON - Serializa los valores a JSON
    key_serializer=lambda k: k.encode("utf-8"),                # Serialize keys to UTF-8 - Serializa las claves en UTF-8
)

MATCH_ID = "123"                                             # Match identifier - Identificador del partido
EVENT_TYPES = ["KICKOFF", "FOUL", "GOAL", "VAR_CHECK", "GOAL_ANNULLED", "MATCH_END"]  # List of possible event types - Lista de tipos de eventos posibles

goals = []  # To keep track of goal IDs for annulment         # Para llevar el registro de los IDs de goles para posibles anulaciones

def send_event(event):                                       # Define function to send event - Define la función para enviar un evento
    producer.send(                                           # Send event to Kafka - Envía el evento a Kafka
        TOPIC,                                               # Topic name - Nombre del tema
        key=MATCH_ID,                                        # Event key (match ID) - Clave del evento (ID del partido)
        value=event                                          # Event data - Datos del evento
    )
    logging.info(f"Sent event: {event}")                     # Log the sent event - Registra el evento enviado

def main():                                                  # Define main function - Define la función principal
    logging.info("Starting live feed producer...")           # Log startup message - Registra el mensaje de inicio
    while True:                                              # Infinite loop for event generation - Bucle infinito para generar eventos
        event_type = random.choice(EVENT_TYPES[:-1])         # Randomly select an event type (excluding MATCH_END) - Selecciona aleatoriamente un tipo de evento (sin incluir MATCH_END)
        event = {                                            # Create event dictionary - Crea un diccionario para el evento
            "match_id": MATCH_ID,                            # Match ID - ID del partido
            "event_type": event_type,                        # Event type - Tipo de evento
            "timestamp": time.time(),                        # Timestamp of event - Marca de tiempo del evento
        }

        if event_type == "GOAL":                             # If event is a goal - Si el evento es un gol
            event_id = f"evt_g{random.randint(100,999)}"     # Generate unique event ID - Genera un ID único para el evento
            event["event_id"] = event_id                     # Add event ID to event data - Agrega el ID al evento
            event["team"] = random.choice(["home", "away"])  # Randomly select team - Selecciona aleatoriamente el equipo
            goals.append(event_id)                           # Store goal ID for possible annulment - Guarda el ID del gol para posible anulación
            send_event(event)                                # Send the goal event - Envía el evento de gol

            # After 20s, maybe annul this goal               # Después de unos segundos, tal vez anular el gol
            if random.random() < 0.5:                        # 50% chance to annul - Probabilidad del 50% de anular
                time.sleep(5)                                # Wait 5 seconds before annulling - Espera 5 segundos antes de anular
                annul_event = {                              # Create annulment event - Crea el evento de anulación
                    "match_id": MATCH_ID,                    # Match ID - ID del partido
                    "event_type": "GOAL_ANNULLED",           # Event type (goal annulled) - Tipo de evento (gol anulado)
                    "annuls_event_id": event_id              # Reference to the annulled goal ID - Referencia al ID del gol anulado
                }
                send_event(annul_event)                      # Send annulment event - Envía el evento de anulación

        else:                                                # Otherwise, send other event types - En otro caso, envía otros tipos de eventos
            send_event(event)                                # Send the generated event - Envía el evento generado
        time.sleep(random.randint(3, 7))                     # Wait randomly between 3–7 seconds - Espera aleatoriamente entre 3 y 7 segundos

if __name__ == "__main__":                                   # Entry point check - Verificación del punto de entrada
    main()                                                   # Run the main function - Ejecuta la función principal
