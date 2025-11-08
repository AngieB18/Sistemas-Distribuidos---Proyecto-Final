import pika, json, logging                                         # Import pika, json and logging modules - Importa los módulos pika, json y logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")  # Configure logging format and level - Configura el formato y nivel del registro

RABBITMQ_HOST = "rabbitmq"                                         # RabbitMQ host name - Nombre del host de RabbitMQ
EXCHANGE_TOPIC = "live_updates"                                    # Exchange name for live updates - Nombre del exchange para actualizaciones en vivo

connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))  # Create connection to RabbitMQ - Crea la conexión a RabbitMQ
channel = connection.channel()                                     # Create communication channel - Crea el canal de comunicación
channel.exchange_declare(exchange=EXCHANGE_TOPIC, exchange_type="topic")  # Declare topic exchange - Declara un exchange de tipo "topic"

result = channel.queue_declare(queue="", exclusive=True)           # Declare a temporary exclusive queue - Declara una cola temporal exclusiva
queue_name = result.method.queue                                   # Get the generated queue name - Obtiene el nombre generado de la cola
channel.queue_bind(exchange=EXCHANGE_TOPIC, queue=queue_name, routing_key="score.*")  # Bind queue to exchange with routing key - Asocia la cola al exchange con la clave de enrutamiento

def callback(ch, method, properties, body):                        # Define callback function for messages - Define la función callback para los mensajes
    data = json.loads(body)                                        # Parse JSON message body - Analiza el cuerpo del mensaje JSON
    logging.info(f"🏟️ DASHBOARD UPDATE: Match {data['match_id']} -> {data['home']} - {data['away']}")  # Log match update - Registra la actualización del partido

channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)  # Consume messages automatically - Consume los mensajes automáticamente
logging.info("Listening for score updates...")                     # Log that listener is running - Registra que el oyente está activo
channel.start_consuming()                                          # Start consuming messages - Comienza a consumir mensajes
