import pika, logging                                         # Import pika and logging modules - Importa los módulos pika y logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")  # Configure logging format and level - Configura el formato y nivel del registro

RABBITMQ_HOST = "rabbitmq"                                   # RabbitMQ host name - Nombre del host de RabbitMQ
EXCHANGE_FANOUT = "live_alerts"                              # Fanout exchange name - Nombre del exchange tipo "fanout"

connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))  # Create connection to RabbitMQ - Crea la conexión con RabbitMQ
channel = connection.channel()                               # Create communication channel - Crea el canal de comunicación
channel.exchange_declare(exchange=EXCHANGE_FANOUT, exchange_type="fanout")  # Declare fanout exchange - Declara el exchange tipo fanout

result = channel.queue_declare(queue="", exclusive=True)      # Declare temporary exclusive queue - Declara una cola temporal exclusiva
queue_name = result.method.queue                              # Get generated queue name - Obtiene el nombre generado de la cola
channel.queue_bind(exchange=EXCHANGE_FANOUT, queue=queue_name) # Bind queue to fanout exchange - Asocia la cola al exchange fanout

def callback(ch, method, properties, body):                   # Define callback function for messages - Define la función callback para los mensajes
    logging.info(f"📲 PUSH NOTIFICATION: {body.decode()}")     # Log received alert as push notification - Registra la alerta recibida como notificación push

channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)  # Consume messages automatically - Consume los mensajes automáticamente
logging.info("Listening for alerts...")                       # Log listener start message - Registra el inicio del oyente
channel.start_consuming()                                     # Start consuming messages - Comienza a consumir mensajes
