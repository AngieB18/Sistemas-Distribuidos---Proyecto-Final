import pika, logging                                        # Import pika and logging modules - Importa los módulos pika y logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")  # Configure logging format and level - Configura el formato y nivel del registro

RABBITMQ_HOST = "rabbitmq"                                  # RabbitMQ host name - Nombre del host de RabbitMQ
QUEUE = "betting_commands"                                  # Queue name for betting commands - Nombre de la cola para comandos de apuestas

connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))  # Create connection to RabbitMQ - Crea la conexión a RabbitMQ
channel = connection.channel()                              # Create channel for communication - Crea el canal de comunicación
channel.queue_declare(queue=QUEUE)                          # Declare the queue in RabbitMQ - Declara la cola en RabbitMQ

def callback(ch, method, properties, body):                 # Define callback function for messages - Define la función de callback para los mensajes
    logging.info(f"🎰 BETTING SYSTEM: {body.decode()}")     # Log received betting command - Registra el comando de apuestas recibido

channel.basic_consume(queue=QUEUE, on_message_callback=callback, auto_ack=True)  # Consume messages automatically - Consume los mensajes automáticamente
logging.info("Betting worker running...")                   # Log that worker is running - Registra que el trabajador está en ejecución
channel.start_consuming()                                   # Start consuming messages - Comienza a consumir mensajes

