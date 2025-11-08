# Use a lightweight Python 3.11 image - Usa una imagen ligera de Python 3.11
FROM python:3.11-slim

# Set /app as the working directory - Establece /app como el directorio de trabajo
WORKDIR /app

# Copy the requirements file to the container - Copia el archivo de requisitos al contenedor
COPY requirements.txt .

# Install dependencies without caching - Instala las dependencias sin usar caché
RUN pip install --no-cache-dir -r requirements.txt

# Copy all project files into the container - Copia todos los archivos del proyecto dentro del contenedor
COPY . .

# Run the main Python service - Ejecuta el servicio principal de Python
CMD ["python", "betting_suspension_service.py"]

