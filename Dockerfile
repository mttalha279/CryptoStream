FROM python:3.15-slim

# Python runtime configuration
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PIP_NO_CACHE_DIR=1

# Application directory
WORKDIR /app

# Install Python dependencies
COPY requirements.txt .

RUN python -m pip install --no-cache-dir -r requirements.txt

# Copy application modules
COPY config.py .
COPY ingestor/ ./ingestor/
COPY worker/ ./worker/
COPY database/ ./database/
COPY messaging/ ./messaging/
COPY streaming/ ./streaming/
COPY monitoring/ ./monitoring/
COPY api/ ./api/

# Create runtime directories
RUN mkdir -p /app/staging/raw /app/staging/inbox

# Default worker command
CMD ["python", "-m", "messaging.consumer"]