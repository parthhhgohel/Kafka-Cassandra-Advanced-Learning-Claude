FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Install system dependencies
# libev-dev: required by some Cassandra drivers
# build-essential: required for compiling C extensions
RUN apt-get update && apt-get install -y \
    build-essential \
    libev-dev \
    libssl-dev \
    curl \
    netcat-traditional \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first (Docker cache optimization)
COPY requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# Copy project
COPY . .

# Copy and set permissions on entrypoint script
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

EXPOSE 8000

ENTRYPOINT ["/entrypoint.sh"]
