# Use Python 3.12
FROM python:3.12-slim

# Environment configuration
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV RUNNING_INSIDE_DOCKER=1

# Working directory
WORKDIR /app

# Copy Splunk MCP source code
COPY . /app

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    iputils-ping \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
RUN pip install --upgrade pip \
    && pip install .

# Start Splunk MCP Server
CMD ["python", "server.py"]