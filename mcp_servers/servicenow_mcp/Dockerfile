FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt

RUN pip install --no-cache-dir -r requirements.txt

COPY server.py /app/server.py

COPY servicenow_adapter.py /app/servicenow_adapter.py

ENV UNIFIED_OPERATIONS_ROOT=/project/Unified_Operations

CMD ["python", "/app/server.py"]