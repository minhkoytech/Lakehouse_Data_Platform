# Wallet traffic generator and the connector registration script.
FROM python:3.12.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY generator.py register_connector.py evaluate_fraud.py ./
COPY connectors/ connectors/

USER nobody
CMD ["python", "generator.py"]
