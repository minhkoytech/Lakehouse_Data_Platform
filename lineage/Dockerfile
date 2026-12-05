# lineage-init: sends the lineage of the streaming path to Marquez, then exits.
FROM python:3.12.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY emit_static.py streaming.yml ./

USER nobody
CMD ["python", "emit_static.py", "streaming.yml"]
