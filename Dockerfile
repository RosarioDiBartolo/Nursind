FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/core ./src/core
COPY src/api ./src/api
COPY src/scripts ./src/scripts
COPY pipeline.schema.json pipeline.example.json ./
COPY pyproject.toml .
RUN pip install --no-cache-dir --no-deps -e . && useradd --create-home --uid 10001 nursind && mkdir -p /data/runs /data/state && chown -R nursind:nursind /data
USER nursind
EXPOSE 8765
ENV NURSIND_RUNS=/data/runs NURSIND_STATE_DIR=/data/state NURSIND_HOST=0.0.0.0
CMD ["nursind", "serve"]
