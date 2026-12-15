FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src ./src
COPY pyproject.toml .
RUN pip install --no-cache-dir --no-deps -e . && useradd --create-home --uid 10001 nursind && mkdir /data && chown nursind:nursind /data
USER nursind
EXPOSE 8765
ENV NURSIND_RUNS=/data/runs NURSIND_STATE_DIR=/data/state NURSIND_HOST=0.0.0.0
CMD ["nursind", "serve"]
