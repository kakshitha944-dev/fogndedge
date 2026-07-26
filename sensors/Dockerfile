FROM python:3.12-slim
WORKDIR /app
COPY sensors/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY sensors/ .
CMD ["python", "sensor_simulator.py", "--config", "config.yaml"]
