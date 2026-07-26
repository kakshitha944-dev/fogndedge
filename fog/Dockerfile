FROM python:3.12-slim
WORKDIR /app
COPY fog/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY fog/ .
CMD ["python", "fog_node.py"]
