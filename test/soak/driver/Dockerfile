FROM python:3.13-slim
RUN pip install --no-cache-dir pika==1.3.2
WORKDIR /app
COPY soak.py .
RUN useradd --create-home soak
USER soak
ENTRYPOINT ["python", "soak.py"]
