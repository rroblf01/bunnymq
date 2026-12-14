FROM python:3.13-slim
RUN pip install --no-cache-dir pika==1.3.2
WORKDIR /app
COPY migrate.py .
RUN useradd --create-home migrate
USER migrate
ENTRYPOINT ["python", "migrate.py"]
