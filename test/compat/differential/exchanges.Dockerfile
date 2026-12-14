FROM python:3.12-slim
# rabbitmq-amqp-python-client's python-qpid-proton dependency compiles a C extension.
RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev libssl-dev pkg-config \
 && pip install --no-cache-dir pika==1.3.2 paho-mqtt==2.1.0 rabbitmq-amqp-python-client==1.0.2 \
 && apt-get purge -y gcc libc6-dev pkg-config && rm -rf /var/lib/apt/lists/*
COPY exchanges_diff.py /test.py
CMD ["python", "/test.py"]
