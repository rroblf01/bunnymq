FROM python:3.12-slim
RUN pip install --no-cache-dir paho-mqtt==2.1.0 pika==1.3.2
COPY streams_diff.py /test.py
CMD ["python", "/test.py"]
