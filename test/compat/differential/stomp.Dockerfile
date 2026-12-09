FROM python:3.12-slim
RUN pip install --no-cache-dir stomp.py==8.1.0 pika==1.3.2
COPY stomp_diff.py /test.py
CMD ["python", "/test.py"]
