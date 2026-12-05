FROM python:3.12-slim
RUN pip install --no-cache-dir stomp.py==8.1.0
COPY test.py /test.py
CMD ["python", "/test.py"]
