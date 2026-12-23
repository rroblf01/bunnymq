FROM python:3.13-alpine
RUN pip install --no-cache-dir pika==1.3.2
COPY smoke.py /smoke.py
ENTRYPOINT ["python", "/smoke.py"]
