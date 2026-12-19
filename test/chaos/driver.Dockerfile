FROM python:3.12-slim
RUN pip install --no-cache-dir pika==1.3.2
COPY chaos.py /chaos.py
ENTRYPOINT ["python", "-u", "/chaos.py"]
