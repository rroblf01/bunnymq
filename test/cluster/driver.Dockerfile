FROM python:3.12-slim
RUN pip install --no-cache-dir pika==1.3.2
COPY cluster_diff.py /cluster_diff.py
ENTRYPOINT ["python", "-u", "/cluster_diff.py"]
