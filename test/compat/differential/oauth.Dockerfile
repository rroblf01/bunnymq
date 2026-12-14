FROM python:3.12-slim
RUN pip install --no-cache-dir pika==1.3.2 pyjwt==2.10.1 cryptography==44.0.0
COPY oauth/genkeys.py /genkeys.py
CMD ["python", "-u", "/oauth_diff.py"]
