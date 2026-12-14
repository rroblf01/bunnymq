FROM python:3.12-slim
COPY authserver.py /authserver.py
CMD ["python", "-u", "/authserver.py"]
