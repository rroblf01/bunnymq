FROM python:3.12-slim
COPY http_diff.py /test.py
CMD ["python", "/test.py"]
