FROM python:3.12-slim
RUN pip install --no-cache-dir boto3==1.34.0
COPY init_bucket.py /init_bucket.py
CMD ["python", "/init_bucket.py"]
