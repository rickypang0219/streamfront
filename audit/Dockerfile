FROM python:3.14-slim@sha256:f184ac0582d6fbb935f7398493e0e2dc0a378afb0ee0ce9fe9cf42529e419f76
WORKDIR /experiment
COPY audit/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY foundation_model/ foundation_model/
COPY audit/*.py audit/
USER 65534:65534
ENTRYPOINT ["python", "-B", "-u", "-m", "audit"]
