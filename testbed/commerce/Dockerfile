ARG PYTHON_IMAGE=python:3.12-slim
FROM ${PYTHON_IMAGE} AS dependencies
WORKDIR /commerce
RUN pip install --no-cache-dir fastapi==0.115.12 uvicorn==0.34.3 'psycopg[binary]==3.2.9' nats-py==2.10.0 httpx==0.28.1
FROM dependencies
COPY domain.py service.py ./
USER 65534
CMD ["uvicorn", "service:app", "--host", "0.0.0.0", "--port", "8000"]
