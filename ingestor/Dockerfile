FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /srv
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY tickflow_ingestor ./tickflow_ingestor
RUN useradd -m svc && chown -R svc /srv
USER svc
CMD ["python", "-m", "tickflow_ingestor", "run"]
