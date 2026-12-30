FROM python:3.12-slim

ARG PIP_INDEX_URL=https://pypi.org/simple

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    AGENTHUB_HOST=0.0.0.0 \
    AGENTHUB_PORT=8000 \
    AGENTHUB_DATA_DIR=/data

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -i "${PIP_INDEX_URL}" -r requirements.txt

COPY app.py README.md install.md ./
COPY agenthub ./agenthub
COPY examples ./examples
COPY tests ./tests

RUN useradd -m -u 1000 hub && mkdir -p /data && chown -R hub:hub /data /app
USER hub

VOLUME ["/data"]
EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/api/v1/health', timeout=3).status == 200 else 1)"

CMD ["python", "app.py"]
