FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8080 \
    DASHBOARD_DATA_DIR=/data \
    DASHBOARD_DATA_FILE=/data/dashboard-items.json \
    DISCOVERY_FILE=/data/discovered-sites.json
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY . ./
EXPOSE 8080
CMD ["gunicorn", "-b", "0.0.0.0:8080", "-k", "gthread", "-w", "2", "--threads", "8", "-t", "0", "--access-logfile", "-", "--error-logfile", "-", "app:app"]
