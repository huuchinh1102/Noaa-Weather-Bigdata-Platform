FROM python:3.12.8-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY download_noaa.py .

USER 65532:65532
ENTRYPOINT ["python", "/app/download_noaa.py"]
CMD ["--years", "2023"]
