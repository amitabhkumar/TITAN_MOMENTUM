FROM python:3.13-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Kolkata \
    PLAYWRIGHT_HEADLESS=true \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && playwright install --with-deps chromium

COPY titan/ ./titan/

RUN useradd -m -u 10001 titanuser \
    && chown -R titanuser:titanuser /app /ms-playwright
USER titanuser

ENTRYPOINT ["python", "-m", "titan.cli"]
