FROM mcr.microsoft.com/playwright/python:v1.56.0-noble

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Kolkata \
    PYTHONPATH=/app

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY titan/ ./titan/
COPY sop_v3_acceptance_matrix.csv ./

# Default entrypoint for Cloud Run Jobs
ENTRYPOINT ["python3", "-m", "titan.cli"]
CMD ["--help"]
