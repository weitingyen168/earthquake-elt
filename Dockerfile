FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingestion/ ./ingestion/
COPY transform/ ./transform/
COPY orchestration/ ./orchestration/

# Run the full ELT pipeline once. Override CMD to --serve for scheduling.
CMD ["python", "-m", "orchestration.flow", "--feed", "all_day"]
