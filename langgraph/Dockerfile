# LangGraph and its Postgres checkpointer, pinned by requirements.txt.
FROM python:3.13-slim
WORKDIR /bench
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY bench.py .
ENV PYTHONDONTWRITEBYTECODE=1 LANGSMITH_TRACING=false
ENTRYPOINT ["python3", "bench.py"]
