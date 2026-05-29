FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
RUN pip install uv
COPY order-service/pyproject.toml .
COPY order-service/main.py .
COPY shared/ /app/shared
RUN uv pip install --system .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
