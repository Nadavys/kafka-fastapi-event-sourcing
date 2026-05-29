FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
RUN pip install uv
COPY inventory-service/pyproject.toml .
COPY inventory-service/service.py .
COPY shared/ /app/shared
RUN uv pip install --system .
CMD ["python", "service.py"]
