FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
RUN pip install uv
COPY notification-service/pyproject.toml .
COPY notification-service/service.py .
COPY shared/ /app/shared
RUN uv pip install --system .
CMD ["python", "service.py"]
