FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PORT=8080 \
    BATCH_SIZE=4 \
    MAX_INFLATED=67108864

WORKDIR /app
COPY server/app.py ./app.py

EXPOSE 8080
CMD ["python", "app.py"]
