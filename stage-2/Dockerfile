FROM python:3.12-alpine

WORKDIR /app

COPY server.py .

ENV PORT=8080 \
    DATA_DIR=/app/data

RUN mkdir -p /app/data

EXPOSE 8080

CMD ["python", "server.py"]
