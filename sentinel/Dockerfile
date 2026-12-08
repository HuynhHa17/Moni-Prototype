FROM python:3.12-alpine

RUN adduser -D -u 10002 sentinel
WORKDIR /app
COPY app.py /app/app.py
USER 10002

EXPOSE 9095 9096
CMD ["python3", "/app/app.py"]
