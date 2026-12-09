FROM python:3.12-slim

RUN useradd --system --uid 10003 --no-create-home moniapp
WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py ./
USER 10003

EXPOSE 9898 9797
CMD ["python", "/app/app.py"]
