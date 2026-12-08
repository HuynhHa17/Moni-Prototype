FROM python:3.13-alpine
WORKDIR /app
COPY redfish_exporter.py /app/redfish_exporter.py
USER nobody
EXPOSE 9610
HEALTHCHECK --interval=30s --timeout=3s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9610/health', timeout=2)"
CMD ["python3", "/app/redfish_exporter.py"]
