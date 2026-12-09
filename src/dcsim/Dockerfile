# DC-01/DC-05 simulated Data Center: UPS, rack sensor, switch (SNMP); PDU, server + GPU (Redfish).
FROM python:3.13-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends snmpd \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY dcsim/ /app/dcsim/
COPY entrypoint.sh /app/entrypoint.sh
ENV PYTHONPATH=/app PYTHONDONTWRITEBYTECODE=1 DCSIM_STATE=/app/state/state.json
EXPOSE 1161/udp 1162/udp 1163/udp 1164/udp 8001 8002 8003
HEALTHCHECK --interval=15s --timeout=3s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8003/health', timeout=2)"
ENTRYPOINT ["/app/entrypoint.sh"]
