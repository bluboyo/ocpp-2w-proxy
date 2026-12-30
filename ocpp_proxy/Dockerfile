FROM python:3.13-alpine
RUN apk add --no-cache ca-certificates jq && pip install --no-cache-dir "websockets>=14,<16" "paho-mqtt>=2,<3"
WORKDIR /app
COPY ocpp_2w_proxy.py status.py run.sh /app/
RUN chmod +x /app/run.sh
CMD ["/app/run.sh"]
