#!/bin/sh
set -e
O=/data/options.json
P=$(jq -r .primary_server $O); S=$(jq -r '.secondary_server // ""' $O)
A=$(jq -r '.allowed_chargers // ""' $O); L=$(jq -r .log_level $O)
T=$(jq -r ".balancing_timeout // 90" $O)
M=$(jq -r ".secondary_meter_interval // 30" $O)
B=$(jq -r '.secondary_blocked_actions // "SetChargingProfile,ClearChargingProfile"' $O)
{
echo "[logging]"; echo "proxy = $L"; echo "websockets.client = WARNING"; echo "websockets.server = WARNING"
echo "[host]"; echo "addr = 0.0.0.0"; echo "port = 8321"; echo "ping_timeout = 60"
echo "watchdog_stale = 500"; echo "watchdog_interval = 100"; echo "allowed_chargers = $A"; echo "state_dir = /data"
echo "[ext-server]"; echo "server = $P"
if [ -n "$S" ]; then echo "secondary_server = $S"; fi
echo "secondary_blocked_actions = $B"; echo "secondary_meter_interval = $M"; echo "balancing_timeout = $T"
} > /tmp/proxy.ini
echo "OCPP-proxy: primary=$P secondary=${S:-none} allowed=${A:-all} blocked_from_secondary=$B"
exec python3 -u /app/ocpp_2w_proxy.py --config /tmp/proxy.ini
