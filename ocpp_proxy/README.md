# OCPP-proxy (Aura) – Home Assistant add-on

Two-way OCPP 1.6J proxy based on [ocpp-balanz/ocpp-2w-proxy](https://github.com/ocpp-balanz/ocpp-2w-proxy), packaged as a Home Assistant add-on.

Point the charger's OCPP endpoint at `ws://<home-assistant-ip>:8321`. The charger id is taken from the URL path as usual.

- **primary_server** – the central system that controls the charger; its replies go back to the charger.
- **secondary_server** (optional) – gets a copy of every message from the charger and may send commands. It is connected and reconnected (every 30 s) in the background, so an outage there never drops the primary connection. The charger's last BootNotification is replayed when it (re)connects.
- **allowed_chargers** (optional) – comma-separated charger ids allowed to connect. Empty allows all.

To go back to a direct connection, set the charger's OCPP endpoint back to the primary server.


## secondary_blocked_actions (1.1.0)
OCPP actions from the secondary server that never reach the charger (default `SetChargingProfile,ClearChargingProfile`). They are answered `Accepted` towards the secondary. This keeps the primary (e.g. Ferroamp EnergyHub) as the only one that sets the charging current; a manufacturer cloud's TxProfile would otherwise override the primary's TxDefaultProfile. Other commands from the secondary (ChangeAvailability, Reset, Remote start/stop, UnlockConnector, TriggerMessage …) are still forwarded. Set to an empty string to forward everything.

## 1.2.0
- `secondary_meter_interval` (default 30 s): the secondary gets at most one periodic MeterValues per connector and interval (or less often if it asks for that). A primary such as EnergyHub samples every 4 s, and Charge Amps cloud bans a charger for "excessive OCPP traffic" at that rate. The secondary's own `MeterValueSampleInterval` is kept in the proxy and never changes the charger.
- Transaction ids: the charger uses the primary's id. The proxy translates to and from the secondary's id, so sessions and remote stop keep working there.
- Start/StopTransaction are queued (saved in `/data`) while the secondary is away and delivered in order afterwards.
- Reconnect attempts back off from 30 s to 15 min while the secondary refuses.

## 1.3.0
- Calls to the charger are sent one at a time, the primary's first. A charger refuses overlapping calls, which could leave the primary's start-up half done and load balancing silently off. The secondary is connected once the primary has set its limits (at most 45 s later).
- `balancing_timeout` (default 90 s, 0 = off): if the primary has not had a charging limit accepted within this time, or its limits are refused for as long, or it stops replying for 2 min, the proxy drops the connections so that the charger reconnects and the primary starts over. At once the first time, then after 5, 10, 20, 40 and at most 60 min.
- Status in Home Assistant through MQTT discovery (needs the Mosquitto add-on): load balancing problem and status, current limit per connector, secondary connected, number of automatic restarts. If the add-on stops, the entities become unavailable.
