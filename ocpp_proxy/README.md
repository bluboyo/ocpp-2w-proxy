# OCPP-proxy (Aura) – Home Assistant add-on

Two-way OCPP 1.6J proxy based on [ocpp-balanz/ocpp-2w-proxy](https://github.com/ocpp-balanz/ocpp-2w-proxy), packaged as a Home Assistant add-on.

Point the charger's OCPP endpoint at `ws://<home-assistant-ip>:8321`. The charger id is taken from the URL path as usual.

- **primary_server** – the central system that controls the charger; its replies go back to the charger.
- **secondary_server** (optional) – gets a copy of every message from the charger and may send commands. It is connected and reconnected (every 30 s) in the background, so an outage there never drops the primary connection. The charger's last BootNotification is replayed when it (re)connects.
- **allowed_chargers** (optional) – comma-separated charger ids allowed to connect. Empty allows all.

To go back to a direct connection, set the charger's OCPP endpoint back to the primary server.


## secondary_blocked_actions (1.1.0)
OCPP actions from the secondary server that never reach the charger (default `SetChargingProfile,ClearChargingProfile`). They are answered `Accepted` towards the secondary. This keeps the primary (e.g. Ferroamp EnergyHub) as the only one that sets the charging current; a manufacturer cloud's TxProfile would otherwise override the primary's TxDefaultProfile. Other commands from the secondary (ChangeAvailability, Reset, Remote start/stop, UnlockConnector, TriggerMessage …) are still forwarded. Set to an empty string to forward everything.
