"""Load balancing status per charger, optionally published to Home Assistant over MQTT discovery."""
import json
import logging
import os
import threading
import time
import urllib.request

logger = logging.getLogger("proxy")

OK = "Fungerar"
STARTING = "Startar"
STUCK = "Uppstarten fastnade"
SILENT = "EnergyHub svarar inte"
WAITING = "Väntar på laddaren"
STATES = [OK, STARTING, STUCK, SILENT, WAITING]


class Balance:
    """Lives across the charger's reconnects."""
    instances: dict = {}
    publisher = None

    @classmethod
    def get(cls, charger_id):
        if charger_id not in cls.instances:
            cls.instances[charger_id] = cls(charger_id)
            cls.instances[charger_id].publish()
        return cls.instances[charger_id]

    def __init__(self, charger_id):
        self.charger_id = charger_id
        self.state = WAITING
        self.limits = {}
        self.secondary = False
        self.recoveries = 0         # since start, shown in Home Assistant
        self._attempts = 0          # in a row, decides the back-off
        self._recover_after = 0
        self._ok_since = None

    def set_state(self, state):
        if state == self.state:
            return
        log = logger.info if state in (OK, STARTING) else logger.warning
        log(f"{self.charger_id} load balancing: {state}")
        self.state = state
        self._ok_since = time.monotonic() if state == OK else None
        self.publish()

    def set_limit(self, connector, limit):
        if self.limits.get(connector) != limit:
            self.limits[connector] = limit
            self.publish()

    def set_secondary(self, connected):
        if self.secondary != connected:
            self.secondary = connected
            self.publish()

    def stable(self):
        """Working for 30 min: the next problem is a new one, start over with the back-off."""
        if self._ok_since and time.monotonic() - self._ok_since > 1800:
            self._attempts = 0

    def may_recover(self):
        """At once the first time, then after 5, 10, 20, 40, 60 … min."""
        now = time.monotonic()
        if now < self._recover_after:
            return False
        self._recover_after = now + min(300 * 2 ** self._attempts, 3600)
        self._attempts += 1
        self.recoveries += 1
        return True

    def payload(self):
        return {"status": self.state, "problem": "OFF" if self.state == OK else "ON",
                "limit_1": self.limits.get(1), "limit_2": self.limits.get(2),
                "secondary": "ON" if self.secondary else "OFF", "recoveries": self.recoveries}

    def publish(self):
        if Balance.publisher:
            Balance.publisher.publish(self)


class MqttPublisher:
    AVAILABILITY = "ocpp_proxy/availability"

    def __init__(self, settings=None):
        self.settings = settings
        self.client = None
        threading.Thread(target=self._start, daemon=True).start()

    def _find_broker(self):
        if self.settings:
            return self.settings
        req = urllib.request.Request("http://supervisor/services/mqtt",
                                     headers={"Authorization": "Bearer " + os.environ["SUPERVISOR_TOKEN"]})
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.load(r)["data"]

    def _start(self):
        warned = False
        while True:
            try:
                import paho.mqtt.client as mqtt
                s = self._find_broker()
                c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="ocpp_proxy")
                if s.get("username"):
                    c.username_pw_set(s["username"], s.get("password"))
                if s.get("ssl"):
                    c.tls_set()
                c.will_set(self.AVAILABILITY, "offline", qos=1, retain=True)
                c.on_connect = self._on_connect
                self.client = c
                c.connect_async(s["host"], int(s["port"]))
                c.loop_start()
                return
            except Exception as e:
                if not warned:
                    logger.warning(f"MQTT not available, no status in Home Assistant yet: {e}")
                    warned = True
                time.sleep(60)

    def _on_connect(self, client, userdata, flags, reason, properties):
        if reason.is_failure:
            logger.warning(f"MQTT connection refused: {reason}")
            return
        logger.info("MQTT connected, status is published to Home Assistant")
        for b in list(Balance.instances.values()):
            self._discovery(b.charger_id)
            self.publish(b)
        client.publish(self.AVAILABILITY, "online", qos=1, retain=True)

    def _discovery(self, cid):
        topic = f"ocpp_proxy/{cid}/state"
        device = {"identifiers": [f"ocpp_proxy_{cid}"], "name": "OCPP-proxy", "manufacturer": "bluboyo/ocpp-2w-proxy",
                  "serial_number": cid}
        entities = [
            ("binary_sensor", "lastbalansering_problem", "Lastbalansering ur funktion",
             {"device_class": "problem", "value_template": "{{ value_json.problem }}"}),
            ("sensor", "lastbalansering_status", "Lastbalansering status",
             {"device_class": "enum", "options": STATES, "icon": "mdi:scale-balance",
              "value_template": "{{ value_json.status }}"}),
            ("sensor", "stromgrans_uttag_1", "Strömgräns uttag 1",
             {"device_class": "current", "unit_of_measurement": "A", "state_class": "measurement",
              "value_template": "{{ value_json.limit_1 }}"}),
            ("sensor", "stromgrans_uttag_2", "Strömgräns uttag 2",
             {"device_class": "current", "unit_of_measurement": "A", "state_class": "measurement",
              "value_template": "{{ value_json.limit_2 }}"}),
            ("binary_sensor", "charge_amps_ansluten", "Charge Amps ansluten",
             {"device_class": "connectivity", "entity_category": "diagnostic",
              "value_template": "{{ value_json.secondary }}"}),
            ("sensor", "automatiska_omstarter", "Automatiska omstarter",
             {"entity_category": "diagnostic", "state_class": "total_increasing", "icon": "mdi:restart-alert",
              "value_template": "{{ value_json.recoveries }}"}),
        ]
        for domain, key, name, extra in entities:
            cfg = {"name": name, "unique_id": f"ocpp_proxy_{cid}_{key}", "state_topic": topic, "device": device,
                   "default_entity_id": f"{domain}.ocpp_proxy_{key}", "availability_topic": self.AVAILABILITY, **extra}
            self.client.publish(f"homeassistant/{domain}/ocpp_proxy_{cid}/{key}/config", json.dumps(cfg), qos=1, retain=True)

    def publish(self, balance):
        if self.client and self.client.is_connected():
            self.client.publish(f"ocpp_proxy/{balance.charger_id}/state", json.dumps(balance.payload()), qos=1, retain=True)
