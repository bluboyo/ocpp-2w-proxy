# 2 way OCPP proxy (can also be used as a 1-way simple proxy)

import asyncio
import logging
import os
import time
from typing import Tuple
import json

import websockets
import websockets.asyncio
import websockets.asyncio.server

from enum import IntEnum
import ssl
import uuid
import argparse
import configparser

import status
from status import Balance

__version__ = "0.1.0"

config = configparser.ConfigParser()

logging.basicConfig(
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("proxy")

class OCPP2WProxy: # Forward declaration
    pass

class SecondaryState:
    """What the proxy must remember about the secondary server, per charger. Lives across
    reconnects, and across restarts for the parts saved in state_dir."""
    instances: dict = {}

    @classmethod
    def get(cls, charger_id):
        if charger_id not in cls.instances:
            cls.instances[charger_id] = cls(charger_id)
        return cls.instances[charger_id]

    def __init__(self, charger_id):
        state_dir = config.get("host", "state_dir", fallback="")
        self.path = os.path.join(state_dir, f"state-{charger_id}.json") if state_dir else None
        self.tx = {}            # connector -> the secondary's transaction id
        self.prim_tx = {}       # transaction id used by the charger -> connector
        self.queue = []         # Start/StopTransaction not yet delivered to the secondary
        self.interval = 0       # MeterValueSampleInterval asked for by the secondary
        self.last_meter = {}    # connector -> time of the last forwarded periodic MeterValues
        self.starts = {}        # message id -> connector, StartTransaction awaiting replies
        self.not_before = 0     # do not connect to the secondary before this time
        try:
            if self.path:
                with open(self.path) as f:
                    d = json.load(f)
                self.tx = {int(k): v for k, v in d["tx"].items()}
                self.prim_tx = {int(k): v for k, v in d["prim_tx"].items()}
                self.queue = d["queue"]
                self.interval = d["interval"]
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.warning(f"{charger_id} could not read saved state: {e}")

    def save(self):
        if not self.path:
            return
        try:
            with open(self.path + ".tmp", "w") as f:
                json.dump({"tx": self.tx, "prim_tx": self.prim_tx, "queue": self.queue, "interval": self.interval}, f)
            os.replace(self.path + ".tmp", self.path)
        except Exception as e:
            logger.warning(f"could not save state: {e}")

class OCPPMessageType(IntEnum):
    Call = 2
    CallResult = 3
    CallError = 4

# main class
class OCPP2WProxy:
    # Static dict of OCPP2WProxy instances. key is charger_id
    proxy_list: dict[str, OCPP2WProxy] = {}

    # Utility functions
    @staticmethod
    def decode_ocpp_message(message: str) -> Tuple[OCPPMessageType, str]:
        """Decode an OCPP message from a string"""
        j = json.loads(message)
        return [j[0], j[1]]

    def __init__(self, websocket: websockets.asyncio.server.ServerConnection, charger_id: str):
        # Store the websocket for later     
        logger.debug(websocket.request)
        self.ws = websocket
        self.charger_id = charger_id

        # Chech that charger id looks reasonable
        if not charger_id.isalnum():
            logger.error(f"Charger ID '{charger_id}' is not alphanumeric")
            raise Exception("Charger ID is not alphanumeric")

        # Initialize table of CSMS call ids sent to the charger in order to respond back 
        self.primary_call_ids = set()
        self.secondary_call_ids = set()
        self.sec = SecondaryState.get(charger_id)
        self.balance = Balance.get(charger_id)
        # Seconds the primary has to set a charging limit after connecting. 0 = do not check.
        self.balancing_timeout = config.getint("ext-server", "balancing_timeout", fallback=0)
        self.primary_connection = None
        self.secondary_connection = None
        # Calls waiting to be sent to the charger, see charger_call_worker()
        self._calls = {"prim": [], "sec": []}
        self._calls_event = asyncio.Event()
        self._reply_event = asyncio.Event()
        self._outstanding = None
        self._profiles = {}             # message id -> (connector, limit), SetChargingProfile awaiting reply
        self._profile_ok = asyncio.Event()
        self._rejected_at = None        # time of a refused profile not yet followed by an accepted one
        self._unanswered_since = None   # oldest Call that the primary has not reacted to

        # Insert new OCPP2WProxy instance in the (static) dict of instances.
        self.proxy_list[charger_id] = self

    async def close(self):
        """Close all connections to the charger and primary, secondary server"""
        try:
            await self.ws.close()
            await self.primary_connection.close()
            if self.secondary_connection:
                await self.secondary_connection.close()
        except Exception as e:
            pass # Ignore exceptions

    @staticmethod
    async def check_delete_old(charger_id: str):
        """Check if there are any old instances of this charger in the proxy list"""
        if charger_id in OCPP2WProxy.proxy_list:
            logger.info(f"Charger ID {charger_id} already exists. Closing and deleting")
            proxy: OCPP2WProxy = OCPP2WProxy.proxy_list[charger_id]
            await proxy.close()
            del OCPP2WProxy.proxy_list[charger_id]

    async def run(self):
        """Main loop for this proxy. This is where all the magic happens."""

        # Create connections to the two CSMSes.
        # Forward any available Authorization and User-Agent headers
        headers = {}
        if "Authorization" in self.ws.request.headers:
            headers["Authorization"] = self.ws.request.headers["Authorization"]
            logger.debug(f'Authorization header set to {headers["Authorization"]}')
        user_agent = self.ws.request.headers.get("User-Agent", None) 
        subprotocols = self.ws.request.headers.get("Sec-WebSocket-Protocol", ["ocpp1.6"])
        primary_url = config.get("ext-server", "server") + "/" + self.charger_id
        if config.has_option("ext-server", "secondary_server"):
            secondary_url = config.get("ext-server", "secondary_server") + "/" + self.charger_id
        else:
            secondary_url = None    

        try:
            self.primary_connection = await websockets.connect(
                uri=primary_url,
                user_agent_header=user_agent,
                additional_headers=headers,
                subprotocols=[subprotocols],
            )
            logger.info(f"Connected to primary server @ {primary_url}")
            self.balance.set_state(status.STARTING)

            # The secondary server is optional. It is connected (and reconnected) in the
            # background by secondary_supervisor(), so an outage there never takes down the
            # charger's connection to the primary server.
            self._prim_starts = {}
            self._last_status = {}
            self._queue_event = asyncio.Event()
            self._sec_args = dict(user_agent_header=user_agent, additional_headers=headers, subprotocols=[subprotocols])
            self._secondary_url = secondary_url
            if not secondary_url:
                logger.info(f"{self.charger_id} Secondary server not enabled")

            # Create tasks to handle the charger. Each task each to handle receiving messages from
            # the charger, and the (one or two) CSMSes, and finally a watch dog task to take down
            # connections if connection goes stale.
            self._last_charger_update = time.time()
            self.tasks = []
            self.tasks.append(asyncio.create_task(self.receive_charger_messages()))
            self.tasks.append(asyncio.create_task(self.receive_primary_messages()))
            if self._secondary_url:
                self.tasks.append(asyncio.create_task(self.secondary_supervisor()))
            self.tasks.append(asyncio.create_task(self.charger_call_worker()))
            if self.balancing_timeout:
                self.tasks.append(asyncio.create_task(self.balance_watch()))
            #self.tasks.append(asyncio.create_task(self.watchdog()))

            # Wait for tasks to complete
            done, pending = await asyncio.wait(self.tasks, return_when=asyncio.FIRST_COMPLETED)
            logger.debug(f"{self.charger_id} Task(s) completed: {done}, {pending}")

            for task in done:
                e = task.exception()
                if e:
                    logger.warning(f"{self.charger_id} (Not serious - likely connection loss) Task {task} raised exception {e} related to charger ")

            # Cancel any remaining tasks
            for task in pending:
                task.cancel()

        except websockets.exceptions.InvalidURI:
            logger.error(f"{self.charger_id} Invalid URI")
        except websockets.exceptions.ConnectionClosedError as e:
            logger.error(f"{self.charger_id} Connection closed unexpectedly: {e}")
        except websockets.exceptions.InvalidHandshake:
            logger.error(f"{self.charger_id} Handshake with the external server failed")
        except Exception as e:
            logger.error(f"{self.charger_id} Unexpected error: {e}")
        finally:
            if OCPP2WProxy.proxy_list.get(self.charger_id) is self:
                self.balance.set_secondary(False)
                if self.primary_connection is None:
                    self.balance.set_state(status.SILENT)
                elif self.balance.state in (status.OK, status.STARTING):
                    self.balance.set_state(status.WAITING)
            # Always close stuff. close is well tempered, so can close even if not stablished
            await self.close()

    async def receive_charger_messages(self):
        try:
            while True:
                # Wait for a message from the charger
                message = await self.ws.recv()
                # Process the received message
                logger.info(f"{self.charger_id} ^ : {message}")

                # Now, if this is an OCPP CallResult (3) or CallError (4), we need to send it back to the 
                # CSMS (primary or secondary) that issued the command
                [message_type, message_id] = OCPP2WProxy.decode_ocpp_message(message)

                # If it is a Call (2), we will send it to both primary and secondary (if connected)
                if message_type == OCPPMessageType.Call:
                    await self.primary_connection.send(message)
                    if self._unanswered_since is None:
                        self._unanswered_since = time.monotonic()
                    if '"BootNotification"' in message:
                        self._last_boot = message
                    elif '"StatusNotification"' in message:
                        self._last_status[json.loads(message)[3].get("connectorId")] = message
                    await self.call_to_secondary(message)
                elif message_type == OCPPMessageType.CallResult or message_type == OCPPMessageType.CallError:
                    if message_id == self._outstanding:
                        self._reply_event.set()
                    if message_id in self._profiles:
                        self.profile_reply(message)
                    if message_id in self.primary_call_ids:
                        logger.info(f"{self.charger_id} ^ : Result/Error forwarded to primary")
                        self.primary_call_ids.remove(message_id)
                        await self.primary_connection.send(message)
                    elif message_id in self.secondary_call_ids:
                        logger.info(f"{self.charger_id} ^ : Result/Error forwarded to secondary")
                        self.secondary_call_ids.remove(message_id)
                        await self.send_secondary(message)
                    else:
                        logger.error(f"{self.charger_id} ^: Received CallResult/CallError against unknown message id {message_id}")
                else:
                    logger.error(f"{self.charger_id} ^: Unknown message type {message_type}")
        except Exception as e:
            logger.error(f"{self.charger_id} Error in receive_charger_messages: {e}")

    async def receive_primary_messages(self):
        try:
            while True:
                # Wait for a message from the primary server
                message = await self.primary_connection.recv()
                logger.info(f"{self.charger_id} v (prim) : {message}")
                self._unanswered_since = None

                [message_type, message_id] = OCPP2WProxy.decode_ocpp_message(message)
                if message_type == OCPPMessageType.Call:
                    # Record the message_id 
                    self.primary_call_ids.add(message_id)
                    self.note_profile(message)
                    self.queue_call("prim", message_id, message)
                    continue
                self.learn_primary_tx(message)

                # Send message to the charger
                await self.ws.send(message)
        except Exception as e:
            logger.error(f"{self.charger_id} Error in receive_primary_messages: {e}")

    async def receive_secondary_messages(self):
        try:
            while True:
                # Wait for a message from the secondary server
                conn = self.secondary_connection
                if conn is None:
                    return
                message = await conn.recv()
                logger.info(f"{self.charger_id} v (sec) : {message}")

                [message_type, message_id] = OCPP2WProxy.decode_ocpp_message(message)
                if message_type == OCPPMessageType.Call:
                    # Actions the secondary may not send to the charger (default: charging profiles,
                    # so that only the primary controls the charging current). They are answered
                    # "Accepted" towards the secondary and never reach the charger.
                    [_, _, action, payload] = json.loads(message)
                    # The secondary's own transaction id for a connector is learned here too
                    if payload.get("connectorId") and self.profile_tx(payload):
                        self.set_secondary_tx(payload["connectorId"], self.profile_tx(payload))
                    blocked = [a.strip() for a in config.get("ext-server", "secondary_blocked_actions",
                               fallback="SetChargingProfile,ClearChargingProfile").split(",") if a.strip()]
                    if action in blocked:
                        logger.info(f"{self.charger_id} v (sec) : {action} blocked (only primary controls current)")
                        await self.send_secondary(json.dumps([3, message_id, {"status": "Accepted"}]))
                        continue
                    # The sample interval belongs to the primary (its load balancing depends on
                    # it). The secondary's wish only sets how often it gets MeterValues.
                    if action == "ChangeConfiguration" and payload.get("key") == "MeterValueSampleInterval":
                        try:
                            self.sec.interval = int(payload.get("value"))
                            self.sec.save()
                        except (TypeError, ValueError):
                            pass
                        logger.info(f"{self.charger_id} v (sec) : MeterValueSampleInterval={payload.get('value')} kept in proxy, not sent to charger")
                        await self.send_secondary(json.dumps([3, message_id, {"status": "Accepted"}]))
                        continue
                    if action == "TriggerMessage" and payload.get("requestedMessage") == "MeterValues":
                        # let the requested values through the rate limit
                        if payload.get("connectorId"):
                            self.sec.last_meter.pop(payload["connectorId"], None)
                        else:
                            self.sec.last_meter.clear()
                    if action == "RemoteStopTransaction":
                        message = self.stop_for_charger(message)
                    # Record the message_id
                    self.secondary_call_ids.add(message_id)
                    # Send it to the charger
                    self.queue_call("sec", message_id, message)
                elif message_type == OCPPMessageType.CallResult:
                    # Only used to learn the secondary's transaction id
                    connector = self.sec.starts.pop(message_id, None)
                    tx = json.loads(message)[2].get("transactionId")
                    if connector and tx is not None:
                        self.set_secondary_tx(connector, tx)
                # Note! We do not forward CallResults or CallErrors from the secondary server
                # These are silently ignored.
        except Exception as e:
            logger.error(f"{self.charger_id} Error in receive_secondary_messages: {e}")

    # --- Calls to the charger. Two servers know nothing of each other, but a charger handles one
    # Call at a time and refuses the next ("A request is already handled"). So they are sent one
    # by one, the primary's first.

    def queue_call(self, source, message_id, message):
        self._calls[source].append((message_id, message))
        self._calls_event.set()

    async def charger_call_worker(self):
        while True:
            queue = self._calls["prim"] or self._calls["sec"]
            if not queue:
                self._calls_event.clear()
                await self._calls_event.wait()
                continue
            message_id, message = queue.pop(0)
            self._reply_event.clear()
            self._outstanding = message_id
            await self.ws.send(message)
            try:
                await asyncio.wait_for(self._reply_event.wait(), 30)
            except asyncio.TimeoutError:
                logger.warning(f"{self.charger_id} no reply from the charger within 30 s to {message[:120]}")
            self._outstanding = None

    # --- Load balancing: is the primary really controlling the current?

    def note_profile(self, message):
        [_, message_id, action, payload] = json.loads(message)
        if action == "SetChargingProfile":
            try:
                limit = payload["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"]
            except (KeyError, IndexError, TypeError):
                limit = None
            self._profiles[message_id] = (payload.get("connectorId"), limit)

    def profile_reply(self, message):
        j = json.loads(message)
        connector, limit = self._profiles.pop(j[1])
        if j[0] == OCPPMessageType.CallResult and j[2].get("status") == "Accepted":
            self._rejected_at = None
            self._profile_ok.set()
            self.balance.set_limit(connector, limit)
            self.balance.set_state(status.OK)
        else:
            logger.warning(f"{self.charger_id} charger refused the primary's limit: {message}")
            if self._rejected_at is None:
                self._rejected_at = time.monotonic()

    async def balance_watch(self):
        """Returns (which closes all connections, so that the charger reconnects and the primary
        starts over) when the primary is not controlling the current."""
        started = time.monotonic()
        while True:
            await asyncio.sleep(1)
            now = time.monotonic()
            self.balance.stable()
            if self._unanswered_since and now - self._unanswered_since > config.getint("ext-server", "silent_timeout", fallback=120):
                problem = status.SILENT
            elif not self._profile_ok.is_set() and now - started > self.balancing_timeout:
                problem = status.STUCK
            elif self._rejected_at and now - self._rejected_at > self.balancing_timeout:
                problem = status.STUCK
            else:
                if self._profile_ok.is_set() and not self._rejected_at:
                    self.balance.set_state(status.OK)
                continue
            self.balance.set_state(problem)
            if self.balance.may_recover():
                logger.warning(f"{self.charger_id} restarting the connections to get load balancing going")
                return

    async def send_secondary(self, message):
        """Send to the secondary server if connected. A failure only drops the secondary link."""
        conn = self.secondary_connection
        if conn is None:
            return
        try:
            await conn.send(message)
        except Exception as e:
            logger.warning(f"{self.charger_id} secondary send failed ({e}); will reconnect")
            self.secondary_connection = None
            try:
                await conn.close()
            except Exception:
                pass

    # --- Transactions: the charger uses the primary's transaction id. The secondary handed out
    # its own id for the same session, so ids are translated on the way to and from it.

    @staticmethod
    def profile_tx(payload):
        return payload.get("transactionId") or (payload.get("csChargingProfiles") or {}).get("transactionId")

    def set_secondary_tx(self, connector, tx):
        if self.sec.tx.get(connector) != tx:
            self.sec.tx[connector] = tx
            self.sec.save()
            logger.info(f"{self.charger_id} secondary transaction id for connector {connector}: {tx}")

    def learn_primary_tx(self, message):
        """The primary's reply to StartTransaction gives the id that the charger will use."""
        j = json.loads(message)
        connector = self._prim_starts.pop(j[1], None)
        if connector and j[0] == OCPPMessageType.CallResult and j[2].get("transactionId") is not None:
            self.sec.prim_tx = {t: c for t, c in self.sec.prim_tx.items() if c != connector}
            self.sec.prim_tx[j[2]["transactionId"]] = connector
            self.sec.save()

    def stop_for_charger(self, message):
        j = json.loads(message)
        connector = next((c for c, t in self.sec.tx.items() if t == j[3].get("transactionId")), None)
        prim = next((t for t, c in self.sec.prim_tx.items() if c == connector), None)
        if prim is not None:
            j[3]["transactionId"] = prim
        return json.dumps(j)

    def translate_tx(self, j):
        """Replace the charger's transaction id with the secondary's in MeterValues/StopTransaction."""
        payload = j[3]
        tx = payload.get("transactionId")
        if tx is None:
            return
        connector = payload.get("connectorId") or self.sec.prim_tx.get(tx)
        if connector in self.sec.tx:
            payload["transactionId"] = self.sec.tx[connector]

    async def call_to_secondary(self, message):
        """Copy a Call from the charger to the secondary: rate limited, with translated ids."""
        if not self._secondary_url:
            return
        j = json.loads(message)
        action, payload = j[2], j[3]
        if action == "MeterValues":
            connector = payload.get("connectorId")
            tx = payload.get("transactionId")
            if tx is not None and connector and self.sec.prim_tx.get(tx) != connector:
                self.sec.prim_tx = {t: c for t, c in self.sec.prim_tx.items() if c != connector}
                self.sec.prim_tx[tx] = connector
                self.sec.save()
            periodic = all(v.get("context", "Sample.Periodic") == "Sample.Periodic"
                           for m in payload.get("meterValue", []) for v in m.get("sampledValue", []))
            if periodic:
                limit = max(config.getint("ext-server", "secondary_meter_interval", fallback=30), min(self.sec.interval, 300))
                now = time.monotonic()
                last = self.sec.last_meter.get(connector)
                if last is not None and now - last < limit - 2:
                    return
                if self.secondary_connection is not None:
                    self.sec.last_meter[connector] = now
            self.translate_tx(j)
        elif action in ("StartTransaction", "StopTransaction"):
            if action == "StartTransaction":
                self._prim_starts[j[1]] = payload.get("connectorId")
            if not any(q["msg"][1] == j[1] for q in self.sec.queue):
                # the connector is noted now: a later session may have replaced it on delivery
                connector = payload.get("connectorId") or self.sec.prim_tx.get(payload.get("transactionId"))
                self.sec.queue = (self.sec.queue + [{"msg": j, "connector": connector}])[-50:]
                self.sec.save()
            self._queue_event.set()
            return
        await self.send_secondary(json.dumps(j))

    async def queue_worker(self):
        """Deliver Start/StopTransaction in order, also those from while the secondary was away."""
        while True:
            await self._queue_event.wait()
            self._queue_event.clear()
            while self.sec.queue and self.secondary_connection is not None:
                j = json.loads(json.dumps(self.sec.queue[0]["msg"]))
                connector = self.sec.queue[0]["connector"]
                if j[2] == "StartTransaction":
                    self.sec.tx.pop(connector, None)
                    self.sec.starts[j[1]] = connector
                elif connector in self.sec.tx:
                    j[3]["transactionId"] = self.sec.tx[connector]
                await self.send_secondary(json.dumps(j))
                if self.secondary_connection is None:
                    break   # not delivered, kept in the queue until the next connection
                if j[2] == "StartTransaction":
                    for _ in range(50):     # wait for the id, a following stop needs it
                        if j[1] not in self.sec.starts:
                            break
                        await asyncio.sleep(0.2)
                if self.sec.queue and self.sec.queue[0]["msg"][1] == j[1]:
                    self.sec.queue.pop(0)
                self.sec.save()

    async def secondary_supervisor(self):
        """Keep the connection to the secondary server up. Waits 30 s between attempts, doubling
        to 15 min while it refuses, so a rate-limited charger is not kept banned by the proxy."""
        worker = asyncio.create_task(self.queue_worker())
        delay = 30
        try:
            if self.balancing_timeout:
                # let the primary get its limits in place first
                try:
                    await asyncio.wait_for(self._profile_ok.wait(), 45)
                except asyncio.TimeoutError:
                    pass
            while True:
                wait = self.sec.not_before - time.monotonic()
                if wait > 0:
                    await asyncio.sleep(wait)
                connected = 0
                banned = False
                try:
                    conn = await websockets.connect(uri=self._secondary_url, open_timeout=15, **self._sec_args)
                    connected = time.monotonic()
                    self.secondary_connection = conn
                    self.balance.set_secondary(True)
                    logger.info(f"{self.charger_id} Connected to secondary server @ {self._secondary_url}")
                    # A secondary that (re)connects after the charger booted has missed its
                    # BootNotification. Replay it with a proxy-owned message id (reply is ignored).
                    boot = getattr(self, "_last_boot", None)
                    if boot:
                        j = json.loads(boot)
                        j[1] = str(uuid.uuid4())
                        await conn.send(json.dumps(j))
                    for status in list(self._last_status.values()):
                        j = json.loads(status)
                        j[1] = str(uuid.uuid4())
                        await conn.send(json.dumps(j))
                    self._queue_event.set()
                    await self.receive_secondary_messages()
                    if "ban" in (conn.close_reason or "").lower():
                        banned = True
                except Exception as e:
                    logger.warning(f"{self.charger_id} secondary unavailable: {e}")
                self.secondary_connection = None
                self.balance.set_secondary(False)
                if banned:
                    delay = 900
                elif connected and time.monotonic() - connected > 300:
                    delay = 30
                logger.info(f"{self.charger_id} next attempt to reach the secondary in {delay} s")
                self.sec.not_before = time.monotonic() + delay
                delay = min(delay * 2, 900)
        finally:
            worker.cancel()

    async def watchdog(self):
        """Watch time vs. timestamp updated by receiving messages from charger."""
        while True:
            # And ... sleep
            await asyncio.sleep(config.getint("host", "watchdog_interval", 30))

            elapsed = time.time() - self._last_charger_update
            if elapsed > config.getint("host", "watchdog_stale", 300):
                logger.error(f"{self.charger_id} Watch dog no for {elapsed} seconds. Closing connections")
                return

# Connection handler (charger connects)
async def on_connect(websocket: websockets.asyncio.server.ServerConnection):
    logger.debug('Connection request', websocket.request)
    # Determine charger_id (final part of path)
    path = websocket.request.path
    charger_id = path.strip("/")
    logger.info(f'{charger_id} connection request')
    # Optional allow-list of charger ids (protects against other devices on the network)
    allowed = [x.strip() for x in config.get("host", "allowed_chargers", fallback="").split(",") if x.strip()]
    if allowed and charger_id not in allowed:
        logger.warning(f'{charger_id} rejected: not in allowed_chargers')
        await websocket.close(1008, "charger not allowed")
        return

    try:
        # Delete any existing charger setup
        if charger_id in OCPP2WProxy.proxy_list:
            await OCPP2WProxy.proxy_list[charger_id].close()
            del OCPP2WProxy.proxy_list[charger_id]

        # Setup
        proxy = OCPP2WProxy(websocket=websocket, charger_id=charger_id)

        # Connect and run proxy operations
        await proxy.run()

    except Exception as e:
        logger.error(f'{charger_id} Error creating OCPP2WProxy: {e}')
    finally:
        logger.info(f"{charger_id} closed/done")


# Main. Decode arguments, setup handler
async def main():
    parser = argparse.ArgumentParser(
        description='ocpp-2w-proxy: A two way OCPP proxy')
    parser.add_argument('--version', action='version',
                        version=f'%(prog)s {__version__}')
    parser.add_argument(
        "--config",
        type=str,
        default="ocpp-2w-proxy.ini",
        help="Configuration file (INI format). Default ocpp-2w-proxy.ini",
    )
    args = parser.parse_args()

    # Read config. config object is then available (via config import) to all.
    logger.warning(f"Reading config from {args.config}")
    config.read(args.config)

    # Adjust log levels
    for logger_name in config["logging"]:
        logger.warning(f'Setting log level for {logger_name} to {config.get("logging", logger_name)}')
        logging.getLogger(logger_name).setLevel(level=config.get("logging", logger_name))

    # Status to Home Assistant over MQTT: broker from [mqtt], otherwise from the Supervisor
    if config.has_section("mqtt"):
        Balance.publisher = status.MqttPublisher(dict(config["mqtt"]))
    elif os.environ.get("SUPERVISOR_TOKEN"):
        Balance.publisher = status.MqttPublisher()
    for charger_id in config.get("host", "allowed_chargers", fallback="").split(","):
        if charger_id.strip():
            Balance.get(charger_id.strip())

    # Get host config
    host = config.get("host", "addr")
    port = config.get("host", "port")
    cert_chain = config.get("host", "cert_chain", fallback=None)
    cert_key = config.get("host", "cert_key", fallback=None)
    logger.debug(f"host: {host}, port: {port}, cert_chain: {cert_chain}, cert_key: {cert_key}")

    # Start server, either ws:// or wss://
    if cert_chain and cert_key:
        ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ssl_context.load_cert_chain(certfile=cert_chain, keyfile=cert_key)
        server = await websockets.serve(
            on_connect,
            host,
            port,
            subprotocols=["ocpp1.6", "ocpp2.0.1"],
            ssl=ssl_context,
            ping_timeout=config.getint("host", "ping_timeout"),
        )
    else:
        server = await websockets.serve(
            on_connect,
            host,
            port,
            subprotocols=["ocpp1.6", "ocpp2.0.1"],
            ping_timeout=config.getint("host", "ping_timeout"),
        )

    logger.info("Proxy ready. Waiting for new connections...")
    await server.wait_closed()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        exit(0)
