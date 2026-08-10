"""
Acrel Gateway -> ThingsBoard Bridge
------------------------------------
Sits between Acrel AWT100 Gateway and ThingsBoard.

Flow:
  1. Acrel Gateway connects here (port 1883)
  2. Bridge completes Acrel login handshake (PUBACK + /server login response)
  3. Bridge forwards /data/ telemetry to ThingsBoard via MQTT access token

Usage:
    python main.py --tb-host <thingsboard_host> --tb-token <access_token>
    python main.py --tb-host demo.thingsboard.io --tb-token sirrhhiui1wjx8b2enc9

Arguments:
    --host      Local bind address for Acrel Gateway (default: 0.0.0.0)
    --port      Local listen port for Acrel Gateway (default: 1883)
    --tb-host   ThingsBoard MQTT host (default: demo.thingsboard.io)
    --tb-port   ThingsBoard MQTT port (default: 1883)
    --tb-token  ThingsBoard device access token [REQUIRED]
    --log       Optional log file path
    --version   Print the git revision of this checkout and exit

The startup banner records the git revision, PID and every filter setting, so
a single grep on the log identifies exactly what the live process is running:
    grep -a -A9 'Acrel Gateway -> ThingsBoard Bridge' app.log | tail -11

Telemetry volume control (see TelemetryFilter):
    --min-interval    Min seconds between publishes per meter (default: 30)
    --heartbeat       Force a full resend every N seconds (default: 900)
    --deadband-scale  Multiplier on all deadband thresholds (default: 1.0)
"""
from __future__ import annotations

import argparse
import asyncio
import binascii
import json
import logging
import logging.handlers
import os
import struct
import subprocess
import sys
import time
from datetime import datetime

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

LOG_FORMAT = "%(asctime)s [%(levelname)s] %(message)s"
logging.basicConfig(level=logging.DEBUG, format=LOG_FORMAT, handlers=[])
logger = logging.getLogger("acrel_bridge")


def setup_logging(log_file: str | None = None) -> None:
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.DEBUG)
    console.setFormatter(logging.Formatter(LOG_FORMAT))
    logger.addHandler(console)
    if log_file:
        fh = logging.handlers.RotatingFileHandler(
            log_file, maxBytes=20 * 1024 * 1024, backupCount=1, encoding="utf-8"
        )
        fh.setLevel(logging.DEBUG)
        fh.setFormatter(logging.Formatter(LOG_FORMAT))
        logger.addHandler(fh)


# ---------------------------------------------------------------------------
# Build version
# ---------------------------------------------------------------------------

REPO_DIR = os.path.dirname(os.path.abspath(__file__))


def _git(*args: str) -> str:
    """Run a git command in the repo dir; empty string if it fails for any reason."""
    try:
        out = subprocess.run(
            ("git", "-C", REPO_DIR) + args,
            capture_output=True, text=True, timeout=5,
        )
        return out.stdout.strip() if out.returncode == 0 else ""
    except Exception:
        return ""


def get_version() -> str:
    """
    Identify the code this process is actually running, e.g.
        2d6861a (master, 2026-08-10 18:10:00 +0700)

    Logged into the startup banner so the running process reports its own
    revision: 'git log' on the server only tells you what is checked out on
    disk now, which drifts from the live process whenever a deploy pulls but
    fails to restart. A '-dirty' suffix means uncommitted local edits.

    Best effort -- git may be missing or the deploy may not be a checkout, so
    fall back to reading .git/HEAD and finally to 'unknown'. Never fatal: the
    bridge must start even when it cannot name itself.
    """
    rev = _git("describe", "--always", "--dirty", "--abbrev=7")
    if rev:
        branch = _git("rev-parse", "--abbrev-ref", "HEAD")
        when = _git("log", "-1", "--format=%cd", "--date=iso")
        detail = ", ".join(x for x in (branch, when) if x)
        return f"{rev} ({detail})" if detail else rev

    # git unavailable -- read the ref by hand (no packed-refs support needed
    # for a plain deploy checkout).
    try:
        head = open(os.path.join(REPO_DIR, ".git", "HEAD")).read().strip()
        if head.startswith("ref: "):
            ref_path = os.path.join(REPO_DIR, ".git", *head[5:].split("/"))
            return open(ref_path).read().strip()[:7] + " (from .git/HEAD)"
        return head[:7] + " (detached)"
    except Exception:
        return "unknown"


# ---------------------------------------------------------------------------
# MQTT packet helpers
# ---------------------------------------------------------------------------

PACKET_NAMES = {
    1: "CONNECT", 2: "CONNACK", 3: "PUBLISH", 4: "PUBACK",
    8: "SUBSCRIBE", 9: "SUBACK", 12: "PINGREQ", 13: "PINGRESP", 14: "DISCONNECT",
}


def decode_remaining_length(data: bytes, offset: int) -> tuple[int, int]:
    multiplier, value, consumed = 1, 0, 0
    while True:
        if offset + consumed >= len(data):
            raise ValueError("Incomplete")
        byte = data[offset + consumed]
        consumed += 1
        value += (byte & 0x7F) * multiplier
        multiplier *= 128
        if multiplier > 128 ** 3:
            raise ValueError("Malformed")
        if not (byte & 0x80):
            break
    return value, consumed


def encode_remaining_length(value: int) -> bytes:
    result = []
    while True:
        byte = value % 128
        value //= 128
        if value > 0:
            byte |= 0x80
        result.append(byte)
        if value == 0:
            break
    return bytes(result)


def read_utf8(data: bytes, offset: int) -> tuple[str, int]:
    length = struct.unpack_from("!H", data, offset)[0]
    offset += 2
    return data[offset:offset + length].decode("utf-8", errors="replace"), offset + length


def split_packets(buf: bytes) -> tuple[list[tuple[int, int, bytes, bytes]], bytes]:
    packets = []
    while len(buf) >= 2:
        hbyte = buf[0]
        ptype = (hbyte >> 4) & 0x0F
        try:
            rlen, consumed = decode_remaining_length(buf, 1)
        except ValueError:
            break
        total = 1 + consumed + rlen
        if len(buf) < total:
            break
        raw = buf[:total]
        payload = buf[1 + consumed:total]
        buf = buf[total:]
        packets.append((ptype, hbyte, payload, raw))
    return packets, buf


def build_publish_qos0(topic: str, payload: bytes) -> bytes:
    tb = topic.encode()
    vh = struct.pack("!H", len(tb)) + tb
    rem = vh + payload
    return bytes([0x30]) + encode_remaining_length(len(rem)) + rem


def build_publish_qos1(topic: str, payload: bytes, packet_id: int) -> bytes:
    tb = topic.encode()
    vh = struct.pack("!H", len(tb)) + tb + struct.pack("!H", packet_id)
    rem = vh + payload
    return bytes([0x32]) + encode_remaining_length(len(rem)) + rem


def build_connack(return_code: int = 0, session_present: bool = False) -> bytes:
    return bytes([0x20, 0x02, 0x01 if session_present else 0x00, return_code])


def build_suback(packet_id: int, granted_qos: list[int]) -> bytes:
    body = struct.pack("!H", packet_id) + bytes(granted_qos)
    return bytes([0x90, len(body)]) + body


def build_puback(packet_id: int) -> bytes:
    return bytes([0x40, 0x02]) + struct.pack("!H", packet_id)


def build_pingresp() -> bytes:
    return bytes([0xD0, 0x00])


def build_mqtt_connect(client_id: str, username: str) -> bytes:
    """Build CONNECT packet for ThingsBoard.
    ThingsBoard uses: username=access_token, empty client_id, no password.
    Matches: hex 102200044d5154540482003c0000001473697272...
    """
    proto = b"\x00\x04MQTT\x04"  # protocol name + level 3.1.1
    flags = bytes([0x02 | 0x80])   # clean_session=1, username_flag=1, no password
    keep_alive = struct.pack("!H", 60)

    cid_b = client_id.encode()     # empty string -> \x00\x00
    user_b = username.encode()

    payload = struct.pack("!H", len(cid_b)) + cid_b + struct.pack("!H", len(user_b)) + user_b
    vh = proto + flags + keep_alive
    rem = vh + payload
    return bytes([0x10]) + encode_remaining_length(len(rem)) + rem


def build_subscribe(topic: str, packet_id: int, qos: int = 1) -> bytes:
    tb = topic.encode()
    payload = struct.pack("!H", packet_id) + struct.pack("!H", len(tb)) + tb + bytes([qos])
    return bytes([0x82]) + encode_remaining_length(len(payload)) + payload


# ---------------------------------------------------------------------------
# Parse helpers
# ---------------------------------------------------------------------------

def parse_publish(hbyte: int, payload: bytes) -> dict:
    r: dict = {}
    try:
        r["qos"] = (hbyte >> 1) & 0x03
        r["dup"] = bool(hbyte & 0x08)
        r["retain"] = bool(hbyte & 0x01)
        topic, off = read_utf8(payload, 0)
        r["topic"] = topic
        if r["qos"] > 0:
            r["packet_id"] = struct.unpack_from("!H", payload, off)[0]
            off += 2
        msg = payload[off:]
        r["payload_bytes"] = msg
        try:
            r["payload"] = msg.decode("utf-8")
            r["payload_json"] = json.loads(r["payload"])
        except (UnicodeDecodeError, json.JSONDecodeError):
            r["payload"] = msg.hex()
            r["payload_json"] = None
    except Exception as e:
        r["parse_error"] = str(e)
    return r


def parse_subscribe(payload: bytes) -> dict:
    r: dict = {}
    try:
        r["packet_id"] = struct.unpack_from("!H", payload, 0)[0]
        off, topics = 2, []
        while off < len(payload):
            t, off = read_utf8(payload, off)
            topics.append({"topic": t, "qos": payload[off]}); off += 1
        r["topics"] = topics
    except Exception as e:
        r["parse_error"] = str(e)
    return r


# ---------------------------------------------------------------------------
# ThingsBoard uplink client
# ---------------------------------------------------------------------------

class ThingsBoardClient:
    """Persistent MQTT connection to ThingsBoard for pushing telemetry."""

    TELEMETRY_TOPIC = "v1/devices/me/telemetry"

    def __init__(self, host: str, port: int, token: str):
        self.host = host
        self.port = port
        self.token = token
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._connected = False
        self._packet_id = 0
        self._lock = asyncio.Lock()

    def _next_pid(self) -> int:
        self._packet_id = (self._packet_id % 65535) + 1
        return self._packet_id

    async def update_token(self, new_token: str) -> None:
        """Switch to a new token and reconnect if token changed."""
        if new_token == self.token:
            return
        logger.info(f"[TB] Token changed: {self.token[:8]}... -> {new_token[:8]}...")
        self.token = new_token
        self._connected = False
        if self._writer:
            try:
                self._writer.close()
            except Exception:
                pass
        await self.ensure_connected()

    async def connect(self) -> bool:
        try:
            self._reader, self._writer = await asyncio.open_connection(self.host, self.port)
            pkt = build_mqtt_connect("", self.token)  # ThingsBoard: empty client_id, token as username
            self._writer.write(pkt)
            await self._writer.drain()

            # Read CONNACK
            data = await asyncio.wait_for(self._reader.read(16), timeout=10.0)
            if len(data) >= 4 and data[0] == 0x20:
                rc = data[3]
                if rc == 0:
                    self._connected = True
                    logger.info(f"[TB] Connected to {self.host}:{self.port} -- CONNACK accepted")
                    asyncio.create_task(self._read_loop())
                    return True
                else:
                    codes = {1: "Bad Protocol", 2: "ID Rejected", 3: "Unavailable", 4: "Bad Credentials", 5: "Not Authorized"}
                    logger.error(f"[TB] CONNACK rejected: {rc} -- {codes.get(rc, 'Unknown')}")
            return False
        except Exception as e:
            logger.error(f"[TB] Connect failed: {e}")
            return False

    async def ensure_connected(self, retries: int = 5, delay: float = 3.0) -> bool:
        """Try to connect with retries. Used before publishing."""
        for attempt in range(1, retries + 1):
            if self._connected:
                return True
            logger.info(f"[TB] Connecting attempt {attempt}/{retries} to {self.host}:{self.port} ...")
            if await self.connect():
                return True
            if attempt < retries:
                logger.warning(f"[TB] Retry in {delay}s ...")
                await asyncio.sleep(delay)
        logger.error(f"[TB] All {retries} connection attempts failed")
        return False

    async def _read_loop(self) -> None:
        """Drain incoming TB packets (PUBACKs etc.) silently."""
        buf = b""
        try:
            while self._connected and self._reader:
                chunk = await self._reader.read(4096)
                if not chunk:
                    break
                buf += chunk
                packets, buf = split_packets(buf)
                for ptype, hbyte, payload, raw in packets:
                    name = PACKET_NAMES.get(ptype, f"?({ptype})")
                    logger.debug(f"[TB <-] {name}  hex={binascii.hexlify(raw).decode()}")
                    if ptype == 12:  # PINGREQ from TB (unusual but handle it)
                        if self._writer:
                            self._writer.write(build_pingresp())
        except Exception as e:
            logger.warning(f"[TB] Read loop ended: {e}")
        self._connected = False

    async def publish_telemetry(self, data: dict) -> bool:
        if not self._connected or not self._writer:
            logger.warning("[TB] Not connected, attempting reconnect...")
            if not await self.ensure_connected():
                return False

        async with self._lock:
            try:
                payload = json.dumps(data, ensure_ascii=False).encode()
                pid = self._next_pid()
                pkt = build_publish_qos1(self.TELEMETRY_TOPIC, payload, pid)
                self._writer.write(pkt)
                await self._writer.drain()
                logger.info(f"[TB ->] PUBLISH telemetry  pid={pid}  {len(payload)} bytes")
                logger.debug(f"[TB ->] payload: {json.dumps(data, ensure_ascii=False)}")
                return True
            except Exception as e:
                logger.error(f"[TB] Publish failed: {e}")
                self._connected = False
                return False

    async def disconnect(self) -> None:
        if self._writer:
            try:
                self._writer.write(bytes([0xE0, 0x00]))
                await self._writer.drain()
                self._writer.close()
            except Exception:
                pass
        self._connected = False


# ---------------------------------------------------------------------------
# Acrel data -> ThingsBoard telemetry converter
# ---------------------------------------------------------------------------

METER_DATA_FIELDS = [
    "Va", "Vb", "Vc", "Vab", "Vbc", "Vca", "Freq",
    "Ia", "Ib", "Ic",
    "Wa", "Wb", "Wc", "Wt",
    "varA", "varB", "varC", "Vart",
    "VAa", "VAb", "VAc", "VAt",
    "PFa", "PFb", "PFc", "PFt",
    "PAEt", "NAEt", "PREt", "NREt",
]


def acrel_data_to_tb(data: dict) -> tuple[str, dict]:
    """
    Convert Acrel /data/ payload to ThingsBoard telemetry flat dict.
    Keys are prefixed with meterName to support multi-meter gateways.
    e.g. DTSD1352-1_Va, DTSD1352-1_Wt, DTSD1352-1_PAEt

    Returns (prefix, telemetry) -- the prefix is the per-meter key the
    TelemetryFilter uses to keep its state separate for each meter.

    The Acrel 'time' field is deliberately not forwarded: it changes on every
    single message, so it would defeat change detection, and ThingsBoard
    already stamps every datapoint with its own timestamp.
    """
    meter_name = data.get("meterName", data.get("meterSN", "meter"))
    # Sanitize name for TB key (no spaces, no special chars)
    prefix = meter_name.replace(" ", "_").replace("/", "_")

    tb: dict = {
        f"{prefix}_gwSN":        data.get("gwSN"),
        f"{prefix}_meterSN":     data.get("meterSN"),
        f"{prefix}_meterStatus": data.get("meterStatus"),
        f"{prefix}_ch":          data.get("ch"),
    }
    for field in METER_DATA_FIELDS:
        if field in data:
            tb[f"{prefix}_{field}"] = data[field]

    return prefix, {k: v for k, v in tb.items() if v is not None}


# ---------------------------------------------------------------------------
# Telemetry volume filter
# ---------------------------------------------------------------------------

# Per-field deadband: field -> (relative fraction, absolute floor).
# A value is considered changed when |new - old| >= max(abs_floor, rel * |old|).
# The absolute floor matters most near zero load, where a pure percentage
# threshold becomes so sensitive that it fires on every reading.
_V_BAND    = (0.005, 1.0)    # voltages: already steady, 0.5% / 1 V
_I_BAND    = (0.02,  0.1)    # currents: swing with load, 2% / 0.1 A
_P_BAND    = (0.02,  0.05)   # power (W / var / VA): 2% / 0.05
_PF_BAND   = (0.0,   0.01)   # power factor lives in -1..1, absolute only
_FREQ_BAND = (0.0,   0.02)   # frequency: absolute only
_E_BAND    = (0.0,   0.1)    # energy totals feed billing -- keep it tight

FIELD_THRESHOLDS: dict[str, tuple[float, float]] = {
    **{f: _V_BAND    for f in ("Va", "Vb", "Vc", "Vab", "Vbc", "Vca")},
    **{f: _I_BAND    for f in ("Ia", "Ib", "Ic")},
    **{f: _P_BAND    for f in ("Wa", "Wb", "Wc", "Wt",
                               "varA", "varB", "varC", "Vart",
                               "VAa", "VAb", "VAc", "VAt")},
    **{f: _PF_BAND   for f in ("PFa", "PFb", "PFc", "PFt")},
    **{f: _E_BAND    for f in ("PAEt", "NAEt", "PREt", "NREt")},
    "Freq": _FREQ_BAND,
}


class TelemetryFilter:
    """
    Cuts down what actually reaches ThingsBoard, in three stages:

      1. min_interval -- never publish more than once per N seconds per meter
      2. deadband     -- forward only the fields whose value really moved
      3. heartbeat    -- force a full resend every N seconds so nothing goes
                         stale on the dashboard

    A change of meterStatus bypasses stage 1: it signals a meter dropping out
    or faulting, which must not sit in a throttle window.

    One instance per gateway connection (state is per meter prefix inside it).
    """

    # Non-numeric fields: compared for exact inequality rather than deadband.
    # gwSN / meterSN / ch are constants, so they end up being sent once per
    # connection plus on each heartbeat instead of on every single message.
    STATUS_SUFFIX = "_meterStatus"

    def __init__(self, min_interval: float = 30.0,
                 heartbeat: float = 900.0,
                 scale: float = 1.0) -> None:
        self.min_interval = max(0.0, min_interval)
        self.heartbeat = max(0.0, heartbeat)
        self.scale = max(0.0, scale)
        # Last value actually PUBLISHED per meter -- not merely received.
        self._last_sent: dict[str, dict] = {}
        # monotonic(), never wall clock: an NTP step backwards would otherwise
        # wedge the throttle for as long as the jump.
        self._last_publish: dict[str, float] = {}

    def _changed(self, key: str, old, new) -> bool:
        if self.scale == 0.0:
            return True
        # Strip the meter prefix to look the field up (e.g. DTSD1352-1_Va -> Va)
        field = key.rsplit("_", 1)[-1]
        band = FIELD_THRESHOLDS.get(field)
        if band is None:
            return old != new
        try:
            old_f = float(old)
            new_f = float(new)
        except (TypeError, ValueError):
            return old != new
        rel, floor = band
        threshold = max(floor, rel * abs(old_f)) * self.scale
        return abs(new_f - old_f) >= threshold

    def filter(self, prefix: str, payload: dict) -> dict:
        """Return the subset of `payload` worth publishing ({} = publish nothing)."""
        now = time.monotonic()
        last = self._last_sent.get(prefix)

        # First message for this meter: send everything, establish the baseline.
        if last is None:
            self._last_sent[prefix] = dict(payload)
            self._last_publish[prefix] = now
            return dict(payload)

        # Heartbeat: periodic full snapshot so no key can go stale forever.
        since_publish = now - self._last_publish.get(prefix, now)
        if self.heartbeat and since_publish >= self.heartbeat:
            last.update(payload)
            self._last_publish[prefix] = now
            logger.debug(f"[FILTER] {prefix}: heartbeat, full resend")
            return dict(payload)

        status_key = f"{prefix}{self.STATUS_SUFFIX}"
        status_changed = (status_key in payload
                          and payload[status_key] != last.get(status_key))

        # Throttle -- skipped when the meter status itself changed.
        if self.min_interval and since_publish < self.min_interval and not status_changed:
            return {}

        kept = {k: v for k, v in payload.items() if self._changed(k, last.get(k), v)}
        if not kept:
            return {}

        # Only the fields we actually send become the new baseline. Updating it
        # from every received value would let a slow drift creep past the
        # deadband one sub-threshold step at a time and never be reported.
        last.update(kept)
        self._last_publish[prefix] = now
        return kept


# ---------------------------------------------------------------------------
# Acrel session handler
# ---------------------------------------------------------------------------

class AcrelSession:
    def __init__(self, tb_host: str, tb_port: int,
                 min_interval: float = 30.0,
                 heartbeat: float = 900.0,
                 deadband_scale: float = 1.0):
        self.tb_host = tb_host
        self.tb_port = tb_port
        self.min_interval = min_interval
        self.heartbeat = heartbeat
        self.deadband_scale = deadband_scale

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        peer_str = f"{peer[0]}:{peer[1]}"
        start = datetime.now()
        buf = b""
        client_info: dict = {}
        login_done = False
        # Each connection gets its own ThingsBoard client (own token, own TCP connection)
        tb: ThingsBoardClient | None = None
        # ...and its own filter state. It has to be local to handle(), not on
        # self: one AcrelSession instance serves every connection, so state on
        # self would mix meters from different gateways together. Side benefit:
        # a reconnect resets the baseline and resends one full snapshot.
        flt = TelemetryFilter(self.min_interval, self.heartbeat, self.deadband_scale)

        logger.info(f"[ACREL] New connection from {peer_str}")

        try:
            while True:
                chunk = await reader.read(4096)
                if not chunk:
                    break
                logger.debug(f"[ACREL <-] {peer_str}  {len(chunk)}B  hex={binascii.hexlify(chunk).decode()}")
                buf += chunk

                packets, buf = split_packets(buf)
                for ptype, hbyte, payload, raw in packets:
                    name = PACKET_NAMES.get(ptype, f"?({ptype})")
                    logger.info(f"[ACREL <-] {peer_str}  {name}")

                    # -- CONNECT ------------------------------------------
                    if ptype == 1:
                        try:
                            proto_name, off = read_utf8(payload, 0)
                            level = payload[off]; off += 1
                            flags = payload[off]; off += 1
                            keep_alive = struct.unpack_from("!H", payload, off)[0]; off += 2
                            cid, off = read_utf8(payload, off)
                            username = ""
                            password = ""
                            if flags & 0x80:
                                username, off = read_utf8(payload, off)
                            if flags & 0x40:
                                pwlen = struct.unpack_from("!H", payload, off)[0]; off += 2
                                password = payload[off:off + pwlen].decode("utf-8", errors="replace")
                            client_info = {"client_id": cid, "username": username, "password": password}
                            logger.info(
                                f"  client_id: {cid!r}\n"
                                f"  username : {username!r}\n"
                                f"  password : {password!r}\n"
                                f"  keep_alive: {keep_alive}s"
                            )
                        except Exception as e:
                            logger.warning(f"  CONNECT parse error: {e}")

                        writer.write(build_connack(0, False))
                        await writer.drain()
                        logger.debug(f"[ACREL ->] {peer_str}  CONNACK accepted")

                        # Each device connection gets its own ThingsBoard client
                        # Device password is used as ThingsBoard access token
                        device_password = client_info.get("password", "")
                        if device_password:
                            tb = ThingsBoardClient(self.tb_host, self.tb_port, device_password)
                            logger.info(f"[BRIDGE] {peer_str} -> TB token: {device_password!r}")
                            asyncio.create_task(tb.ensure_connected())
                        else:
                            logger.warning(f"[BRIDGE] {peer_str} has no password -- telemetry will be dropped")

                    # -- SUBSCRIBE ----------------------------------------
                    elif ptype == 8:
                        info = parse_subscribe(payload)
                        for t in info.get("topics", []):
                            logger.info(f"  topic: {t['topic']!r}  qos={t['qos']}")
                        granted = [t["qos"] for t in info.get("topics", [])]
                        writer.write(build_suback(info.get("packet_id", 1), granted))
                        await writer.drain()
                        logger.debug(f"[ACREL ->] {peer_str}  SUBACK")

                    # -- PUBLISH ------------------------------------------
                    elif ptype == 3:
                        info = parse_publish(hbyte, payload)
                        topic = info.get("topic", "")
                        data_json = info.get("payload_json")
                        pid = info.get("packet_id", 0)

                        logger.info(f"  topic: {topic!r}  qos={info.get('qos')}  len={len(info.get('payload_bytes', b''))}")
                        if data_json:
                            logger.info(f"  payload: {json.dumps(data_json, ensure_ascii=False)}")

                        # Always PUBACK immediately for QoS 1
                        if info.get("qos") == 1:
                            writer.write(build_puback(pid))
                            await writer.drain()
                            logger.debug(f"[ACREL ->] {peer_str}  PUBACK pid={pid}")

                        # -- /login -> PUBACK only, no login ACK needed ---
                        # Real db.wiplux.com only sends PUBACK, device proceeds after that
                        if "/login/" in topic:
                            if not login_done:
                                login_done = True
                                logger.info(f"[ACREL] Login received, PUBACK sent -- waiting for /time and /data")
                            else:
                                logger.debug(f"[ACREL] Login retry, PUBACK sent")

                        # -- /time ----------------------------------------
                        elif "/time/" in topic:
                            logger.info(f"[ACREL] Gateway time sync: {data_json}")

                        # -- /data/ -> forward to ThingsBoard -------------
                        elif "/data/" in topic and data_json:
                            prefix, tb_payload = acrel_data_to_tb(data_json)
                            kept = flt.filter(prefix, tb_payload)
                            if not kept:
                                logger.debug(f"[FILTER] meter={prefix!r}  no change -- skipped")
                            elif tb:
                                logger.info(
                                    f"[BRIDGE] meter={prefix!r}  -> ThingsBoard  "
                                    f"{len(kept)}/{len(tb_payload)} fields"
                                )
                                asyncio.create_task(tb.publish_telemetry(kept))
                            else:
                                logger.warning(f"[BRIDGE] No TB client for {peer_str} -- telemetry dropped")

                        # -- /heart/ --------------------------------------
                        elif "/heart/" in topic:
                            logger.info(f"[ACREL] Heartbeat from gwSN={data_json.get('gwSN') if data_json else '?'}")

                    # -- PUBACK (device acks our login response) ----------
                    elif ptype == 4:
                        pid = struct.unpack_from("!H", payload, 0)[0] if len(payload) >= 2 else -1
                        logger.info(f"[ACREL <-] {peer_str}  PUBACK pid={pid} -- device confirmed login ACK")

                    # -- PINGREQ ------------------------------------------
                    elif ptype == 12:
                        writer.write(build_pingresp())
                        await writer.drain()

                    # -- DISCONNECT ---------------------------------------
                    elif ptype == 14:
                        logger.info(f"[ACREL] {peer_str} sent DISCONNECT")

        except (asyncio.IncompleteReadError, ConnectionResetError) as e:
            logger.warning(f"[ACREL] {peer_str} disconnected: {e}")
        finally:
            elapsed = (datetime.now() - start).seconds
            cid = client_info.get("client_id", "?")
            logger.info(f"[ACREL] Session end  {peer_str}  client_id={cid!r}  session={elapsed}s")
            # Clean up this connection's ThingsBoard client
            if tb:
                await tb.disconnect()
                logger.debug(f"[TB] Disconnected TB client for {peer_str}")
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Bridge server
# ---------------------------------------------------------------------------

class AcrelTBBridge:
    def __init__(self, host: str, port: int, tb_host: str, tb_port: int,
                 min_interval: float = 30.0,
                 heartbeat: float = 900.0,
                 deadband_scale: float = 1.0):
        self.host = host
        self.port = port
        self.tb_host = tb_host
        self.tb_port = tb_port
        self.min_interval = min_interval
        self.heartbeat = heartbeat
        self.deadband_scale = deadband_scale

    async def run(self) -> None:
        # Each device connection creates its own ThingsBoardClient using device password as token
        session = AcrelSession(
            self.tb_host, self.tb_port,
            min_interval=self.min_interval,
            heartbeat=self.heartbeat,
            deadband_scale=self.deadband_scale,
        )
        server = await asyncio.start_server(session.handle, self.host, self.port)
        addrs = ", ".join(str(s.getsockname()) for s in server.sockets)
        logger.info(f"[BRIDGE] Listening for Acrel Gateway on {addrs}")
        logger.info(f"[BRIDGE] Forwarding telemetry -> ThingsBoard {self.tb_host}:{self.tb_port}")
        async with server:
            await server.serve_forever()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    version = get_version()
    parser = argparse.ArgumentParser(description="Acrel Gateway -> ThingsBoard Bridge")
    parser.add_argument("--version", action="version", version=f"acrel-bridge {version}")
    parser.add_argument("--host",     default="0.0.0.0")
    parser.add_argument("--port",     type=int, default=1888)
    parser.add_argument("--tb-host",  default="43.228.86.252")
    parser.add_argument("--tb-port",  type=int, default=1883)
    parser.add_argument("--log",      default=None)
    parser.add_argument("--min-interval", type=float, default=30.0,
                        help="Minimum seconds between publishes per meter (0 = off)")
    parser.add_argument("--heartbeat", type=float, default=900.0,
                        help="Force a full resend every N seconds (0 = off)")
    parser.add_argument("--deadband-scale", type=float, default=1.0,
                        help="Multiplier on every deadband threshold (0 = send everything)")
    args = parser.parse_args()

    setup_logging(args.log)
    logger.info("=" * 60)
    logger.info("  Acrel Gateway -> ThingsBoard Bridge")
    logger.info(f"  version   : {version}")
    logger.info(f"  pid       : {os.getpid()}")
    logger.info(f"  listen    : {args.host}:{args.port}")
    logger.info(f"  ThingsBoard: {args.tb_host}:{args.tb_port}")
    logger.info(f"  filter    : min-interval={args.min_interval}s  "
                f"heartbeat={args.heartbeat}s  deadband-scale={args.deadband_scale}")
    logger.info("=" * 60)

    bridge = AcrelTBBridge(
        host=args.host,
        port=args.port,
        tb_host=args.tb_host,
        tb_port=args.tb_port,
        min_interval=args.min_interval,
        heartbeat=args.heartbeat,
        deadband_scale=args.deadband_scale,
    )
    try:
        asyncio.run(bridge.run())
    except KeyboardInterrupt:
        logger.info("[BRIDGE] Shutting down.")


if __name__ == "__main__":
    main()
