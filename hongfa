"""
Rajawali Kontrol Utama - Hongfa Smart MCB dashboard  (single-file version)

    ESP32 (KhursLabs) --MQTT--> broker --> this app (subscribe + SQLite)
    dashboard button  --MQTT--> ESP32 --Modbus--> breaker

Deploy on Streamlit Community Cloud:
  - repo needs just this file + requirements.txt
  - Streamlit -> Advanced settings -> Secrets:
        broker_host = "broker.emqx.io"
        broker_port = 1883
        topic_root  = "rkl-hongfa-9f3a7c2e"
        devices     = "1,2,3"
        [device_names]
        1 = "MCB 1"
        2 = "MCB 2"
        3 = "MCB 3"
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import paho.mqtt.client as mqtt

# =========================================================================
#  Settings  (Streamlit secrets override these defaults)
# =========================================================================
def cfg(key, default):
    try:
        return st.secrets.get(key, default)
    except Exception:
        return default


BROKER_HOST = cfg("broker_host", "broker.emqx.io")
BROKER_PORT = int(cfg("broker_port", 1883))
BROKER_TRANSPORT = cfg("broker_transport", "tcp")     # "tcp" or "websockets"
BROKER_TLS = bool(cfg("broker_tls", False))
BROKER_USER = cfg("broker_username", "")
BROKER_PASS = cfg("broker_password", "")
TOPIC_ROOT = str(cfg("topic_root", "rkl-hongfa-9f3a7c2e")).rstrip("/")

DEVICES = [int(x) for x in str(cfg("devices", "1,2,3")).split(",")]
_names = dict(cfg("device_names", {}))
DEVICE_NAMES = {d: f"MCB {d}" for d in DEVICES}
DEVICE_NAMES.update({int(k): v for k, v in _names.items()})

DB_PATH = os.environ.get("MCB_DB_PATH", os.path.join(os.path.dirname(__file__), "data", "readings.db"))
BRAND, GOLD = "#2f5aa8", "#c9a15a"

st.set_page_config(page_title="Rajawali - Hongfa MCB Monitor", page_icon="⚡", layout="wide")
st.markdown(
    """<style>
      [data-testid="stMetricValue"] { font-size: 1.35rem; }
      [data-testid="stMetricLabel"] p { font-size: 0.72rem; }
      .block-container { padding-top: 2.2rem; max-width: 1500px; }
    </style>""",
    unsafe_allow_html=True,
)

# =========================================================================
#  SQLite storage
# =========================================================================
_init_lock = threading.Lock()
_initialised = False
_SWITCH_TO_INT = {"open": 0, "closed": 1, "opening": 2}


@contextmanager
def _conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA busy_timeout=5000")
        yield con
        con.commit()
    finally:
        con.close()


def db_init():
    global _initialised
    with _init_lock:
        if _initialised:
            return
        with _conn() as con:
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS readings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    device INTEGER NOT NULL, ts INTEGER NOT NULL,
                    current REAL, voltage REAL, power REAL, energy REAL,
                    temperature REAL, frequency REAL, pf REAL,
                    sw INTEGER, online INTEGER
                );
                CREATE INDEX IF NOT EXISTS idx_readings_dev_ts ON readings(device, ts);
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts INTEGER NOT NULL, device INTEGER, type TEXT, detail TEXT
                );
                """
            )
        _initialised = True


def _num(v):
    try:
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def db_insert_reading(msg: dict):
    db_init()
    sw = msg.get("switch_raw")
    if sw is None:
        sw = _SWITCH_TO_INT.get(str(msg.get("switch", "")).lower())
    row = (
        int(msg["device"]), int(msg.get("ts") or time.time()),
        _num(msg.get("current")), _num(msg.get("voltage")),
        _num(msg.get("power")), _num(msg.get("energy_kwh")),
        _num(msg.get("temperature")), _num(msg.get("frequency")), _num(msg.get("pf")),
        sw, 0 if msg.get("online") is False else 1,
    )
    with _conn() as con:
        con.execute(
            "INSERT INTO readings (device, ts, current, voltage, power, energy, "
            "temperature, frequency, pf, sw, online) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            row,
        )


def db_add_event(device, type_, detail):
    db_init()
    with _conn() as con:
        con.execute("INSERT INTO events (ts, device, type, detail) VALUES (?,?,?,?)",
                    (int(time.time()), device, type_, detail))


def db_recent_events(limit=60):
    db_init()
    with _conn() as con:
        return [dict(r) for r in con.execute(
            "SELECT * FROM events ORDER BY ts DESC LIMIT ?", (limit,))]


def db_history(device, since_ts, bucket_s):
    db_init()
    with _conn() as con:
        return [dict(r) for r in con.execute(
            f"""SELECT (ts/{bucket_s})*{bucket_s} AS t,
                       AVG(current) current, AVG(voltage) voltage, AVG(power) power,
                       MAX(energy) energy, AVG(temperature) temperature,
                       AVG(frequency) frequency, AVG(pf) pf
                FROM readings WHERE device=? AND ts>=? AND online=1
                GROUP BY t ORDER BY t""", (device, since_ts))]


def db_monthly(device, year):
    db_init()
    with _conn() as con:
        return [dict(r) for r in con.execute(
            """SELECT strftime('%m', ts,'unixepoch','localtime') AS month,
                      MAX(energy)-MIN(energy) AS kwh,
                      AVG(power) avg_power, MAX(current) peak_current,
                      AVG(temperature) avg_temp
               FROM readings WHERE device=? AND online=1
                 AND strftime('%Y', ts,'unixepoch','localtime')=?
               GROUP BY month ORDER BY month""", (device, str(year)))]


def db_years():
    db_init()
    with _conn() as con:
        return [int(r["y"]) for r in con.execute(
            "SELECT DISTINCT strftime('%Y', ts,'unixepoch','localtime') y "
            "FROM readings ORDER BY y DESC") if r["y"]]


# =========================================================================
#  MQTT collector  (one background client shared by the whole app)
# =========================================================================
class Collector:
    def __init__(self):
        self._lock = threading.Lock()
        self.latest, self.last_rx = {}, {}
        self.connected = False
        self.last_error = ""
        self.logger_status = "unknown"

        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                  client_id=f"rkl-streamlit-{int(time.time())}",
                                  transport=BROKER_TRANSPORT)
        if BROKER_TRANSPORT == "websockets":
            self.client.ws_set_options(path="/mqtt")
        if BROKER_USER:
            self.client.username_pw_set(BROKER_USER, BROKER_PASS)
        if BROKER_TLS:
            self.client.tls_set()
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = lambda *a: setattr(self, "connected", False)
        self.client.on_message = self._on_message

        db_init()
        try:
            self.client.connect_async(BROKER_HOST, BROKER_PORT, keepalive=30)
            self.client.loop_start()
        except Exception as exc:
            self.last_error = str(exc)

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        failed = getattr(reason_code, "is_failure", None)
        if (failed is False) or (reason_code == 0):
            self.connected = True
            self.last_error = ""
            client.subscribe([(f"{TOPIC_ROOT}/mcb/+/telemetry", 0),
                              (f"{TOPIC_ROOT}/mcb/+/cmd/result", 0),
                              (f"{TOPIC_ROOT}/status", 0)])
        else:
            self.connected = False
            self.last_error = f"connect refused: {reason_code}"

    def _on_message(self, client, userdata, msg):
        try:
            if msg.topic == f"{TOPIC_ROOT}/status":
                self.logger_status = msg.payload.decode(errors="replace")
                db_add_event(None, "logger", self.logger_status)
                return
            parts = msg.topic.split("/")
            device, leaf = int(parts[-2]), parts[-1]
            payload = json.loads(msg.payload.decode())
            if leaf == "telemetry":
                db_insert_reading(payload)
                with self._lock:
                    self.latest[device] = payload
                    self.last_rx[device] = time.time()
            elif leaf == "result":
                db_add_event(device, "cmd_result", json.dumps(payload))
        except Exception as exc:
            self.last_error = f"bad msg on {msg.topic}: {exc}"

    @property
    def newest_rx(self):
        with self._lock:
            return max(self.last_rx.values(), default=0.0)

    def is_live(self, within=15.0):
        return self.connected or (time.time() - self.newest_rx < within)

    def snapshot(self, device, offline_after=20.0):
        with self._lock:
            data = dict(self.latest.get(device, {}))
            rx = self.last_rx.get(device)
        data["_online"] = bool(rx) and (time.time() - rx < offline_after) and data.get("online") is not False
        data["_last_seen"] = rx
        return data

    def publish_command(self, device, action):
        info = self.client.publish(f"{TOPIC_ROOT}/mcb/{device}/cmd", action.upper(), qos=1)
        db_add_event(device, "cmd", action.upper())
        return info.rc == mqtt.MQTT_ERR_SUCCESS


@st.cache_resource(show_spinner="Connecting to MQTT broker...")
def get_collector():
    return Collector()


col = get_collector()

METRICS = {"power": ("Power", "W"), "current": ("Current", "A"), "voltage": ("Voltage", "V"),
           "energy": ("Energy", "kWh"), "temperature": ("Temperature", "C"),
           "frequency": ("Frequency", "Hz"), "pf": ("Power factor", "")}
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def fmt(v, dp):
    try:
        return f"{float(v):.{dp}f}"
    except (TypeError, ValueError):
        return "-"


# =========================================================================
#  UI
# =========================================================================
h1, h2 = st.columns([3, 1.4], vertical_alignment="center")
with h1:
    st.markdown("### Hongfa Smart MCB Monitor")
    st.caption("PT. Rajawali Kontrol Utama  -  KhursLabs ESP32-S3  -  RS485 / Modbus / MQTT")
with h2:
    status_box = st.empty()


@st.fragment(run_every=3)
def render_status():
    with status_box.container():
        if col.is_live():
            st.success("broker online", icon="🟢")
        else:
            st.error("broker offline" + (f" - {col.last_error}" if col.last_error else ""), icon="🔴")
        st.caption(f"`{BROKER_HOST}:{BROKER_PORT}`  -  logger: {col.logger_status}")


render_status()
st.divider()
tab_live, tab_trend, tab_month, tab_log = st.tabs(["Live & control", "Trend", "Monthly", "Activity"])


@st.fragment(run_every=3)
def live_panel():
    for c, dev in zip(st.columns(len(DEVICES)), DEVICES):
        s = col.snapshot(dev)
        with c.container(border=True):
            online = s.get("_online")
            sw = str(s.get("switch", "unknown")).lower()
            state = ("🟢 ON - closed" if sw == "closed" else "🔴 OFF - open" if sw == "open"
                     else f"🟠 {sw}" if online else "⚪ offline")
            st.markdown(f"**{DEVICE_NAMES.get(dev, f'MCB {dev}')}**  -  {state}")
            last = s.get("_last_seen")
            st.caption(f"id {dev} - " + (f"last seen {datetime.fromtimestamp(last):%H:%M:%S}" if last else "no data yet"))

            m = st.columns(3)
            m[0].metric("Volt V", fmt(s.get("voltage"), 1))
            m[1].metric("Curr A", fmt(s.get("current"), 2))
            m[2].metric("Power W", fmt(s.get("power"), 0))
            m = st.columns(3)
            m[0].metric("kWh", fmt(s.get("energy_kwh"), 1))
            m[1].metric("Temp C", fmt(s.get("temperature"), 0))
            m[2].metric("PF", fmt(s.get("pf"), 2))

            b = st.columns(2)
            if b[0].button("Turn ON (close)", key=f"on{dev}", use_container_width=True,
                           disabled=not online, type="primary" if sw != "closed" else "secondary"):
                st.toast(f"{DEVICE_NAMES.get(dev)} -> ON {'sent' if col.publish_command(dev, 'on') else 'FAILED'}")
            if b[1].button("Turn OFF (open)", key=f"off{dev}", use_container_width=True, disabled=not online):
                st.toast(f"{DEVICE_NAMES.get(dev)} -> OFF {'sent' if col.publish_command(dev, 'off') else 'FAILED'}")


with tab_live:
    live_panel()
    st.caption("Cards refresh every 3 s from MQTT. Buttons publish to "
               "`" + TOPIC_ROOT + "/mcb/<id>/cmd`; the ESP32 writes Modbus register 0x01D0.")

RANGES = {"3 h": (3, 60), "12 h": (12, 300), "24 h": (24, 300), "7 d": (168, 1800), "30 d": (720, 10800)}
with tab_trend:
    t = st.columns([1.3, 1.6, 2])
    dev = t[0].selectbox("Breaker", DEVICES, format_func=lambda d: DEVICE_NAMES.get(d, f"MCB {d}"), key="tdev")
    metric = t[1].selectbox("Metric", list(METRICS),
                            format_func=lambda k: f"{METRICS[k][0]} ({METRICS[k][1]})".strip(), key="tmetric")
    rng = t[2].radio("Range", list(RANGES), index=2, horizontal=True, key="trng")
    hours, bucket = RANGES[rng]
    rows = db_history(dev, int(time.time()) - hours * 3600, bucket)
    if rows:
        df = pd.DataFrame(rows)
        df["t"] = pd.to_datetime(df["t"], unit="s")
        label, unit = METRICS[metric]
        fig = go.Figure(go.Scatter(x=df["t"], y=df[metric], mode="lines",
                                   line=dict(color=BRAND, width=2), fill="tozeroy",
                                   fillcolor="rgba(47,90,168,0.12)", name=label))
        fig.update_layout(height=380, template="plotly_white", yaxis_title=unit or label,
                          margin=dict(l=10, r=10, t=30, b=10))
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No history yet - it fills up while the ESP32 keeps publishing.")

with tab_month:
    years = db_years() or [datetime.now().year]
    m1, m2 = st.columns([1, 3])
    year = m1.selectbox("Year", years, key="myear")
    scope = m2.radio("Show", ["All breakers"] + [DEVICE_NAMES.get(d, f"MCB {d}") for d in DEVICES],
                     horizontal=True, key="mscope")
    sel = DEVICES if scope == "All breakers" else [d for d in DEVICES if DEVICE_NAMES.get(d, f"MCB {d}") == scope]
    palette = [BRAND, GOLD, "#5bb39a", "#b06fb0", "#d98555"]
    fig, table_rows = go.Figure(), []
    for i, d in enumerate(sel):
        mr = {int(r["month"]): r for r in db_monthly(d, year)}
        y = [round(mr[m]["kwh"], 2) if m in mr and mr[m]["kwh"] is not None else None for m in range(1, 13)]
        fig.add_bar(x=MONTHS, y=y, name=f"{DEVICE_NAMES.get(d, f'MCB {d}')} kWh",
                    marker_color=palette[i % len(palette)])
        if i == 0:
            for m in range(1, 13):
                if m in mr:
                    r = mr[m]
                    table_rows.append({"Month": f"{MONTHS[m-1]} {year}", "kWh": round(r["kwh"] or 0, 2),
                                       "Avg W": round(r["avg_power"] or 0),
                                       "Peak A": round(r["peak_current"] or 0, 1),
                                       "Avg C": round(r["avg_temp"] or 0)})
    fig.update_layout(height=380, barmode="group", template="plotly_white",
                      yaxis_title="kWh", margin=dict(l=10, r=10, t=30, b=10))
    st.plotly_chart(fig, use_container_width=True)
    if table_rows:
        st.dataframe(pd.DataFrame(table_rows), use_container_width=True, hide_index=True)
    st.caption("kWh per month = (max - min) of the energy counter in that month.")

with tab_log:
    ev = db_recent_events(60)
    if ev:
        df = pd.DataFrame(ev)
        df["time"] = pd.to_datetime(df["ts"], unit="s")
        st.dataframe(df[["time", "type", "device", "detail"]], use_container_width=True, hide_index=True)
    else:
        st.info("No commands or logger events yet.")

st.caption("PT. Rajawali Kontrol Utama - my reliable electrical solution")
