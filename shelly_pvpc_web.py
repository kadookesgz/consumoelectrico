from flask import Flask, jsonify, render_template, request, redirect, url_for, flash, Response, session
import requests, sqlite3, threading, time, json, csv, io, sys, asyncio, re, struct, secrets, logging, bisect
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from functools import wraps
from logging.handlers import RotatingFileHandler
from zoneinfo import ZoneInfo
from pathlib import Path
import aiohttp
from esios_api import PVPCData
from pymodbus.client import ModbusTcpClient
from pymodbus import FramerType
from werkzeug.security import generate_password_hash, check_password_hash

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "consumo.db"           # una sola base de datos con todos los equipos
LEGACY_MAIN_DB = BASE_DIR / "shelly.db"      # versiones anteriores: una base de datos por zona
LEGACY_DIR = BASE_DIR / "bd_antiguas"        # ahí se guardan las antiguas tras copiarlas
CONFIG_PATH = BASE_DIR / "config.json"
LOG_PATH = BASE_DIR / "app.log"
PORT = 5000
POLL_SECONDS = 5
GAP_SECONDS = 300
DEFAULT_ZONE = "principal"
PVPC_TZ = ZoneInfo("Europe/Madrid")
ZONE_KEY_RE = re.compile(r"^[a-z0-9_]{1,30}$")
MODELS = {
    "pro_em": "Shelly Pro EM / EM-50 (EM1)",
    "pm_mini_gen3": "Shelly PM Mini Gen3 (PM1)",
    "shelly_switch": "Shelly Plus/Pro 1PM, 2PM, Plug (Switch)",
    "shelly_3em": "Shelly Pro 3EM (EM trifásico)",
    "pm710_modbus": "Schneider PM710 (Modbus TCP)",
}
MODEL_KIND = {"pm710_modbus": "PM710"}   # el resto son Shelly
OFFLINE_SECONDS = 30   # sin lectura correcta durante este tiempo, la tarjeta del equipo se pone en rojo

DEFAULT_ZONES = {
    "principal": {"name": "Principal · Shelly Pro EM-50", "model": "pro_em", "ip": "192.168.4.175", "fixed_costs": True},
    "acuario": {"name": "Acuario · Shelly PM Mini Gen 3", "model": "pm_mini_gen3", "ip": "192.168.4.203"},
    "schneider": {"name": "Schneider PowerLogic PM710", "model": "pm710_modbus", "ip": "192.168.100.206", "port": 502, "slave_id": 1},
}
ZONE_DEFAULTS = {
    "name": "", "model": "pro_em", "ip": "", "port": 502, "slave_id": 1,
    "channel": 0,             # Shelly: canal / id del componente (Pro EM-50 tiene 0 y 1)
    "framer": "tcp",          # PM710: "tcp" = Modbus TCP, "rtu" = RTU sobre TCP (conversor en modo transparente)
    "voltage": "ll",          # PM710: "ll" = media fase-fase (1014), "ln" = media fase-neutro (1016)
    "fixed_costs": False,     # la factura de esta zona incluye término de potencia, alquiler y fijos
    "parent": "",             # zona en la que está incluido este medidor (para el reparto)
    "enabled": True,
    "power_alert_w": 0.0,     # 0 = sin aviso de consumo alto
    "power_alert_minutes": 2,
}
DEFAULTS = {
    "esios_token": "",
    "power_kw_p1": 4.6,
    "power_kw_p2": 4.6,
    "power_price_p1_eur_kw_day": 0.0,
    "power_price_p2_eur_kw_day": 0.0,
    "meter_rent_eur_day": 0.0266,
    "electricity_tax_pct": 5.11269632,
    "vat_pct": 21.0,
    "other_fixed_monthly_eur": 0.0,
    "extra_discount_pct": 0.0,
    "raw_retention_days": 0,  # 0 = conservar todas las lecturas de 5 s
    "admin_password_hash": "",
    "secret_key": "",
    "telegram_token": "",
    "telegram_chat_id": "",
    "offline_alert_minutes": 10,
    "cheap_hours_enabled": False,
    "cheap_hours_count": 3,
    "cheap_hours_time": "20:45",
}

app = Flask(__name__)
log = logging.getLogger("consumo")
config_lock = threading.Lock()
ZONES = {}
ZONE_ERRORS = {}
ZONE_STATE = {}   # zone -> texto mientras se prepara el resumen horario
LAST_OK = {}      # zone -> epoch de la última lectura correcta
LATEST = {}       # zone -> última lectura correcta (para el panel)
POLLERS = {}      # zone -> Thread
STARTED_AT = time.time()

# ---------------------------------------------------------------- configuración

def normalize_zones(zones):
    out = {}
    for key, z in (zones or {}).items():
        out[key] = {**ZONE_DEFAULTS, **z}
    if DEFAULT_ZONE not in out:
        out = {DEFAULT_ZONE: {**ZONE_DEFAULTS, **DEFAULT_ZONES[DEFAULT_ZONE]}, **out}
    return out

def load_config():
    cfg = dict(DEFAULTS)
    if CONFIG_PATH.exists():
        try:
            cfg.update(json.loads(CONFIG_PATH.read_text(encoding="utf-8")))
        except Exception as e:
            log.warning("No se pudo leer config.json: %s", e)
    cfg["zones"] = normalize_zones(cfg.get("zones") or DEFAULT_ZONES)
    return cfg

def save_config(cfg):
    with config_lock:
        tmp = CONFIG_PATH.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
        tmp.replace(CONFIG_PATH)

def reload_zones():
    zones = load_config()["zones"]
    ZONES.clear()
    ZONES.update(zones)

def zone_connection(dev):
    if dev["model"] == "pm710_modbus":
        proto = "RTU sobre TCP" if dev.get("framer") == "rtu" else "Modbus TCP"
        return f"{dev['ip']}:{dev['port']} · {proto} · Slave ID {dev['slave_id']}"
    channel = int(dev.get("channel") or 0)
    return f"{dev['ip']} · canal {channel}" if channel else dev["ip"]

def device_kind(dev):
    return MODEL_KIND.get(dev["model"], "Shelly")

# ---------------------------------------------------------------- base de datos

SCHEMA = """
CREATE TABLE IF NOT EXISTS measurements (
  id INTEGER PRIMARY KEY AUTOINCREMENT, device TEXT NOT NULL, timestamp TEXT NOT NULL, epoch REAL NOT NULL,
  voltage REAL, current REAL, act_power REAL, aprt_power REAL, pf REAL, freq REAL,
  total_kwh REAL NOT NULL, returned_kwh REAL NOT NULL, delta_kwh REAL NOT NULL DEFAULT 0,
  energy_cost_eur REAL NOT NULL DEFAULT 0, pvpc_eur_mwh REAL);
CREATE INDEX IF NOT EXISTS idx_measurements_device_epoch ON measurements(device, epoch);
CREATE TABLE IF NOT EXISTS hourly (
  device TEXT NOT NULL, epoch INTEGER NOT NULL, label TEXT NOT NULL,
  kwh REAL NOT NULL DEFAULT 0, cost_eur REAL NOT NULL DEFAULT 0, priced_kwh REAL NOT NULL DEFAULT 0,
  power_sum REAL NOT NULL DEFAULT 0, power_n INTEGER NOT NULL DEFAULT 0, power_max REAL, power_max_at TEXT,
  PRIMARY KEY (device, epoch));
CREATE INDEX IF NOT EXISTS idx_hourly_epoch ON hourly(epoch);
CREATE TABLE IF NOT EXISTS meta (device TEXT NOT NULL DEFAULT '', key TEXT NOT NULL, value TEXT, PRIMARY KEY (device, key));
CREATE TABLE IF NOT EXISTS pvpc_prices (epoch INTEGER PRIMARY KEY, price_eur_mwh REAL NOT NULL, fetched_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS alerts (
  id INTEGER PRIMARY KEY AUTOINCREMENT, epoch REAL NOT NULL, zone TEXT, kind TEXT NOT NULL,
  message TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 0, resolved_epoch REAL);
"""

@contextmanager
def db(rows=False, path=None):
    c = sqlite3.connect(path or DB_PATH, timeout=30)
    if rows:
        c.row_factory = sqlite3.Row
    try:
        with c:
            yield c
    finally:
        c.close()

def init_db():
    with db() as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.executescript(SCHEMA)
    migrate_legacy_dbs()

def legacy_db_files():
    """Bases de datos de versiones anteriores (una por zona) que aún no se han pasado a consumo.db."""
    out = []
    for path in sorted(BASE_DIR.glob("*.db")):
        if path.resolve() == DB_PATH.resolve():
            continue
        zone = DEFAULT_ZONE if path.name == LEGACY_MAIN_DB.name else path.stem
        if ZONE_KEY_RE.match(zone):
            out.append((zone, path))
    return out

def _table_columns(c, schema, table):
    return [r[1] for r in c.execute(f"PRAGMA {schema}.table_info({table})")]

def migrate_legacy_dbs():
    """
    Copia las bases de datos antiguas (shelly.db, acuario.db, schneider.db…) a consumo.db,
    añadiendo la columna «device», y después las mueve a la carpeta bd_antiguas como copia
    de seguridad. No borra nada. Si una zona ya se importó antes, su archivo no se vuelve a
    importar (para no duplicar lecturas) y se deja donde está.
    """
    for zone, path in legacy_db_files():
        if get_meta("migrated_from", zone):
            log.warning("%s ya se importó antes a consumo.db; no se vuelve a importar. "
                        "Muévelo a otra carpeta para que deje de avisar.", path.name)
            continue
        started = time.time()
        try:
            # Vuelca el WAL al archivo principal antes de leerlo y moverlo.
            with db(path=path) as old:
                old.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            c = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
            try:
                c.execute("ATTACH DATABASE ? AS old", (str(path),))
                tables = {r[0] for r in c.execute("SELECT name FROM old.sqlite_master WHERE type='table'")}
                c.execute("BEGIN")
                n = 0
                if "measurements" in tables:
                    cols = set(_table_columns(c, "old", "measurements"))
                    wanted = ["timestamp", "epoch", "voltage", "current", "act_power", "aprt_power", "pf", "freq",
                              "total_kwh", "returned_kwh", "delta_kwh", "energy_cost_eur", "pvpc_eur_mwh"]
                    defaults = {"returned_kwh": "0", "delta_kwh": "0", "energy_cost_eur": "0"}
                    select = ", ".join(f"COALESCE({k},{defaults[k]})" if k in defaults and k in cols else
                                       (k if k in cols else defaults.get(k, "NULL")) for k in wanted)
                    n = c.execute(f"INSERT INTO measurements(device,{','.join(wanted)}) "
                                  f"SELECT ?, {select} FROM old.measurements ORDER BY epoch", (zone,)).rowcount
                if "hourly" in tables:
                    c.execute("""INSERT OR REPLACE INTO hourly(device,epoch,label,kwh,cost_eur,priced_kwh,power_sum,power_n,power_max,power_max_at)
                                 SELECT ?,epoch,label,kwh,cost_eur,priced_kwh,power_sum,power_n,power_max,power_max_at FROM old.hourly""", (zone,))
                if "meta" in tables:
                    for key, value in c.execute("SELECT key,value FROM old.meta").fetchall():
                        if key in ("hourly_built", "device"):
                            c.execute("INSERT OR REPLACE INTO meta(device,key,value) VALUES(?,?,?)", (zone, key, value))
                        elif key == "cheap_hours_sent":
                            c.execute("INSERT OR REPLACE INTO meta(device,key,value) VALUES('',?,?)", (key, value))
                if "pvpc_prices" in tables:
                    c.execute("INSERT OR IGNORE INTO pvpc_prices SELECT epoch,price_eur_mwh,fetched_at FROM old.pvpc_prices")
                if "alerts" in tables:
                    c.execute("""INSERT INTO alerts(epoch,zone,kind,message,active,resolved_epoch)
                                 SELECT epoch,zone,kind,message,active,resolved_epoch FROM old.alerts ORDER BY epoch""")
                c.execute("INSERT OR REPLACE INTO meta(device,key,value) VALUES(?,?,?)",
                          (zone, "migrated_from", f"{path.name} · {local_stamp(time.time())}"))
                c.execute("COMMIT")
            except Exception:
                if c.in_transaction:
                    c.execute("ROLLBACK")
                raise
            finally:
                c.close()
            LEGACY_DIR.mkdir(exist_ok=True)
            for suffix in ("", "-wal", "-shm"):
                src = path.with_name(path.name + suffix)
                if src.exists():
                    dst = LEGACY_DIR / src.name
                    if dst.exists():
                        dst = LEGACY_DIR / f"{int(time.time())}_{src.name}"
                    src.replace(dst)
            log.info("Importado %s a consumo.db como «%s»: %d lecturas (%.1f s). El original está en %s",
                     path.name, zone, n, time.time() - started, LEGACY_DIR.name)
        except Exception as e:
            log.exception("No se pudo importar %s a consumo.db (el archivo no se ha tocado): %s", path.name, e)

def get_meta(key, device=""):
    with db() as c:
        row = c.execute("SELECT value FROM meta WHERE device=? AND key=?", (device or "", key)).fetchone()
    return row[0] if row else None

def set_meta(key, value, device=""):
    with db() as c:
        c.execute("INSERT OR REPLACE INTO meta(device,key,value) VALUES(?,?,?)", (device or "", key, str(value)))

def local_stamp(epoch):
    return datetime.fromtimestamp(epoch).strftime("%Y-%m-%d %H:%M:%S")

def hour_label(hour_epoch):
    return datetime.fromtimestamp(hour_epoch).strftime("%Y-%m-%d %H")

def day_start(dt):
    return dt.replace(hour=0, minute=0, second=0, microsecond=0)

# ---------------------------------------------------------------- precios PVPC

class PriceIndex:
    """In-memory view of pvpc_prices for fast lookups. A price is valid for at most one hour."""
    def __init__(self, rows):
        rows = sorted(rows)
        self.epochs = [r[0] for r in rows]
        self.prices = [r[1] for r in rows]

    @classmethod
    def load(cls, start=None, end=None):
        with db() as c:
            if start is None:
                rows = c.execute("SELECT epoch,price_eur_mwh FROM pvpc_prices").fetchall()
            else:
                rows = c.execute("SELECT epoch,price_eur_mwh FROM pvpc_prices WHERE epoch>=? AND epoch<?",
                                 (int(start) - 3600, int(end) + 3600)).fetchall()
        return cls(rows)

    def at(self, epoch):
        i = bisect.bisect_right(self.epochs, epoch) - 1
        if i >= 0 and epoch - self.epochs[i] < 3600:
            return self.prices[i]
        return None

    def hour_average(self, hour_epoch):
        lo = bisect.bisect_left(self.epochs, hour_epoch)
        hi = bisect.bisect_left(self.epochs, hour_epoch + 3600)
        values = self.prices[lo:hi]
        if values:
            return sum(values) / len(values)
        return self.at(hour_epoch)

def price_for_epoch(epoch):
    with db() as c:
        row = c.execute("SELECT epoch,price_eur_mwh FROM pvpc_prices WHERE epoch<=? ORDER BY epoch DESC LIMIT 1",
                        (int(epoch),)).fetchone()
    return float(row[1]) if row and epoch - row[0] < 3600 else None

def fetch_pvpc(now_utc=None):
    """
    Descarga el PVPC 2.0TD con `esios_api` (la biblioteca de Home Assistant) y guarda
    todos los precios que devuelve, con su marca de tiempo UTC: el día de `now_utc` y,
    a partir de las 20:00, también el día siguiente. Los precios llegan en €/kWh y se
    guardan en €/MWh. Pasando una fecha pasada descarga ese día (relleno de huecos).
    """
    now_utc = now_utc or datetime.now(timezone.utc)
    token = str(load_config().get("esios_token", "")).strip()

    async def _get_prices():
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=35)) as s:
            api = PVPCData(session=s, tariff="2.0TD", local_timezone=PVPC_TZ,
                           api_token=token or None, sensor_keys=("PVPC",))
            data = await api.async_update_all(current_data=None, now=now_utc)
            return dict(data.sensors.get("PVPC") or {})

    try:
        prices = asyncio.run(_get_prices())
    except Exception as exc:
        raise RuntimeError(f"esios_api (biblioteca de Home Assistant): {exc}") from exc
    rows = [(int(ts.timestamp()), float(p) * 1000.0, time.time()) for ts, p in prices.items() if p is not None]
    if not rows:
        raise RuntimeError("ESIOS no ha devuelto precios para "
                           f"{now_utc.astimezone(PVPC_TZ):%d/%m/%Y}; revisa la conexión y, si hace falta, el token.")
    with db() as c:
        c.executemany("INSERT OR REPLACE INTO pvpc_prices(epoch,price_eur_mwh,fetched_at) VALUES(?,?,?)", rows)
    return len(rows)

FAILED_PRICE_DAYS = {}

def backfill_prices(max_days=10):
    """Descarga precios de días pasados con consumo registrado pero sin precio."""
    try:
        with db() as c:
            days = {r[0] for r in c.execute(
                "SELECT DISTINCT substr(label,1,10) FROM hourly WHERE priced_kwh < kwh - 1e-9")}
    except sqlite3.Error:
        return
    today = datetime.now().date().isoformat()
    pending = [d for d in sorted(days, reverse=True)
               if d <= today and FAILED_PRICE_DAYS.get(d) != today][:max_days]
    for d in pending:
        noon = datetime.strptime(d, "%Y-%m-%d").replace(hour=12, tzinfo=PVPC_TZ)
        try:
            fetch_pvpc(noon.astimezone(timezone.utc))
            FAILED_PRICE_DAYS.pop(d, None)
        except Exception as e:
            FAILED_PRICE_DAYS[d] = today  # no reintentar hasta mañana
            log.warning("Sin precios PVPC para %s: %s", d, e)
        time.sleep(1)

def reprice_all(prices=None):
    """Asigna coste a la energía que se registró sin precio, cuando el precio ya está disponible."""
    with db() as c:
        pending = c.execute("SELECT device,epoch,kwh,priced_kwh FROM hourly WHERE priced_kwh < kwh - 1e-9").fetchall()
        if not pending:
            return 0
        prices = prices or PriceIndex.load()
        fixed = 0
        for device, hour, kwh, priced in pending:
            price = prices.hour_average(hour)
            if price is None:
                continue
            c.execute("UPDATE hourly SET cost_eur=cost_eur+?, priced_kwh=kwh WHERE device=? AND epoch=?",
                      ((kwh - priced) * price / 1000.0, device, hour))
            c.execute("""UPDATE measurements SET pvpc_eur_mwh=?, energy_cost_eur=delta_kwh*?/1000.0
                         WHERE device=? AND epoch>=? AND epoch<? AND pvpc_eur_mwh IS NULL""",
                      (price, price, device, hour, hour + 3600))
            fixed += 1
    return fixed

def refresh_prices():
    try:
        n = fetch_pvpc()
        log.info("PVPC actualizado: %d precios", n)
    except Exception as e:
        log.warning("Aviso PVPC: %s", e)
    backfill_prices()
    try:
        reprice_all(PriceIndex.load())
    except sqlite3.Error as e:
        log.warning("No se pudo recalcular el coste: %s", e)

def hourly_ready(zone):
    try:
        return bool(get_meta("hourly_built", zone))
    except sqlite3.Error:
        return False

def price_refresh_loop():
    # The first run waits (up to 10 min) for the hourly summaries, so it can fill in missing past prices.
    deadline = time.time() + 600
    while time.time() < deadline and not all(hourly_ready(z) for z, d in list(ZONES.items()) if d["enabled"]):
        time.sleep(2)
    while True:
        refresh_prices()
        # Los precios de mañana se publican hacia las 20:15: en esa franja se mira más a menudo.
        hour = datetime.now(PVPC_TZ).hour
        time.sleep(900 if 20 <= hour <= 22 else 3600)

# ---------------------------------------------------------------- lectura de medidores

def rpc(method, params, ip):
    r = requests.get(f"http://{ip}/rpc/{method}", params=params or {}, timeout=4)
    r.raise_for_status()
    return r.json()

def _float32(registers, offset):
    """Decode PM710 IEEE-754 float from two consecutive Modbus registers."""
    return float(struct.unpack(">f", struct.pack(">HH", registers[offset], registers[offset + 1]))[0])

def read_zone(dev):
    """Lee un Shelly o un Schneider PM710 y normaliza sus medidas."""
    ip = dev["ip"]
    if dev["model"] == "pm710_modbus":
        # PM710 direct floating-point map. PDU addresses are one less than
        # the register numbers in the Schneider documentation. Read-only FC03.
        client = ModbusTcpClient(host=ip, port=int(dev.get("port", 502)), timeout=3,
                                 framer=FramerType.RTU if dev.get("framer") == "rtu" else FramerType.SOCKET)
        try:
            if not client.connect():
                raise ConnectionError(f"No se pudo conectar por Modbus TCP a {ip}:{dev.get('port', 502)}")
            response = client.read_holding_registers(address=999, count=22, slave=int(dev.get("slave_id", 1)))
            if response.isError():
                raise RuntimeError(f"Modbus FC03 devolvió error al leer registros PM710 1000–1021: {response}")
            regs = response.registers
            if len(regs) < 22:
                raise RuntimeError(f"Respuesta Modbus incompleta: {len(regs)} registros; se esperaban 22")
            energy_kwh = _float32(regs, 0)      # 1000/1001: total real energy, kWh
            power_kw = _float32(regs, 6)        # 1006/1007: total real power, kW
            pf = _float32(regs, 12)             # 1012/1013: total power factor
            # 1014/1015: average line-line voltage; 1016/1017: average line-neutral voltage
            voltage = _float32(regs, 16 if dev.get("voltage") == "ln" else 14)
            current = _float32(regs, 18)        # 1018/1019: average current
            freq = _float32(regs, 20)           # 1020/1021: frequency, Hz
            values = (energy_kwh, power_kw, voltage, current, freq)
            if not all(map(lambda v: abs(v) < 1e9, values)) or energy_kwh < 0 or voltage < 0 or current < 0 or freq < 0:
                raise RuntimeError(f"Valores PM710 decodificados no válidos: energía={energy_kwh}, potencia={power_kw}, tensión={voltage}, corriente={current}, frecuencia={freq}. Revisar orden de palabras Modbus.")
            status = {"voltage": voltage, "current": current, "act_power": power_kw * 1000.0,
                      "aprt_power": None, "pf": pf, "freq": freq}
            return status, energy_kwh, 0.0
        finally:
            client.close()
    channel = int(dev.get("channel") or 0)
    if dev["model"] == "pro_em":
        status = rpc("EM1.GetStatus", {"id": channel}, ip)
        energy = rpc("EM1Data.GetStatus", {"id": channel}, ip)
        total = float(energy["total_act_energy"]) / 1000.0  # Wh -> kWh
        returned = float(energy.get("total_act_ret_energy", 0)) / 1000.0
        return status, total, returned

    if dev["model"] == "shelly_3em":
        # Pro 3EM in triphase mode: EM.GetStatus (power) + EMData.GetStatus (energy counters, Wh).
        status = rpc("EM.GetStatus", {"id": channel}, ip)
        energy = rpc("EMData.GetStatus", {"id": channel}, ip)
        volts = [v for v in (status.get(f"{p}_voltage") for p in "abc") if v is not None]
        pfs = [v for v in (status.get(f"{p}_pf") for p in "abc") if v is not None]
        normalized = {
            "voltage": sum(volts) / len(volts) if volts else None,
            "current": status.get("total_current"),
            "act_power": status.get("total_act_power"),
            "aprt_power": status.get("total_aprt_power"),
            "pf": sum(pfs) / len(pfs) if pfs else None,
            "freq": status.get("a_freq"),
        }
        return normalized, float(energy["total_act"]) / 1000.0, float(energy.get("total_act_ret", 0)) / 1000.0

    # Shelly PM Mini Gen3 is a power meter without a relay (component PM1); Plus/Pro xPM use Switch.
    method = "Switch.GetStatus" if dev["model"] == "shelly_switch" else "PM1.GetStatus"
    status = rpc(method, {"id": channel}, ip)
    total_wh = (status.get("aenergy") or {}).get("total")
    if total_wh is None:
        # Compatibility fallback for firmware variants with a different energy field.
        total_wh = status.get("total_act_energy", 0)
    returned_wh = (status.get("ret_aenergy") or {}).get("total", 0)
    normalized = {
        "voltage": status.get("voltage"),
        "current": status.get("current"),
        "act_power": status.get("apower", status.get("act_power")),
        # PM Mini Gen3 PM1.GetStatus does not report apparent power or power factor.
        "aprt_power": status.get("aprt_power"),
        "pf": status.get("pf"),
        "freq": status.get("freq"),
    }
    return normalized, float(total_wh or 0) / 1000.0, float(returned_wh or 0) / 1000.0

# ---------------------------------------------------------------- resumen horario

def split_hours(t0, t1):
    """Split [t0, t1) at hour boundaries: [(hour_epoch, start, end), ...]."""
    if t1 <= t0:
        return [(int(t1 // 3600 * 3600), t1, t1)]
    out, t = [], t0
    while t < t1:
        hour = int(t // 3600 * 3600)
        end = min(t1, hour + 3600)
        out.append((hour, t, end))
        t = end
    return out

def spread_energy(t0, t1, kwh, price_at):
    """
    Reparte el consumo medido entre dos lecturas de forma proporcional al tiempo.
    Si la aplicación estuvo parada, el consumo del hueco se distribuye entre sus
    horas en lugar de cargarse entero en la hora de la primera lectura posterior.
    Devuelve [(hour_epoch, kwh, coste_eur, kwh_con_precio)].
    """
    parts = []
    span = t1 - t0
    for hour, a, b in split_hours(t0, t1):
        part = kwh * (b - a) / span if span > 0 else kwh
        price = price_at((a + b) / 2)
        parts.append((hour, part, part * price / 1000.0 if price is not None else 0.0, part if price is not None else 0.0))
    return parts

UPSERT_ENERGY = """INSERT INTO hourly(device,epoch,label,kwh,cost_eur,priced_kwh) VALUES(?,?,?,?,?,?)
    ON CONFLICT(device,epoch) DO UPDATE SET kwh=kwh+excluded.kwh, cost_eur=cost_eur+excluded.cost_eur,
    priced_kwh=priced_kwh+excluded.priced_kwh"""
UPSERT_POWER = """INSERT INTO hourly(device,epoch,label,power_sum,power_n,power_max,power_max_at) VALUES(?,?,?,?,1,?,?)
    ON CONFLICT(device,epoch) DO UPDATE SET power_sum=power_sum+excluded.power_sum, power_n=power_n+1,
    power_max_at=CASE WHEN power_max IS NULL OR excluded.power_max>power_max THEN excluded.power_max_at ELSE power_max_at END,
    power_max=CASE WHEN power_max IS NULL OR excluded.power_max>power_max THEN excluded.power_max ELSE power_max END"""

def record_reading(zone, status, total, returned, now=None, new_device=False):
    """
    Guarda una lectura. El consumo se calcula con el contador de energía del propio equipo
    (kWh totales), no integrando la potencia: si la aplicación estuvo parada, el contador
    sigue contando y la energía del hueco no se pierde (se reparte entre sus horas).
    Con new_device=True no se cuenta consumo desde la lectura anterior (otro contador).
    """
    now = now or time.time()
    stamp = local_stamp(now)
    price_now = price_for_epoch(now)
    with db() as c:
        prev = c.execute("SELECT epoch,total_kwh FROM measurements WHERE device=? ORDER BY epoch DESC LIMIT 1",
                         (zone,)).fetchone()
        # A lower counter means the meter was reset: nothing is counted for that interval.
        delta = total - float(prev[1]) if prev and total >= float(prev[1]) and not new_device else 0.0
        parts = spread_energy(prev[0], now, delta, price_for_epoch) if prev and delta > 0 else []
        c.executemany(UPSERT_ENERGY, [(zone, h, hour_label(h), k, e, p) for h, k, e, p in parts])
        power = status.get("act_power")
        if power is not None:
            hour = int(now // 3600 * 3600)
            c.execute(UPSERT_POWER, (zone, hour, hour_label(hour), float(power), float(power), stamp))
        c.execute("""INSERT INTO measurements(device,timestamp,epoch,voltage,current,act_power,aprt_power,pf,freq,total_kwh,returned_kwh,delta_kwh,energy_cost_eur,pvpc_eur_mwh)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (zone, stamp, now, status.get("voltage"), status.get("current"), power, status.get("aprt_power"),
             status.get("pf"), status.get("freq"), total, returned, delta, sum(p[2] for p in parts), price_now))
    LATEST[zone] = {"epoch": now, "timestamp": stamp, "act_power": power, "voltage": status.get("voltage"),
                    "current": status.get("current"), "pf": status.get("pf"), "freq": status.get("freq"),
                    "total_kwh": total, "returned_kwh": returned}

def build_hourly(zone):
    """Genera el resumen horario a partir de las lecturas ya guardadas (solo la primera vez)."""
    if get_meta("hourly_built", zone):
        return
    ZONE_STATE[zone] = "Preparando el resumen horario del histórico…"
    started = time.time()
    prices = PriceIndex.load()
    hours = {}
    prev_epoch, n = None, 0
    with db() as c:
        for epoch, delta, power, stamp in c.execute(
                "SELECT epoch,delta_kwh,act_power,timestamp FROM measurements WHERE device=? ORDER BY epoch", (zone,)):
            n += 1
            if prev_epoch is not None and delta and delta > 0:
                for h, k, e, p in spread_energy(prev_epoch, epoch, delta, prices.at):
                    acc = hours.setdefault(h, [0.0, 0.0, 0.0, 0.0, 0, None, None])
                    acc[0] += k; acc[1] += e; acc[2] += p
            if power is not None:
                h = int(epoch // 3600 * 3600)
                acc = hours.setdefault(h, [0.0, 0.0, 0.0, 0.0, 0, None, None])
                acc[3] += power; acc[4] += 1
                if acc[5] is None or power > acc[5]:
                    acc[5], acc[6] = power, stamp
            prev_epoch = epoch
        c.execute("DELETE FROM hourly WHERE device=?", (zone,))
        c.executemany("""INSERT INTO hourly(device,epoch,label,kwh,cost_eur,priced_kwh,power_sum,power_n,power_max,power_max_at)
                         VALUES(?,?,?,?,?,?,?,?,?,?)""", [(zone, h, hour_label(h), *v) for h, v in hours.items()])
        c.execute("INSERT OR REPLACE INTO meta(device,key,value) VALUES(?,'hourly_built',?)", (zone, local_stamp(time.time())))
    log.info("Resumen horario de %s: %d lecturas en %d horas (%.1f s)", zone, n, len(hours), time.time() - started)
    ZONE_STATE.pop(zone, None)

def device_signature(dev):
    if dev["model"] == "pm710_modbus":
        return f"{dev['model']}|{dev['ip']}|{dev['port']}|{dev['slave_id']}"
    channel = int(dev.get("channel") or 0)
    return f"{dev['model']}|{dev['ip']}" + (f"|{channel}" if channel else "")

def poller(zone):
    """Lee una zona cada POLL_SECONDS. Termina sola si la zona se borra o se desactiva."""
    try:
        build_hourly(zone)
    except Exception as e:
        ZONE_STATE.pop(zone, None)
        ZONE_ERRORS[zone] = f"No se pudo preparar el resumen horario: {e}"
        log.exception("Error preparando %s", zone)
        return
    known_device = get_meta("device", zone)
    while True:
        dev = ZONES.get(zone)
        if dev is None or not dev["enabled"]:
            ZONE_ERRORS.pop(zone, None)
            return
        started = time.time()
        device = device_signature(dev)
        try:
            status, total, returned = read_zone(dev)
            # If the zone now points to another meter, its counter is unrelated to the previous one.
            record_reading(zone, status, total, returned, new_device=known_device not in (None, device))
            if known_device != device:
                set_meta("device", device, zone)
                known_device = device
            ZONE_ERRORS[zone] = ""
            LAST_OK[zone] = time.time()
        except Exception as e:
            ZONE_ERRORS[zone] = f"{type(e).__name__}: {e}"
            log.warning("Error zona %s (%s): %s", zone, dev["ip"], e)
        time.sleep(max(0.5, POLL_SECONDS - (time.time() - started)))

def start_pollers():
    for zone, dev in list(ZONES.items()):
        thread = POLLERS.get(zone)
        if dev["enabled"] and not (thread and thread.is_alive()):
            ZONE_ERRORS.setdefault(zone, "Esperando primera lectura")
            POLLERS[zone] = threading.Thread(target=poller, args=(zone,), daemon=True, name=f"poller-{zone}")
            POLLERS[zone].start()

def maintenance_loop():
    """Borra las lecturas de 5 s más antiguas que el periodo configurado (el resumen horario se conserva)."""
    while True:
        time.sleep(3600)
        days = int(load_config().get("raw_retention_days") or 0)
        if days <= 0:
            continue
        limit = time.time() - days * 86400
        for zone in list(ZONES):
            try:
                if not get_meta("hourly_built", zone):
                    continue
                with db() as c:
                    # Always keep the latest reading: it is the base for the next counter delta.
                    n = c.execute("""DELETE FROM measurements WHERE device=? AND epoch<?
                                     AND epoch < (SELECT MAX(epoch) FROM measurements WHERE device=?)""",
                                  (zone, limit, zone)).rowcount
                if n:
                    log.info("Borradas %d lecturas de %s anteriores a %s", n, zone, local_stamp(limit))
            except sqlite3.Error as e:
                log.warning("Limpieza de %s: %s", zone, e)

# ---------------------------------------------------------------- avisos

def notify(text):
    cfg = load_config()
    token, chat = cfg.get("telegram_token", "").strip(), str(cfg.get("telegram_chat_id", "")).strip()
    if not token or not chat:
        return False
    r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                      json={"chat_id": chat, "text": text}, timeout=10)
    r.raise_for_status()
    return True

def safe_notify(text):
    try:
        notify(text)
    except Exception as e:
        log.warning("No se pudo enviar el aviso por Telegram: %s", e)

def raise_alert(zone, kind, message, active=True):
    with db() as c:
        if active and c.execute("SELECT 1 FROM alerts WHERE zone IS ? AND kind=? AND active=1", (zone, kind)).fetchone():
            return False
        c.execute("INSERT INTO alerts(epoch,zone,kind,message,active) VALUES(?,?,?,?,?)",
                  (time.time(), zone, kind, message, 1 if active else 0))
    safe_notify(message)
    return True

def resolve_alert(zone, kind, message):
    with db() as c:
        n = c.execute("UPDATE alerts SET active=0, resolved_epoch=? WHERE zone IS ? AND kind=? AND active=1",
                      (time.time(), zone, kind)).rowcount
    if n:
        safe_notify(message)

def check_zone_alerts(cfg, now):
    offline_min = float(cfg.get("offline_alert_minutes") or 0)
    for zone, dev in list(ZONES.items()):
        if not dev["enabled"] or zone in ZONE_STATE:
            continue
        name = dev["name"] or zone
        last = LAST_OK.get(zone, STARTED_AT)
        if offline_min > 0 and now - last > offline_min * 60:
            raise_alert(zone, "sin_conexion", f"⚠️ {name}: sin lecturas desde hace {int((now - last) // 60)} min. "
                        f"Último error: {(ZONE_ERRORS.get(zone) or '—')[:160]}")
        elif zone in LAST_OK and now - LAST_OK[zone] < 60:
            resolve_alert(zone, "sin_conexion", f"✅ {name}: vuelve a responder.")
        limit_w = float(dev.get("power_alert_w") or 0)
        if limit_w > 0:
            minutes = max(1.0, float(dev.get("power_alert_minutes") or 1))
            with db() as c:
                low, n = c.execute("SELECT MIN(act_power), COUNT(*) FROM measurements WHERE device=? AND epoch>=?",
                                   (zone, now - minutes * 60)).fetchone()
            # Only when the whole window is above the limit, so short peaks don't trigger it.
            if n and n >= max(2, minutes * 60 / POLL_SECONDS * 0.5) and low is not None and low > limit_w:
                raise_alert(zone, "consumo_alto", f"⚡ {name}: consumo por encima de {limit_w:.0f} W "
                            f"durante {minutes:g} min (mínimo {low:.0f} W).")
            elif n and low is not None and low <= limit_w:
                resolve_alert(zone, "consumo_alto", f"✅ {name}: el consumo vuelve a estar por debajo de {limit_w:.0f} W.")

def cheapest_hours(day, count):
    """Las `count` horas más baratas del día local `day` (date), o None si aún no hay precios."""
    start = datetime(day.year, day.month, day.day).astimezone().timestamp()
    end = (datetime(day.year, day.month, day.day) + timedelta(days=1)).astimezone().timestamp()
    with db() as c:
        rows = c.execute("SELECT epoch,price_eur_mwh FROM pvpc_prices WHERE epoch>=? AND epoch<?", (start, end)).fetchall()
    by_hour = {}
    for epoch, price in rows:
        by_hour.setdefault(int(epoch // 3600 * 3600), []).append(price)
    if len(by_hour) < 23:
        return None
    hours = sorted((sum(v) / len(v), h) for h, v in by_hour.items())[:count]
    return [(h, p) for p, h in sorted(hours, key=lambda x: x[1])]

def check_cheap_hours(cfg, now):
    if not cfg.get("cheap_hours_enabled"):
        return
    local = datetime.fromtimestamp(now)
    try:
        hh, mm = map(int, str(cfg.get("cheap_hours_time", "20:45")).split(":"))
    except ValueError:
        hh, mm = 20, 45
    if (local.hour, local.minute) < (hh, mm):
        return
    tomorrow = (local + timedelta(days=1)).date()
    if get_meta("cheap_hours_sent") == tomorrow.isoformat():
        return
    hours = cheapest_hours(tomorrow, max(1, int(cfg.get("cheap_hours_count") or 3)))
    if not hours:
        return
    text = f"💡 Horas más baratas mañana {tomorrow:%d/%m}: " + ", ".join(
        f"{datetime.fromtimestamp(h):%H}h ({p / 1000:.3f} €/kWh)".replace(".", ",") for h, p in hours)
    raise_alert(None, "horas_baratas", text, active=False)
    set_meta("cheap_hours_sent", tomorrow.isoformat())

def alert_loop():
    time.sleep(30)
    while True:
        now = time.time()
        cfg = load_config()
        for check in (check_zone_alerts, check_cheap_hours):
            try:
                check(cfg, now)
            except Exception:
                log.exception("Error comprobando avisos")
        time.sleep(30)

# ---------------------------------------------------------------- factura

def bill_for(zone, energy_eur, cfg, localnow):
    """Estimación de factura del mes en curso. El término fijo solo cuenta en las zonas que lo pagan."""
    fixed = bool(ZONES.get(zone, {}).get("fixed_costs"))
    days = localnow.day
    month_days = (localnow.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
    power_cost = meter_cost = other_fixed = 0.0
    if fixed:
        power_cost = (float(cfg["power_kw_p1"]) * float(cfg["power_price_p1_eur_kw_day"]) +
                      float(cfg["power_kw_p2"]) * float(cfg["power_price_p2_eur_kw_day"])) * days
        meter_cost = float(cfg["meter_rent_eur_day"]) * days
        other_fixed = float(cfg["other_fixed_monthly_eur"]) * days / month_days.day
    discount = energy_eur * float(cfg["extra_discount_pct"]) / 100.0
    taxable = max(0.0, energy_eur - discount) + power_cost + other_fixed
    # El impuesto eléctrico no grava el alquiler del contador; el IVA sí.
    elec_tax = taxable * float(cfg["electricity_tax_pct"]) / 100.0
    vat = (taxable + elec_tax + meter_cost) * float(cfg["vat_pct"]) / 100.0
    return {"fixed_costs": fixed, "power_cost": power_cost, "meter_cost": meter_cost, "other_fixed": other_fixed,
            "discount": discount, "taxable_base": taxable, "electricity_tax": elec_tax, "vat": vat,
            "month_total_estimate": taxable + elec_tax + meter_cost + vat}

# ---------------------------------------------------------------- web: seguridad

def admin_required(view):
    @wraps(view)
    def wrapper(*args, **kwargs):
        if load_config().get("admin_password_hash") and not session.get("admin"):
            return redirect(url_for("entrar", next=request.path))
        return view(*args, **kwargs)
    return wrapper

@app.context_processor
def inject_globals():
    cfg = load_config()
    return {"has_password": bool(cfg.get("admin_password_hash")), "is_admin": bool(session.get("admin")),
            "zones": ZONES, "order": zone_order(), "active": ""}

@app.route("/entrar", methods=["GET", "POST"])
def entrar():
    cfg = load_config()
    if request.method == "POST":
        if cfg.get("admin_password_hash") and check_password_hash(cfg["admin_password_hash"], request.form.get("password", "")):
            session.permanent = True
            session["admin"] = True
            target = request.args.get("next", "")
            return redirect(target if target.startswith("/") and not target.startswith("//") else url_for("ajustes"))
        time.sleep(1)
        flash("Contraseña incorrecta.")
    return render_template("entrar.html")

@app.route("/salir")
def salir():
    session.pop("admin", None)
    return redirect(url_for("home"))

# ---------------------------------------------------------------- web: datos comunes

def zone_order():
    """Equipos en orden de visualización: cada zona seguida de las que están dentro de ella."""
    keys = list(ZONES)
    out = []
    for k in keys:
        if not ZONES[k].get("parent") or ZONES[k]["parent"] not in ZONES:
            out.append(k)
            out.extend(c for c in keys if ZONES[c].get("parent") == k)
    out.extend(k for k in keys if k not in out)
    return out

def is_top(zone):
    parent = ZONES.get(zone, {}).get("parent") or ""
    return not parent or parent not in ZONES

def color_slot(zone):
    """Cada equipo tiene un color fijo, según su posición en Ajustes (no según su consumo)."""
    keys = list(ZONES)
    return keys.index(zone) % 8 if zone in keys else 7

def last_reading(zone, c=None):
    if zone in LATEST:
        return LATEST[zone]
    def q(conn):
        return conn.execute("""SELECT epoch,timestamp,act_power,voltage,current,pf,freq,total_kwh,returned_kwh
                               FROM measurements WHERE device=? ORDER BY epoch DESC LIMIT 1""", (zone,)).fetchone()
    if c is not None:
        row = q(c)
    else:
        with db(rows=True) as conn:
            row = q(conn)
    return dict(row) if row else None

def device_status(zone, now, last=None):
    """Estado de conexión de un equipo para las tarjetas: online, sin respuesta o desactivado."""
    dev = ZONES[zone]
    last_ok = LAST_OK.get(zone) or (last or {}).get("epoch")
    online = bool(dev["enabled"] and zone in LAST_OK and now - LAST_OK[zone] < OFFLINE_SECONDS)
    state = "online" if online else ("off" if not dev["enabled"] else ("starting" if zone in ZONE_STATE or
            (zone not in LAST_OK and now - STARTED_AT < OFFLINE_SECONDS) else "offline"))
    return {"online": online, "state": state, "last_ok": local_stamp(last_ok) if last_ok else None,
            "age_seconds": now - last_ok if last_ok else None,
            "error": ZONE_STATE.get(zone) or ZONE_ERRORS.get(zone, "")}

def energy_by_device(c, start, end, width=None):
    """{device: {label: (kwh, cost, priced_kwh)}} o, sin width, {device: (kwh, cost, priced_kwh)}."""
    if width is None:
        rows = c.execute("""SELECT device, SUM(kwh), SUM(cost_eur), SUM(priced_kwh) FROM hourly
                            WHERE epoch>=? AND epoch<? GROUP BY device""", (start, end)).fetchall()
        return {r[0]: (float(r[1] or 0), float(r[2] or 0), float(r[3] or 0)) for r in rows}
    out = {}
    for dev, lbl, kwh, cost, priced in c.execute(f"""SELECT device, substr(label,1,{width}) lbl, SUM(kwh), SUM(cost_eur),
            SUM(priced_kwh) FROM hourly WHERE epoch>=? AND epoch<? GROUP BY device, lbl""", (start, end)):
        out.setdefault(dev, {})[lbl] = (float(kwh or 0), float(cost or 0), float(priced or 0))
    return out

def stacked_series(per_device, labels):
    """
    Series para barras apiladas. Si un equipo está dentro de otro (campo «Dentro de»), el de
    fuera aparece como «Resto de …» (su consumo menos el de los de dentro), para no contar dos veces.
    """
    series = []
    for zone in zone_order():
        dev = ZONES[zone]
        values = [per_device.get(zone, {}).get(l, (0.0,))[0] for l in labels]
        children = [k for k in ZONES if ZONES[k].get("parent") == zone]
        rest = False
        if children and is_top(zone):
            for ch in children:
                ch_values = [per_device.get(ch, {}).get(l, (0.0,))[0] for l in labels]
                values = [v - cv for v, cv in zip(values, ch_values)]
            values = [max(0.0, v) for v in values]
            rest = True
        series.append({"zone": zone, "name": (f"Resto de {dev['name'] or zone}" if rest else dev["name"] or zone),
                       "slot": color_slot(zone), "rest": rest, "data": [round(v, 6) for v in values]})
    return series

def device_rows(totals, previous=None):
    """Tabla de acumulados por equipo, con «Resto de …» para las zonas que contienen otras."""
    top_total = sum(totals.get(z, (0,))[0] for z in ZONES if is_top(z))
    rows = []
    for zone in zone_order():
        dev = ZONES[zone]
        kwh, cost, priced = totals.get(zone, (0.0, 0.0, 0.0))
        prev = (previous or {}).get(zone, (0.0, 0.0, 0.0))
        rows.append({"zone": zone, "name": dev["name"] or zone, "kind": device_kind(dev), "parent": "" if is_top(zone) else dev["parent"],
                     "slot": color_slot(zone), "kwh": kwh, "cost_eur": cost, "avg_price_eur_kwh": avg_price(cost, priced),
                     "pct": kwh / top_total * 100 if top_total else None, "prev_kwh": prev[0], "prev_cost_eur": prev[1]})
        children = [k for k in ZONES if ZONES[k].get("parent") == zone]
        if children and is_top(zone):
            ck = sum(totals.get(ch, (0,))[0] for ch in children)
            cc = sum(totals.get(ch, (0, 0))[1] for ch in children)
            rk, rc = max(0.0, kwh - ck), max(0.0, cost - cc)
            rows.append({"zone": f"{zone}__resto", "name": f"Resto de {dev['name'] or zone}", "parent": zone, "rest": True,
                         "slot": color_slot(zone), "kwh": rk, "cost_eur": rc, "avg_price_eur_kwh": avg_price(rc, rk) if rk else None,
                         "pct": rk / top_total * 100 if top_total else None})
    return rows, top_total

def avg_price(cost, priced_kwh):
    return cost / priced_kwh if priced_kwh else None

def active_alerts(limit=10):
    with db(rows=True) as c:
        rows = c.execute("""SELECT epoch,zone,kind,message,active FROM alerts
            WHERE active=1 OR epoch>=? ORDER BY active DESC, epoch DESC LIMIT ?""", (time.time() - 86400, limit)).fetchall()
    return [{"time": local_stamp(r["epoch"])[:16], "zone": r["zone"], "kind": r["kind"], "message": r["message"],
             "active": bool(r["active"])} for r in rows]

# ---------------------------------------------------------------- web: panel

@app.route("/")
def home():
    return render_template("index.html", active="panel")

@app.route("/api/panel")
def api_panel():
    now = time.time()
    localnow = datetime.now().astimezone()
    daystart = day_start(localnow)
    monthstart = daystart.replace(day=1)
    days14 = day_start(localnow - timedelta(days=13))
    hours_today = [hour_label(h)[:13] for h in range(int(daystart.timestamp()), int(now) + 1, 3600)]
    day_labels = [(days14 + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(14)]
    with db(rows=True) as c:
        today = energy_by_device(c, daystart.timestamp(), now + 3600)
        month = energy_by_device(c, monthstart.timestamp(), now + 3600)
        by_hour = energy_by_device(c, daystart.timestamp(), now + 3600, 13)
        by_day = energy_by_device(c, days14.timestamp(), now + 3600, 10)
        lasts = {z: last_reading(z, c) for z in ZONES}
        price_count = c.execute("SELECT COUNT(*) FROM pvpc_prices").fetchone()[0]
    devices = []
    tot = {"power_w": 0.0, "today_kwh": 0.0, "today_eur": 0.0, "month_kwh": 0.0, "month_eur": 0.0,
           "online": 0, "enabled": 0}
    for zone in zone_order():
        dev, last = ZONES[zone], lasts[zone]
        st = device_status(zone, now, last)
        t, m = today.get(zone, (0.0, 0.0, 0.0)), month.get(zone, (0.0, 0.0, 0.0))
        devices.append({"zone": zone, "name": dev["name"] or zone, "kind": device_kind(dev), "model": MODELS.get(dev["model"], dev["model"]),
                        "connection": zone_connection(dev), "enabled": dev["enabled"], "parent": "" if is_top(zone) else dev["parent"],
                        "parent_name": "" if is_top(zone) else (ZONES[dev["parent"]]["name"] or dev["parent"]),
                        "slot": color_slot(zone), **st,
                        "power_w": (last or {}).get("act_power") if st["online"] else None,
                        "voltage": (last or {}).get("voltage"), "current": (last or {}).get("current"), "pf": (last or {}).get("pf"),
                        "counter_kwh": (last or {}).get("total_kwh"),
                        "today_kwh": t[0], "today_eur": t[1], "month_kwh": m[0], "month_eur": m[1]})
        if dev["enabled"]:
            tot["enabled"] += 1
            tot["online"] += 1 if st["online"] else 0
        if is_top(zone):
            if st["online"] and last and last.get("act_power") is not None:
                tot["power_w"] += float(last["act_power"])
            tot["today_kwh"] += t[0]; tot["today_eur"] += t[1]; tot["month_kwh"] += m[0]; tot["month_eur"] += m[1]
    offline = [d for d in devices if d["state"] == "offline"]
    return jsonify(now=local_stamp(now), price_now=price_for_epoch(now), price_count=int(price_count), totals=tot,
                   devices=devices, offline=[{"zone": d["zone"], "name": d["name"], "last_ok": d["last_ok"], "error": d["error"]} for d in offline],
                   today_hours={"labels": [l[11:13] + " h" for l in hours_today], "series": stacked_series(by_hour, hours_today)},
                   last_days={"labels": [l[8:10] + "/" + l[5:7] for l in day_labels], "series": stacked_series(by_day, day_labels)},
                   alerts=active_alerts())

@app.route("/api/avisos")
def api_avisos():
    with db(rows=True) as c:
        rows = c.execute("SELECT * FROM alerts ORDER BY epoch DESC LIMIT 200").fetchall()
    return jsonify([{**dict(r), "time": local_stamp(r["epoch"]),
                     "resolved": local_stamp(r["resolved_epoch"]) if r["resolved_epoch"] else None} for r in rows])

# ---------------------------------------------------------------- web: acumulados

PERIODS = ("dia", "semana", "mes", "anio", "rango")
HISTORY_GROUPS = {"hora": 13, "dia": 10, "mes": 7}

def add_months(d, n):
    m = d.month - 1 + n
    return d.replace(year=d.year + m // 12, month=m % 12 + 1, day=1)

def period_bounds(args):
    """(inicio, fin, agrupación, título, fecha_anterior, fecha_siguiente) en hora local. ValueError si no es válido."""
    period = args.get("periodo", "mes")
    if period not in PERIODS:
        raise ValueError("Periodo no válido")
    try:
        if period == "rango":
            a = datetime.strptime(args.get("desde", ""), "%Y-%m-%d")
            b = datetime.strptime(args.get("hasta", ""), "%Y-%m-%d") + timedelta(days=1)
        else:
            ref = datetime.strptime(args.get("fecha") or datetime.now().strftime("%Y-%m-%d"), "%Y-%m-%d")
    except ValueError:
        raise ValueError("Fechas no válidas: usa el formato AAAA-MM-DD")
    meses = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"]
    if period == "dia":
        a = ref; b = a + timedelta(days=1); group = "hora"; title = f"{a:%d/%m/%Y}"
        prev, nxt = a - timedelta(days=1), b
    elif period == "semana":
        a = ref - timedelta(days=ref.weekday()); b = a + timedelta(days=7); group = "dia"
        title = f"Semana del {a:%d/%m} al {b - timedelta(days=1):%d/%m/%Y}"
        prev, nxt = a - timedelta(days=7), b
    elif period == "mes":
        a = ref.replace(day=1); b = add_months(a, 1); group = "dia"; title = f"{meses[a.month - 1].capitalize()} de {a.year}"
        prev, nxt = add_months(a, -1), b
    elif period == "anio":
        a = ref.replace(month=1, day=1); b = a.replace(year=a.year + 1); group = "mes"; title = f"Año {a.year}"
        prev, nxt = a.replace(year=a.year - 1), b
    else:
        if b <= a:
            raise ValueError("La fecha final debe ser igual o posterior a la inicial")
        days = (b - a).days
        group = "hora" if days <= 3 else ("dia" if days <= 92 else "mes")
        title = f"Del {a:%d/%m/%Y} al {b - timedelta(days=1):%d/%m/%Y}"
        prev = nxt = None
    return period, a, b, group, title, prev, nxt

def bucket_labels(a, b, group):
    """Todas las etiquetas del periodo (también las que no tienen datos), en el formato de hourly.label."""
    out = []
    if group == "hora":
        t = a.astimezone().timestamp()
        end = b.astimezone().timestamp()
        while t < end:
            lbl = hour_label(t)
            if lbl not in out:
                out.append(lbl)
            t += 3600
    elif group == "dia":
        d = a
        while d < b:
            out.append(d.strftime("%Y-%m-%d")); d += timedelta(days=1)
    else:
        d = a.replace(day=1)
        while d < b:
            out.append(d.strftime("%Y-%m")); d = add_months(d, 1)
    return out

def pretty_label(lbl, group):
    if group == "hora":
        return lbl[11:13] + " h" if len(lbl) >= 13 else lbl
    if group == "dia":
        return lbl[8:10] + "/" + lbl[5:7]
    meses = ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"]
    return f"{meses[int(lbl[5:7]) - 1]} {lbl[2:4]}"

def counter_readings(c, zone, start, end):
    """Lectura del contador del equipo al principio y al final del periodo (kWh)."""
    first = c.execute("SELECT total_kwh,timestamp FROM measurements WHERE device=? AND epoch>=? AND epoch<? ORDER BY epoch LIMIT 1",
                      (zone, start, end)).fetchone()
    last = c.execute("SELECT total_kwh,timestamp FROM measurements WHERE device=? AND epoch>=? AND epoch<? ORDER BY epoch DESC LIMIT 1",
                     (zone, start, end)).fetchone()
    return (first[0] if first else None, first[1] if first else None, last[0] if last else None, last[1] if last else None)

def accumulated_data(args):
    period, a, b, group, title, prev, nxt = period_bounds(args)
    start, end = a.astimezone().timestamp(), b.astimezone().timestamp()
    prev_start = start - (end - start) if period in ("dia", "semana", "rango") else \
        (add_months(a, -1) if period == "mes" else a.replace(year=a.year - 1)).astimezone().timestamp()
    labels = bucket_labels(a, b, group)
    # Periodo en curso (p. ej. este mes): se compara con el mismo tramo del anterior (del día 1 al mismo día y hora).
    now = time.time()
    partial = start < now < end
    prev_end = min(start, prev_start + (now - start)) if partial else start
    with db() as c:
        per = energy_by_device(c, start, end, HISTORY_GROUPS[group])
        totals = energy_by_device(c, start, end)
        previous = energy_by_device(c, prev_start, prev_end)
        counters = {z: counter_readings(c, z, start, end) for z in ZONES}
    rows, top_total = device_rows(totals, previous)
    for r in rows:
        if r["zone"] in counters:
            cs, cs_at, ce, ce_at = counters[r["zone"]]
            r.update(counter_start=cs, counter_start_at=cs_at, counter_end=ce, counter_end_at=ce_at)
    top_cost = sum(totals.get(z, (0, 0))[1] for z in ZONES if is_top(z))
    prev_total = sum(previous.get(z, (0,))[0] for z in ZONES if is_top(z))
    return {"period": period, "title": title, "group": group, "from": a.strftime("%Y-%m-%d"),
            "to": (b - timedelta(days=1)).strftime("%Y-%m-%d"),
            "prev": prev.strftime("%Y-%m-%d") if prev else None, "next": nxt.strftime("%Y-%m-%d") if nxt else None,
            "future": start > now, "partial": partial,
            "prev_from": local_stamp(prev_start)[:16], "prev_to": local_stamp(prev_end)[:16], "labels": labels, "pretty_labels": [pretty_label(l, group) for l in labels],
            "series": stacked_series(per, labels), "rows": rows,
            "total": {"kwh": top_total, "cost_eur": top_cost, "prev_kwh": prev_total,
                      "avg_price_eur_kwh": avg_price(top_cost, sum(totals.get(z, (0, 0, 0))[2] for z in ZONES if is_top(z)))}}

@app.route("/acumulados")
def acumulados():
    return render_template("acumulados.html", active="acumulados")

@app.route("/api/acumulados")
def api_acumulados():
    try:
        return jsonify(accumulated_data(request.args))
    except ValueError as e:
        return jsonify(error=str(e)), 400

@app.route("/acumulados.csv")
def acumulados_csv():
    try:
        d = accumulated_data(request.args)
    except ValueError as e:
        return str(e), 400
    out = io.StringIO(); w = csv.writer(out, delimiter=";")
    num = lambda v, n=3: "" if v is None else f"{v:.{n}f}".replace(".", ",")
    if request.args.get("detalle"):
        # Una fila por hora/día/mes y una columna por equipo.
        w.writerow(["periodo"] + [s["name"] + " (kWh)" for s in d["series"]] + ["total_kWh"])
        for i, lbl in enumerate(d["labels"]):
            vals = [s["data"][i] for s in d["series"]]
            w.writerow([lbl] + [num(v, 4) for v in vals] + [num(sum(vals), 4)])
        suffix = f"_detalle_por_{d['group']}"
    else:
        w.writerow(["equipo", "dentro_de", "consumo_kWh", "porcentaje", "coste_energia_EUR", "precio_medio_EUR_kWh",
                    "contador_inicio_kWh", "contador_inicio_fecha", "contador_fin_kWh", "contador_fin_fecha", "periodo_anterior_kWh"])
        for r in d["rows"]:
            w.writerow([r["name"], ZONES.get(r["parent"], {}).get("name", r["parent"]) if r["parent"] else "",
                        num(r["kwh"]), num(r["pct"], 1), num(r["cost_eur"], 2), num(r["avg_price_eur_kwh"], 5),
                        num(r.get("counter_start")), r.get("counter_start_at") or "", num(r.get("counter_end")),
                        r.get("counter_end_at") or "", num(r.get("prev_kwh"))])
        w.writerow(["TOTAL", "", num(d["total"]["kwh"]), "100", num(d["total"]["cost_eur"], 2),
                    num(d["total"]["avg_price_eur_kwh"], 5), "", "", "", "", num(d["total"]["prev_kwh"])])
        suffix = ""
    return Response("﻿" + out.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f"attachment; filename=acumulados_{d['from']}_{d['to']}{suffix}.csv"})

# ---------------------------------------------------------------- web: detalle de un equipo

def zone_arg():
    zone = request.args.get("zona", DEFAULT_ZONE)
    if zone not in ZONES:
        raise ValueError("Zona desconocida")
    return zone

@app.route("/historico")
def historico():
    # Página antigua: ahora es el detalle de cada equipo.
    args = request.args.to_dict()
    zone = args.pop("zona", DEFAULT_ZONE)
    return redirect(url_for("equipo", zone=zone if zone in ZONES else DEFAULT_ZONE, **args))

@app.route("/equipo/<zone>")
def equipo(zone):
    if zone not in ZONES:
        return redirect(url_for("home"))
    dev = ZONES[zone]
    return render_template("equipo.html", active="equipo", zone=zone, dev=dev, kind=device_kind(dev),
                           model=MODELS.get(dev["model"], dev["model"]), connection=zone_connection(dev), slot=color_slot(zone))

@app.route("/api/estado")
def api_estado():
    try:
        zone = zone_arg()
    except ValueError as e:
        return jsonify(error=str(e)), 400
    now = time.time()
    localnow = datetime.now().astimezone()
    daystart = day_start(localnow).timestamp()
    monthstart = day_start(localnow).replace(day=1).timestamp()
    with db(rows=True) as c:
        today = energy_by_device(c, daystart, now + 3600).get(zone, (0.0, 0.0, 0.0))
        month = energy_by_device(c, monthstart, now + 3600).get(zone, (0.0, 0.0, 0.0))
        recent = c.execute("""SELECT timestamp,act_power,voltage,current,pf,total_kwh,delta_kwh,energy_cost_eur,pvpc_eur_mwh
                              FROM measurements WHERE device=? ORDER BY epoch DESC LIMIT 20""", (zone,)).fetchall()
        live = c.execute("""SELECT timestamp,act_power FROM measurements WHERE device=? AND epoch>=?
                            ORDER BY epoch""", (zone, now - 900)).fetchall()
        last = last_reading(zone, c)
    cfg = load_config()
    bill = bill_for(zone, month[1], cfg, localnow)
    dev = ZONES[zone]
    payer = next((z["name"] or k for k, z in ZONES.items() if z.get("fixed_costs")), "")
    return jsonify(zone=zone, zone_name=dev["name"], connection=zone_connection(dev), **device_status(zone, now, last),
        latest=last, today_kwh=today[0], today_energy_eur=today[1], month_kwh=month[0], month_energy_eur=month[1],
        price_now=price_for_epoch(now), fixed_costs_zone=payer, **bill,
        live=[{"time": r["timestamp"][11:19], "power": r["act_power"]} for r in live],
        recent=[dict(r) for r in recent])

def history_range(args):
    """Parse zona/desde/hasta/agrupar into local epochs. Raises ValueError with a user-facing message."""
    zone = args.get("zona", DEFAULT_ZONE)
    if zone not in ZONES:
        raise ValueError("Zona desconocida")
    try:
        start = datetime.strptime(args.get("desde", ""), "%Y-%m-%d").astimezone()
        end = (datetime.strptime(args.get("hasta", ""), "%Y-%m-%d") + timedelta(days=1)).astimezone()
    except ValueError:
        raise ValueError("Fechas no válidas: usa el formato AAAA-MM-DD")
    if end <= start:
        raise ValueError("La fecha final debe ser igual o posterior a la inicial")
    group = args.get("agrupar", "auto")
    if group == "auto":
        days = (end - start).days
        group = "hora" if days <= 3 else ("dia" if days <= 92 else "mes")
    if group not in HISTORY_GROUPS:
        raise ValueError("Agrupación no válida")
    return zone, start.timestamp(), end.timestamp(), group

def history_groups(c, zone, start, end, group):
    width = HISTORY_GROUPS[group]
    rows = c.execute(f"""SELECT substr(label,1,{width}) lbl, SUM(kwh) kwh, SUM(cost_eur) cost, SUM(priced_kwh) priced,
        SUM(power_sum)/NULLIF(SUM(power_n),0) avg_power, MAX(power_max) max_power, SUM(power_n) readings
        FROM hourly WHERE device=? AND epoch>=? AND epoch<? GROUP BY lbl ORDER BY lbl""", (zone, start, end)).fetchall()
    return [{"label": r["lbl"] + ":00" if group == "hora" else r["lbl"], "kwh": float(r["kwh"]),
             "cost_eur": float(r["cost"]), "avg_price_eur_kwh": avg_price(r["cost"], r["priced"]),
             "avg_power": r["avg_power"], "max_power": r["max_power"], "readings": r["readings"]} for r in rows]

def period_totals(c, zone, start, end):
    t = c.execute("""SELECT COALESCE(SUM(kwh),0) kwh, COALESCE(SUM(cost_eur),0) cost, SUM(priced_kwh) priced,
        SUM(power_sum)/NULLIF(SUM(power_n),0) avg_power, COALESCE(SUM(power_n),0) readings
        FROM hourly WHERE device=? AND epoch>=? AND epoch<?""", (zone, start, end)).fetchone()
    peak = c.execute("""SELECT power_max,power_max_at FROM hourly WHERE device=? AND epoch>=? AND epoch<? AND power_max IS NOT NULL
        ORDER BY power_max DESC LIMIT 1""", (zone, start, end)).fetchone()
    return {"kwh": float(t["kwh"]), "cost_eur": float(t["cost"]), "avg_price_eur_kwh": avg_price(t["cost"], t["priced"]),
            "avg_power": t["avg_power"], "readings": t["readings"],
            "max_power": peak["power_max"] if peak else None, "max_power_at": peak["power_max_at"] if peak else None}

def shift_year(epoch, years=-1):
    d = datetime.fromtimestamp(epoch)
    try:
        return d.replace(year=d.year + years).timestamp()
    except ValueError:  # 29 de febrero
        return d.replace(year=d.year + years, day=28).timestamp()

@app.route("/api/historico/rango")
def api_historico_rango():
    try:
        zone = zone_arg()
    except ValueError as e:
        return jsonify(error=str(e)), 400
    with db() as c:
        first, last = c.execute("SELECT MIN(label),MAX(label) FROM hourly WHERE device=?", (zone,)).fetchone()
        count = c.execute("SELECT COALESCE(SUM(power_n),0) FROM hourly WHERE device=?", (zone,)).fetchone()[0]
        raw_first = c.execute("SELECT MIN(timestamp) FROM measurements WHERE device=?", (zone,)).fetchone()[0]
    return jsonify(zone=zone, first=first and first + ":00", last=last and last + ":00", count=count, raw_first=raw_first)

@app.route("/api/historico")
def api_historico():
    try:
        zone, start, end, group = history_range(request.args)
    except ValueError as e:
        return jsonify(error=str(e)), 400
    # About 400 points in the power chart whatever the length of the period.
    bucket = max(POLL_SECONDS, int((end - start) / 400))
    prev_start = start - (end - start)
    with db(rows=True) as c:
        groups = history_groups(c, zone, start, end, group)
        totals = period_totals(c, zone, start, end)
        previous = period_totals(c, zone, prev_start, start)
        ly_start, ly_end = shift_year(start), shift_year(end)
        last_year = period_totals(c, zone, ly_start, ly_end)
        raw_first = c.execute("SELECT MIN(epoch) FROM measurements WHERE device=?", (zone,)).fetchone()[0]
        power = []
        # 5 s readings only when they cover the whole period; otherwise the hourly summary keeps the chart complete.
        if bucket < 3600 and raw_first is not None and raw_first <= start + max(bucket, GAP_SECONDS):
            power = c.execute("""SELECT MIN(timestamp) time, AVG(act_power) avg, MAX(act_power) max,
                AVG(voltage) v, AVG(current) i, AVG(pf) pf, MAX(total_kwh) counter FROM measurements
                WHERE device=? AND epoch>=? AND epoch<? GROUP BY CAST(epoch/? AS INTEGER) ORDER BY time""",
                (zone, start, end, bucket)).fetchall()
        electrical = bool(power)
        if not power:
            # Periodo largo o lecturas de 5 s ya borradas: se usa el resumen horario.
            bucket = max(3600, bucket // 3600 * 3600)
            power = c.execute("""SELECT MIN(label)||':00:00' time, SUM(power_sum)/NULLIF(SUM(power_n),0) avg, MAX(power_max) max,
                NULL v, NULL i, NULL pf, NULL counter
                FROM hourly WHERE device=? AND epoch>=? AND epoch<? AND power_n>0 GROUP BY CAST(epoch/? AS INTEGER) ORDER BY epoch""",
                (zone, start, end, bucket)).fetchall()
        if not electrical and bucket >= 3600:
            # Electrical values (V, I, PF) and the counter, from the 5 s readings when they still exist.
            el = c.execute("""SELECT CAST(epoch/? AS INTEGER) b, AVG(voltage) v, AVG(current) i, AVG(pf) pf, MAX(total_kwh) counter
                FROM measurements WHERE device=? AND epoch>=? AND epoch<? GROUP BY b""", (bucket, zone, start, end)).fetchall()
            if el:
                by_b = {r["b"]: r for r in el}
                hours = c.execute("""SELECT CAST(epoch/? AS INTEGER) b FROM hourly WHERE device=? AND epoch>=? AND epoch<? AND power_n>0
                    GROUP BY b ORDER BY epoch""", (bucket, zone, start, end)).fetchall()
                power = [{**dict(p), **({k: by_b[h["b"]][k] for k in ("v", "i", "pf", "counter")} if h["b"] in by_b else {})}
                         for p, h in zip(power, hours)]
        gaps = c.execute("""SELECT prev_ts, timestamp, epoch-prev_epoch secs, delta_kwh FROM (
              SELECT timestamp, epoch, delta_kwh, LAG(epoch) OVER (ORDER BY epoch) prev_epoch, LAG(timestamp) OVER (ORDER BY epoch) prev_ts
              FROM measurements WHERE device=? AND epoch>=? AND epoch<?) WHERE epoch-prev_epoch>? ORDER BY epoch""",
              (zone, start, end, GAP_SECONDS)).fetchall()
        counters = counter_readings(c, zone, start, end)
    short = bucket < 86400
    return jsonify(zone=zone, group=group, groups=groups, power_bucket_seconds=bucket, totals=totals,
        previous={**previous, "from": local_stamp(prev_start)[:10], "to": local_stamp(start - 1)[:10]},
        last_year={**last_year, "from": local_stamp(ly_start)[:10], "to": local_stamp(ly_end - 1)[:10]},
        counter={"start": counters[0], "start_at": counters[1], "end": counters[2], "end_at": counters[3]},
        gaps_complete=raw_first is None or raw_first <= start + GAP_SECONDS,
        power=[{"time": (r["time"][5:16] if short else r["time"][:10]), "avg": r["avg"], "max": r["max"],
                "v": r["v"], "i": r["i"], "pf": r["pf"], "counter": r["counter"]} for r in map(dict, power)],
        gaps=[{"from": g["prev_ts"], "to": g["timestamp"], "seconds": g["secs"], "kwh_after": g["delta_kwh"]} for g in gaps])

@app.route("/exportar.csv")
def export_csv():
    zone = request.args.get("zona", DEFAULT_ZONE)
    if zone not in ZONES:
        return "Zona desconocida", 400
    # Optional period (desde/hasta) and, with agrupar, totals per hour/day/month instead of raw readings.
    start, end, group, suffix = 0, float("inf"), None, ""
    if request.args.get("desde") or request.args.get("hasta"):
        try:
            zone, start, end, group = history_range(request.args)
        except ValueError as e:
            return str(e), 400
        suffix = f"_{request.args['desde']}_{request.args['hasta']}"
        if "agrupar" not in request.args:
            group = None
    out = io.StringIO(); w = csv.writer(out)
    with db(rows=True) as c:
        if group:
            w.writerow(["periodo", "consumo_kWh", "coste_energia_EUR", "precio_medio_EUR_kWh", "potencia_media_W", "potencia_max_W", "lecturas"])
            w.writerows([[g["label"], g["kwh"], g["cost_eur"], g["avg_price_eur_kwh"], g["avg_power"], g["max_power"], g["readings"]]
                         for g in history_groups(c, zone, start, end, group)])
            suffix += f"_por_{group}"
        else:
            rows = c.execute("""SELECT timestamp,voltage,current,act_power,aprt_power,pf,freq,total_kwh,returned_kwh,delta_kwh,pvpc_eur_mwh,energy_cost_eur
                                FROM measurements WHERE device=? AND epoch>=? AND epoch<? ORDER BY epoch""",
                             (zone, start, end if end != float("inf") else 1e12)).fetchall()
            w.writerow(["fecha_hora", "tension_V", "corriente_A", "potencia_W", "potencia_aparente_VA", "factor_potencia", "frecuencia_Hz", "energia_consumida_total_kWh", "energia_devuelta_total_kWh", "delta_consumo_kWh", "PVPC_EUR_MWh", "coste_energia_EUR"])
            w.writerows([tuple(r) for r in rows])
    return Response("﻿" + out.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f"attachment; filename=consumo_{zone}{suffix}.csv"})

# ---------------------------------------------------------------- web: ajustes

TARIFF_FIELDS = ["power_kw_p1", "power_kw_p2", "power_price_p1_eur_kw_day", "power_price_p2_eur_kw_day",
                 "meter_rent_eur_day", "other_fixed_monthly_eur", "electricity_tax_pct", "vat_pct", "extra_discount_pct"]

def parse_zones(form, old_zones):
    """Lee la tabla de equipos del formulario. Lanza ValueError con un mensaje para el usuario."""
    zones = {}
    for i in range(int(form.get("zone_count", 0))):
        f = lambda name, default="": form.get(f"z{i}_{name}", default).strip()
        key = f("key").lower()
        if not key:
            continue
        if f("delete"):
            if key == DEFAULT_ZONE:
                raise ValueError("La zona principal no se puede borrar (guarda los precios PVPC).")
            continue
        if not ZONE_KEY_RE.match(key):
            raise ValueError(f"Identificador de zona no válido: «{key}». Usa minúsculas, números y _.")
        if key in zones:
            raise ValueError(f"La zona «{key}» está repetida.")
        model = f("model")
        if model not in MODELS:
            raise ValueError(f"Modelo no válido en la zona «{key}».")
        if not f("ip"):
            raise ValueError(f"Falta la IP de la zona «{key}».")
        try:
            zone = {**ZONE_DEFAULTS, **old_zones.get(key, {}),
                    "name": f("name") or key, "model": model, "ip": f("ip"),
                    "port": int(f("port", "502") or 502), "slave_id": int(f("slave_id", "1") or 1),
                    "channel": max(0, int(f("channel", "0") or 0)),
                    "voltage": "ln" if f("voltage") == "ln" else "ll",
                    "framer": "rtu" if f("framer") == "rtu" else "tcp",
                    "fixed_costs": bool(f("fixed_costs")), "enabled": bool(f("enabled")), "parent": f("parent"),
                    "power_alert_w": max(0.0, float(f("power_alert_w", "0") or 0)),
                    "power_alert_minutes": max(1.0, float(f("power_alert_minutes", "2") or 2))}
        except ValueError:
            raise ValueError(f"Hay un número no válido en la zona «{key}».")
        zones[key] = zone
    if DEFAULT_ZONE not in zones:
        raise ValueError("Falta la zona principal.")
    for key, z in zones.items():
        if z["parent"] and (z["parent"] not in zones or z["parent"] == key):
            z["parent"] = ""
    # Only one level: a zone that contains others can't be inside another one.
    for z in zones.values():
        if z["parent"] and zones[z["parent"]]["parent"]:
            raise ValueError(f"«{zones[z['parent']]['name']}» está dentro de otra zona y no puede contener a «{z['name']}».")
    return zones

@app.route("/ajustes", methods=["GET", "POST"])
@admin_required
def ajustes():
    cfg = load_config()
    if request.method == "POST":
        form = request.form
        try:
            for key in TARIFF_FIELDS:
                cfg[key] = float(form.get(key, DEFAULTS[key]))
            new_token = form.get("esios_token", "").strip()
            if form.get("esios_token_delete"):
                cfg["esios_token"] = ""
            elif new_token:
                cfg["esios_token"] = new_token
            cfg["zones"] = parse_zones(form, cfg["zones"])
            cfg["raw_retention_days"] = max(0, int(form.get("raw_retention_days", 0) or 0))
            new_tg = form.get("telegram_token", "").strip()
            if form.get("telegram_token_delete"):
                cfg["telegram_token"] = ""
            elif new_tg:
                cfg["telegram_token"] = new_tg
            cfg["telegram_chat_id"] = form.get("telegram_chat_id", "").strip()
            cfg["offline_alert_minutes"] = max(0.0, float(form.get("offline_alert_minutes", 10) or 0))
            cfg["cheap_hours_enabled"] = bool(form.get("cheap_hours_enabled"))
            cfg["cheap_hours_count"] = min(12, max(1, int(form.get("cheap_hours_count", 3) or 3)))
            hh_mm = form.get("cheap_hours_time", "20:45").strip()
            if not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", hh_mm):
                raise ValueError("La hora del aviso de horas baratas debe tener el formato HH:MM.")
            cfg["cheap_hours_time"] = hh_mm
            password, repeat = form.get("new_password", ""), form.get("new_password_repeat", "")
            if password or repeat:
                if password != repeat:
                    raise ValueError("Las dos contraseñas no coinciden.")
                if len(password) < 6:
                    raise ValueError("La contraseña debe tener al menos 6 caracteres.")
                cfg["admin_password_hash"] = generate_password_hash(password)
                session["admin"] = True
            elif form.get("remove_password"):
                cfg["admin_password_hash"] = ""
            save_config(cfg)
            reload_zones()
            start_pollers()
        except (ValueError, TypeError) as e:
            flash(f"No se han guardado los ajustes: {e}")
            return redirect(url_for("ajustes"))
        try:
            n = fetch_pvpc()
            flash(f"Ajustes guardados. Precios horarios cargados: {n}.")
        except Exception as e:
            flash(f"Ajustes guardados, pero no se pudieron descargar precios PVPC: {e}")
        return redirect(url_for("ajustes"))
    return render_template("ajustes.html", active="ajustes", cfg=cfg, zones=cfg["zones"], models=MODELS, default_zone=DEFAULT_ZONE,
                           zone_errors=ZONE_ERRORS)

def test_device(form):
    """Lee una vez el equipo descrito en el formulario (sin guardarlo) y devuelve lo que responde."""
    model = form.get("model", "")
    if model not in MODELS:
        raise ValueError("Modelo no válido")
    ip = form.get("ip", "").strip()
    if not ip:
        raise ValueError("Falta la IP")
    try:
        dev = {**ZONE_DEFAULTS, "model": model, "ip": ip, "port": int(form.get("port") or 502),
               "slave_id": int(form.get("slave_id") or 1), "channel": int(form.get("channel") or 0),
               "framer": "rtu" if form.get("framer") == "rtu" else "tcp", "voltage": "ln" if form.get("voltage") == "ln" else "ll"}
    except ValueError:
        raise ValueError("Puerto, Slave ID o canal no son números")
    started = time.time()
    status, total, returned = read_zone(dev)
    return {"ok": True, "ms": int((time.time() - started) * 1000), "connection": zone_connection(dev),
            "power_w": status.get("act_power"), "voltage": status.get("voltage"), "current": status.get("current"),
            "pf": status.get("pf"), "freq": status.get("freq"), "counter_kwh": total, "returned_kwh": returned}

@app.route("/api/equipos/probar", methods=["POST"])
def probar_equipo():
    cfg = load_config()
    if cfg.get("admin_password_hash") and not session.get("admin"):
        return jsonify(ok=False, error="Inicia sesión en Ajustes para probar equipos."), 403
    try:
        return jsonify(test_device(request.form))
    except Exception as e:
        return jsonify(ok=False, error=f"{type(e).__name__}: {e}")

@app.route("/ajustes/probar-telegram", methods=["POST"])
@admin_required
def probar_telegram():
    try:
        if notify("✅ Prueba de avisos del monitor de consumo eléctrico."):
            flash("Mensaje de prueba enviado por Telegram.")
        else:
            flash("Configura y guarda el token del bot y el chat ID antes de probar.")
    except Exception as e:
        flash(f"No se pudo enviar el mensaje de prueba: {e}")
    return redirect(url_for("ajustes") + "#avisos")

# ---------------------------------------------------------------- arranque

def setup_logging():
    # Con pythonw (arranque automático) no hay consola: todo va a app.log.
    if sys.stdout is None or sys.stderr is None:
        stream = open(LOG_PATH.with_suffix(".console.log"), "a", encoding="utf-8", buffering=1)
        sys.stdout = sys.stdout or stream
        sys.stderr = sys.stderr or stream
    handlers = [RotatingFileHandler(LOG_PATH, maxBytes=2_000_000, backupCount=3, encoding="utf-8"),
                logging.StreamHandler()]
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", handlers=handlers)

def setup_app():
    cfg = load_config()
    if not cfg.get("secret_key"):
        cfg["secret_key"] = secrets.token_hex(32)
        save_config(cfg)
    app.secret_key = cfg["secret_key"]
    app.permanent_session_lifetime = timedelta(days=30)
    reload_zones()
    init_db()

if __name__ == "__main__":
    setup_logging()
    setup_app()
    start_pollers()
    for target in (price_refresh_loop, maintenance_loop, alert_loop):
        threading.Thread(target=target, daemon=True, name=target.__name__).start()
    log.info("Web local: http://127.0.0.1:%d", PORT)
    log.info("Web en la red: http://<IP-DE-ESTE-ORDENADOR>:%d", PORT)
    log.info("Zonas: %s", ", ".join(f"{z}={zone_connection(d)} ({d['name']})" for z, d in ZONES.items()))
    app.run(host="0.0.0.0", port=PORT, debug=False)
