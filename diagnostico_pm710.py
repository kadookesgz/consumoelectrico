"""
Diagnóstico de la lectura del Schneider PM710 a través del conversor USR-W610.

Uso (desde la carpeta de la aplicación):
    py diagnostico_pm710.py [IP] [PUERTO] [SLAVE_ID]
Por defecto usa la IP, el puerto y el Slave ID de la zona «schneider» de config.json.

Solo hace lecturas (función 03); no escribe nada en el contador.
"""
import json, socket, struct, sys, time
from pathlib import Path

try:
    from pymodbus.client import ModbusTcpClient
    from pymodbus import FramerType
except ImportError:
    print("Falta pymodbus. Ejecuta antes:  py -m pip install -r requirements.txt")
    sys.exit(1)

def defaults():
    ip, port, slave = "192.168.100.206", 502, 1
    cfg = Path(__file__).with_name("config.json")
    try:
        zones = json.loads(cfg.read_text(encoding="utf-8")).get("zones") or {}
        z = zones.get("schneider") or next((v for v in zones.values() if v.get("model") == "pm710_modbus"), None)
        if z:
            ip, port, slave = z.get("ip", ip), int(z.get("port", port)), int(z.get("slave_id", slave))
    except Exception:
        pass
    return ip, port, slave

ip, port, slave = defaults()
args = sys.argv[1:]
if len(args) > 0: ip = args[0]
if len(args) > 1: port = int(args[1])
if len(args) > 2: slave = int(args[2])

def title(t):
    print("\n" + "=" * 70 + "\n" + t + "\n" + "=" * 70)

def local_ips():
    ips = set()
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ips.add(info[4][0])
    except Exception:
        pass
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect((ip, port))
        ips.add(s.getsockname()[0])
        s.close()
    except Exception:
        pass
    return sorted(ips)

def f32(regs, i, swap=False):
    a, b = regs[i], regs[i + 1]
    if swap:
        a, b = b, a
    return struct.unpack(">f", struct.pack(">HH", a, b))[0]

def show(regs):
    for swap, name in ((False, "orden alto-bajo (el que usa la aplicación)"), (True, "orden bajo-alto (palabras invertidas)")):
        print(f"  Decodificado con {name}:")
        for off, label, unit in ((0, "Energía total", "kWh"), (6, "Potencia total", "kW"), (12, "Factor de potencia", ""),
                                 (14, "Tensión media F-F", "V"), (16, "Tensión media F-N", "V"),
                                 (18, "Corriente media", "A"), (20, "Frecuencia", "Hz")):
            print(f"    {label:20s} (reg. {1000 + off}): {f32(regs, off, swap):14.3f} {unit}")
    print("  Compara con la pantalla del PM710: el orden correcto es el que da ~50 Hz y una tensión lógica.")

def read(framer, slave_id, timeout=3):
    client = ModbusTcpClient(host=ip, port=port, timeout=timeout, framer=framer, retries=0)
    try:
        if not client.connect():
            return None, "no se pudo abrir la conexión"
        r = client.read_holding_registers(address=999, count=22, slave=slave_id)
        if r.isError():
            return None, f"el equipo respondió con error: {r}"
        return r.registers, None
    except Exception as e:
        return None, f"{type(e).__name__}: {e}"
    finally:
        client.close()

print(f"Diagnóstico PM710 · conversor {ip}:{port} · Slave ID {slave}")
print(f"IPs de este ordenador: {', '.join(local_ips()) or 'desconocidas'}")

title("1. ¿Se puede abrir una conexión TCP con el conversor?")
try:
    t0 = time.time()
    socket.create_connection((ip, port), timeout=4).close()
    print(f"  OK: el puerto {port} responde ({(time.time() - t0) * 1000:.0f} ms).")
except Exception as e:
    print(f"  FALLO: {e}")
    print("  El ordenador no llega al conversor. Revisa:")
    print("   - Que el W610 está encendido y conectado a la red (prueba:  ping " + ip + ").")
    print("   - Que este ordenador puede llegar a esa red. Si tu IP es 192.168.4.x y el conversor")
    print("     es 192.168.100.x, están en subredes distintas: hace falta una ruta en el router")
    print("     o poner el conversor en la misma red que el ordenador.")
    print("   - Que el W610 está en modo «TCP Server» y escuchando en el puerto " + str(port) + ".")
    sys.exit(2)

title("2. Lectura Modbus TCP (lo que usa la aplicación)")
regs, err = read(FramerType.SOCKET, slave)
if regs:
    print("  OK: el PM710 responde por Modbus TCP.")
    show(regs)
    print("\nResultado: la comunicación funciona. Si la aplicación sigue sin leer, revisa en Ajustes → Equipos")
    print("que la zona tiene esta IP, este puerto y este Slave ID, y que está marcada como Activa.")
    sys.exit(0)
print(f"  Sin respuesta válida: {err}")

title("3. Lectura Modbus RTU dentro de TCP (modo transparente del W610)")
regs, err = read(FramerType.RTU, slave)
if regs:
    print("  OK: el PM710 responde, pero con el conversor en modo TRANSPARENTE (RTU sobre TCP).")
    show(regs)
    print("\nResultado: hay dos soluciones:")
    print("  a) En la web del W610, activa la conversión «Modbus TCP <=> Modbus RTU»")
    print("     (en algunos firmwares: «Modbus TCP to RTU» o Work Mode «Modbus TCP»), guarda y reinicia; o")
    print("  b) dime este resultado y añado a la aplicación la opción de leer en modo transparente.")
    sys.exit(0)
print(f"  Sin respuesta válida: {err}")

title("4. Probando otros Slave ID (1 a 10) con los dos modos")
for sid in range(1, 11):
    if sid == slave:
        continue
    for framer, name in ((FramerType.SOCKET, "Modbus TCP"), (FramerType.RTU, "RTU transparente")):
        regs, err = read(framer, sid, timeout=1.5)
        if regs:
            print(f"  OK con Slave ID {sid} en modo {name}.")
            show(regs)
            print(f"\nResultado: el PM710 tiene la dirección {sid}. Cámbiala en Ajustes → Equipos (Slave ID).")
            sys.exit(0)
    print(f"  Slave ID {sid}: sin respuesta")

title("Sin respuesta del PM710")
print("  El conversor acepta conexiones pero el contador no contesta. Lo más habitual:")
print("   - Puerto serie del W610 distinto del PM710: deben coincidir velocidad (PM710 por defecto 19200),")
print("     paridad (por defecto Par / Even), 8 bits de datos y 1 bit de parada.")
print("     En el PM710 se ve en Setup → COMMS.")
print("   - Cableado RS-485 invertido: intercambia los cables D0/D1 (A/B) en el conversor.")
print("   - Dirección Modbus del PM710 fuera de 1–10: mírala en Setup → COMMS → ADDR.")
print("   - Otro programa conectado a la vez al conversor (algunos W610 solo aceptan una conexión).")
sys.exit(3)
