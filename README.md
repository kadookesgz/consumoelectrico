# Consumo eléctrico

Monitor web local del consumo eléctrico con precios PVPC (REE/ESIOS).

Lee los medidores cada 5 segundos (pensado para 3 Shelly y 2 Schneider PM710, pero admite los que hagan falta) y guarda todo en una sola base de datos SQLite, `consumo.db`.

| Tipo | Modelos | Conexión |
|---|---|---|
| Shelly | Pro EM / EM-50, PM Mini Gen3, Plus/Pro 1PM-2PM-Plug, Pro 3EM | HTTP RPC (Gen2/Gen3) |
| Schneider PM710 | PowerLogic PM710 | Modbus TCP, cada uno con su conversor (USR-W610 o similar) |

Los equipos se añaden y cambian en Ajustes → Equipos, con un botón «Probar conexión» (se guardan en `config.json`).

## Uso

En Windows, ejecuta `INSTALAR_Y_ARRANCAR.bat` y abre http://127.0.0.1:5000.
Para que arranque solo al encender el ordenador, ejecuta `INICIO_AUTOMATICO_ACTIVAR.bat`.

- `/` panel: totales (potencia ahora, kWh y € de hoy y del mes, PVPC actual), una tarjeta por equipo con su estado (en verde si responde, en rojo si no) y gráficas apiladas por equipo de hoy y de los últimos 14 días.
- `/acumulados`: consumo por día, semana, mes, año o rango, en barras apiladas por equipo, con tabla de kWh, %, €, precio medio, lectura del contador al inicio y al final, comparación con el periodo anterior y CSV.
- `/equipo/<id>`: detalle de un equipo: valores en directo (tensión, corriente y factor de potencia en los PM710), curva de potencia, contador acumulado, comparación con el periodo anterior y con el año pasado, factura estimada, huecos y CSV.
- `/ajustes`: tarifa, equipos, avisos (Telegram), conservación del histórico y contraseña.

## Estructura

- `shelly_pvpc_web.py`: aplicación Flask (lectura de medidores, precios PVPC, avisos y web).
- `templates/`: páginas HTML.
- `static/`: estilos, utilidades JS comunes y Chart.js 4.4.1 (licencia MIT), para que las gráficas funcionen sin Internet.

`consumo.db` guarda las lecturas de 5 s (`measurements`) y un resumen por horas (`hourly`), ambas con la columna `device` (el identificador del equipo), además de los precios PVPC y los avisos. El consumo se calcula con el contador de energía del propio equipo, no integrando la potencia, así que no se pierde energía si el ordenador se apaga.

Al arrancar, si encuentra bases de datos de versiones anteriores (`shelly.db`, `acuario.db`, `schneider.db`…), las copia a `consumo.db` y mueve los originales a `bd_antiguas/` como copia de seguridad.

## Datos locales

`consumo.db`, `bd_antiguas/`, `config.json` (tokens y contraseña) y `app.log` no se suben al repositorio.
Al actualizar, copia esos archivos (o los `.db` antiguos) de la instalación anterior.

## Ramas

- `main`: versión estable, la que se instala.
- `desarrollo`: cambios en curso; se integran en `main` cuando están probados.
