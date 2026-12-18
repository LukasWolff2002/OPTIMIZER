from flask import Flask, Response, request, jsonify
from ortools.constraint_solver import pywrapcp, routing_enums_pb2
import copy
import math
import os
import json
import queue
import redis
import threading
import time
import uuid
from datetime import datetime

app = Flask(__name__)

# ---------------------------------------------------------------------
# Conexión a Redis y Función de Estado
# ---------------------------------------------------------------------
redis_url = os.environ.get("REDIS_URL")

redis_client = None
if redis_url:
    try:
        if redis_url.startswith("rediss://"):
            import ssl
            redis_client = redis.from_url(redis_url, ssl_cert_reqs=ssl.CERT_NONE)
        else:
            redis_client = redis.from_url(redis_url)
        
        redis_client.ping()
        print("✅ Conectado a Redis exitosamente.")
    except Exception as e:
        print(f"❌ Error conectando a Redis: {e}")
        redis_client = None
else:
    print("⚠️ ADVERTENCIA: Variable REDIS_URL no configurada.")

# Oyentes de progreso por job_id. Los registra /optimize/stream para mandar el
# progreso por la MISMA conexión HTTP en que después va el resultado. Redis sólo
# llegaba a la app si ambos servicios compartían la misma instancia (y la app
# además tenía que poder conectarse a ella con TLS), cosa que casi nunca se
# cumplía: la pantalla "Procesando" quedaba en "Enviando datos..." hasta el final.
_oyentes_progreso = {}
_oyentes_lock = threading.Lock()


def _registrar_oyente(job_id, oyente):
    with _oyentes_lock:
        _oyentes_progreso[str(job_id)] = oyente


def _quitar_oyente(job_id):
    with _oyentes_lock:
        _oyentes_progreso.pop(str(job_id), None)


def update_job_status(job_id: str, status: str, message: str, progress: int,
                     detalle=None, codigo=None, sugerencias=None, **extra):
    """Publica el progreso: al oyente de la conexión (si la hay) y en Redis (si
    está configurado). Falla en silencio para no quebrar el optimizador.

    `detalle`, `codigo` y `sugerencias` viajan hasta la pantalla de "Procesando"
    de la app: sin ellos, un fallo sólo se veía como "Error en la optimización".
    `extra` lleva las cifras de la búsqueda (mejoras, camiones, km, paradas,
    segundos transcurridos y tope) para que la pantalla muestre algo real.
    """
    if not job_id:
        return
    estado = {
        "status": status,
        "message": message,
        "progress": progress,
        "updated_at": datetime.utcnow().isoformat()
    }
    if detalle:
        estado["detalle"] = list(detalle)[:20]
    if codigo:
        estado["error_code"] = codigo
    if sugerencias:
        estado["sugerencias"] = list(sugerencias)[:10]
    estado.update({k: v for k, v in extra.items() if v is not None})

    with _oyentes_lock:
        oyente = _oyentes_progreso.get(str(job_id))
    if oyente:
        try:
            oyente(dict(estado))
        except Exception as e:
            print(f"Error avisando progreso: {e}")

    if not redis_client:
        return
    try:
        redis_client.setex(f"opt_status_{job_id}", 3600, json.dumps(estado))
    except Exception as e:
        print(f"Error escribiendo en Redis: {e}")

# ---------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------

# Multa por dejar un local fuera de la ruta. Sólo se usa en el diagnóstico de
# infactibilidad: tiene que ser mucho mayor que cualquier costo de arco real
# para que el solver descarte un local únicamente cuando NO existe forma de
# incluirlo.
PENALIZACION_DESCARTE = 10**9


def _safe_set(obj, attr, value, diag=None):
    """Setea un atributo protobuf si existe. Devuelve si se aplicó de verdad.

    Antes fallaba en silencio y la respuesta seguía informando el valor pedido
    como si se hubiera aplicado: `number_of_workers` NO existe en OR-Tools 9.x,
    así que la meta decía "workers: 32" sobre un parámetro que nunca se seteó.
    """
    try:
        setattr(obj, attr, value)
        return True
    except Exception as e:
        if diag is not None:
            diag.aviso("PARAMETRO_IGNORADO",
                       f"El solver no acepta '{attr}' en esta versión de OR-Tools; se ignora.",
                       parametro=attr, valor=str(value), motivo=str(e))
        return False

def _parse_departure_minutes(hhmm: str) -> int:
    """Convierte 'HH:MM' a minutos desde 00:00."""
    hh, mm = hhmm.split(":")
    return int(hh) * 60 + int(mm)

def _fmt_hhmm(total_minutes: int) -> str:
    """Formatea minutos (mod 24h) a 'HH:MM'."""
    total_minutes %= (24 * 60)
    hh = total_minutes // 60
    mm = total_minutes % 60
    return f"{hh:02d}:{mm:02d}"

def _add_minutes_to_clock(clock_str: str, minutes) -> str:
    """Agrega minutos a un string 'HH:MM'."""
    if not clock_str or ":" not in str(clock_str):
        return clock_str
    try:
        hh, mm = str(clock_str).split(":")
        total = int(hh) * 60 + int(mm) + int(round(float(minutes)))
        total %= (24 * 60)
        return f"{total // 60:02d}:{total % 60:02d}"
    except Exception:
        return clock_str

# ---------------------------------------------------------------------
# Diagnóstico: por qué falló, en lenguaje de quien arma las rutas
# ---------------------------------------------------------------------
#
# Antes, cualquier problema devolvía "No se pudo encontrar solución." y nada
# más. Con 40 locales, 8 camiones, ventanas horarias, palets y refrigeración,
# eso no le dice a nadie qué cambiar. Aquí se registra cada decisión del armado
# del modelo y, cuando algo falla, se identifica la causa concreta.

class ErrorOptimizacion(Exception):
    """Fallo con causa identificada.

    `codigo` es estable y pensado para que la UI pueda reaccionar; `mensaje` es
    la frase que ve el usuario; `detalle` son las líneas concretas (qué local,
    cuántos kilos faltan) y `sugerencias` qué hacer al respecto.
    """

    def __init__(self, codigo, mensaje, detalle=None, sugerencias=None, datos=None, http=400):
        super().__init__(mensaje)
        self.codigo = codigo
        self.mensaje = mensaje
        self.detalle = list(detalle or [])
        self.sugerencias = list(sugerencias or [])
        self.datos = datos or {}
        self.http = http


class Diagnostico:
    """Bitácora de la corrida. Se imprime (Railway) y se devuelve en el JSON."""

    ICONOS = {"info": "•", "aviso": "⚠️", "error": "❌"}

    def __init__(self, job_id=None):
        self.job_id = job_id
        self.eventos = []
        self.avisos = 0
        self.errores = 0

    def registrar(self, nivel, codigo, mensaje, **datos):
        evento = {"nivel": nivel, "codigo": codigo, "mensaje": mensaje}
        if datos:
            evento["datos"] = datos
        self.eventos.append(evento)
        if nivel == "aviso":
            self.avisos += 1
        elif nivel == "error":
            self.errores += 1
        print(f"{self.ICONOS.get(nivel, '•')} [{codigo}] {mensaje}", flush=True)
        return evento

    def info(self, codigo, mensaje, **d):
        return self.registrar("info", codigo, mensaje, **d)

    def aviso(self, codigo, mensaje, **d):
        return self.registrar("aviso", codigo, mensaje, **d)

    def error(self, codigo, mensaje, **d):
        return self.registrar("error", codigo, mensaje, **d)

    # Códigos que son detalle técnico del servicio: quedan en la bitácora pero no
    # se le muestran a quien arma la ruta, que no puede hacer nada con ellos.
    CODIGOS_TECNICOS = {"PARAMETRO_IGNORADO", "DIAGNOSTICO_RELAJACION_FALLO",
                        "DIAGNOSTICO_DESCARTES_FALLO"}

    def mensajes(self, nivel, incluir_tecnicos=False):
        return [e["mensaje"] for e in self.eventos
                if e["nivel"] == nivel
                and (incluir_tecnicos or e["codigo"] not in self.CODIGOS_TECNICOS)]

    def resumen(self, limite=300):
        return {
            "eventos": self.eventos[-limite:],
            "total_eventos": len(self.eventos),
            "avisos": self.avisos,
            "errores": self.errores,
        }


def _num(x, dec=0):
    """Formato chileno: 1.234,5 — el mismo que usa la app."""
    try:
        s = f"{float(x):,.{dec}f}"
    except Exception:
        return str(x)
    return s.replace(",", "@").replace(".", ",").replace("@", ".")


def _num_justo(x, dec=1):
    """Como _num, pero sin decimales cuando el número es entero: «900 kg», «2,5 palets»."""
    try:
        return _num(x) if float(x).is_integer() else _num(x, dec)
    except Exception:
        return str(x)


def _nombre_local(loc, idx=None):
    ident = (loc.get("identificador") or "").strip()
    lid = loc.get("id")
    if ident and lid is not None:
        return f"{ident} (ID {lid})"
    if ident:
        return ident
    if lid is not None:
        return f"Local ID {lid}"
    return f"Local #{idx}"


# ---------------------------------------------------------------------
# Revisiones ANTES de resolver: lo que se puede descartar sin el solver
# ---------------------------------------------------------------------

# Grupo excluyente de un local. Walmart y Cencosud no comparten viaje con otros
# clientes, y cada camión sólo puede atender UN grupo por viaje.
#
# Está a nivel de módulo porque hace falta ANTES de armar la flota virtual, para
# saber qué modos se necesitan de verdad (ver `modos_necesarios`).
def _group(identificador: str) -> str:
    ident = (identificador or "").upper()
    if "WALMART CD" in ident:
        return "WALMART"
    if "CENCOSUD CD" in ident:
        return "CENCOSUD"
    return "OTHER"


# ── Los que pueden ir con Cencosud CD (pedido del usuario, 10-11-2026) ─────
# Punto Azul y La Vega pueden ir en el mismo viaje que Cencosud CD, SIEMPRE
# ANTES que el CD: Punto Azul + Cencosud, La Vega + Cencosud o Punto Azul +
# La Vega + Cencosud. Después de Cencosud CD el camión no visita a ninguno de
# los dos (en construir_modelo: un arco de Cencosud CD a uno de ellos no
# existe). Fuera de eso son locales del resto como cualquier otro.
ACOMPANANTES_DE_CENCOSUD = ("PUNTO AZUL", "LA VEGA")


def _acompana_a_cencosud(identificador: str) -> bool:
    # La misma regla que `is_pa_node` / `is_lv_node` en construir_modelo.
    ident = (identificador or "").upper()
    return any(tag in ident for tag in ACOMPANANTES_DE_CENCOSUD)


# ── Zonas (pedido del usuario, 13-10-2026) ─────────────────────────────────
# Con «mezclar_zonas» en falso, un camión que lleva algo a un local de la
# Región Metropolitana solo reparte a locales de la Región Metropolitana: los
# de otras zonas (Quinta Región, Zona Sur, sin zona) van en otro camión. Es de
# la Región Metropolitana todo local cuya zona dice METROPOLITANA («REGION
# METROPOLITANA», «… ZONA ORIENTE», «… ZONA PONIENTE», «… ZONA SUR»). El
# packing (el depósito) no cuenta.
ZONA_METRO = "METRO"
ZONA_OTRA = "OTRA"
ZONA_ETIQUETAS = {ZONA_METRO: "Región Metropolitana", ZONA_OTRA: "otras zonas"}


def _zona_clase(zona) -> str:
    return ZONA_METRO if "METROPOLITANA" in str(zona or "").upper() else ZONA_OTRA


# ── Prioridad de zona de un camión (pedido del usuario, 24-11-2026) ─────────
# Un camión puede tener prioridad «REGION METROPOLITANA» o «QUINTA REGION»
# (en bd_teruel, trucks.zona_prioritaria). Llega en `vehicle_zona_prioridad`,
# una por camión en el orden de los demás `vehicle_*`; null = sin prioridad.
# Decisiones del usuario:
#   · un camión con prioridad NUNCA reparte fuera de su zona (regla dura): ni
#     un local de otra zona o sin zona, ni su retiro;
#   · los camiones sin prioridad pueden ayudar en esa zona si hace falta, pero
#     el de la prioridad va primero: cada parada de una zona que tiene un
#     camión con prioridad en la selección le cuesta PRIORIDAD_ZONA_PENALTY a
#     un camión sin prioridad (del orden de las multas de primera parada).
# Es de la Región Metropolitana toda zona que dice METROPOLITANA (como
# _zona_clase, también «… ZONA ORIENTE»), y de la Quinta Región la que dice
# QUINTA. Vale siempre, se mezclen o no las zonas.
PRIORIDAD_METRO = "METRO"
PRIORIDAD_QUINTA = "QUINTA"
PRIORIDAD_ETIQUETAS = {PRIORIDAD_METRO: "Región Metropolitana", PRIORIDAD_QUINTA: "Quinta Región"}
PRIORIDAD_ZONA_PENALTY = 60_000


def _zona_de_prioridad(zona):
    """METRO, QUINTA o None (otra zona o sin zona)."""
    texto = str(zona or "").upper()
    if "METROPOLITANA" in texto:
        return PRIORIDAD_METRO
    if "QUINTA" in texto:
        return PRIORIDAD_QUINTA
    return None


def _leer_prioridades(valores, n):
    """La prioridad de cada camión (METRO, QUINTA o None). Devuelve
    (prioridades, error): un largo distinto o una zona que no es de las dos es
    un error de la aplicación."""
    if valores is None:
        return [None] * n, None
    if not isinstance(valores, list) or len(valores) != n:
        return None, "vehicle_zona_prioridad no coincide con max_vehicles"
    prioridades = []
    for valor in valores:
        if valor in (None, ""):
            prioridades.append(None)
            continue
        prioridad = _zona_de_prioridad(valor)
        if prioridad is None:
            return None, (f"vehicle_zona_prioridad: «{valor}» no es una zona con prioridad "
                          "(REGION METROPOLITANA o QUINTA REGION)")
        prioridades.append(prioridad)
    return prioridades, None


def _cuantos_camiones(n):
    return "1 camión" if n == 1 else f"{n} camiones"


def _resumen_de_prioridades(prioridades):
    """«Los 2 camiones elegidos tienen prioridad Región Metropolitana» o el reparto."""
    conteo = {}
    for p in prioridades:
        conteo[p] = conteo.get(p, 0) + 1
    if len(conteo) == 1 and None not in conteo:
        (p, k), = conteo.items()
        return (f"El camión elegido tiene prioridad {PRIORIDAD_ETIQUETAS[p]}." if k == 1
                else f"Los {k} camiones elegidos tienen prioridad {PRIORIDAD_ETIQUETAS[p]}.")
    partes = [f"{_cuantos_camiones(k)} con prioridad {PRIORIDAD_ETIQUETAS[p]}"
              for p, k in conteo.items() if p is not None]
    if None in conteo:
        partes.append(f"{_cuantos_camiones(conteo[None])} sin prioridad")
    return "Camiones elegidos: " + ", ".join(partes) + "."


# ── Locales que pueden recibir más de un camión (pedido del usuario, 02-12-2026) ──
# «Un local puede ser repartido por dos camiones. En ese caso hay que indicar
# cuál local se puede repartir por uno o más camiones». Cada local trae
# `varios_camiones` (en bd_teruel, locations.varios_camiones). Decisiones del
# usuario:
#   · marcado, su carga se puede repartir en DOS camiones a lo más, aunque
#     quepa en uno, cuando eso arma mejores rutas. Va en partes (una por palet;
#     con un palet, entera; sin palets, en dos mitades), con las cajas enteras,
#     y cada parte puede ir en cualquier camión siempre que todas vayan en el
#     camión de la primera o en el de la última (a lo más dos camiones);
#   · sin marcar, va entera en un camión: si no cabe en ninguno de los
#     elegidos (kilos o palets), se avisa antes de calcular
#     (NO_CABE_EN_UN_CAMION). Hasta el 02-12 se partía sola, sin avisar, cuando
#     pasaba de los kilos del camión más grande.
# Las partes de un local que van en el mismo camión son UNA parada: la
# descarga se cuenta una vez (is_shared_warehouse_pair) y la respuesta las
# junta en una entrega (_juntar_partes_del_local). Cada camión que pasa espera
# en el local lo de siempre: un segundo camión es una parada más, así que el
# solver sólo reparte cuando le conviene.
MAXIMO_CAMIONES_POR_LOCAL = 2
MAXIMO_DE_PARTES = 32
# La carga extra de un local (bd_teruel, Optimizador::CargasExtraDeLaSolicitud::CLAVE)
# viaja como una demanda más con esta clave: es una sola cosa, así que va
# entera en la primera parte, nunca partida entre dos camiones.
CLAVE_CARGA_EXTRA = "extra"


def _varios_camiones(loc):
    return _leer_bool(loc.get("varios_camiones"), por_defecto=False)


def _numero(valor):
    """Un número del JSON (o texto con coma); 0 si no se entiende."""
    try:
        return float(str(valor).replace(",", ".")) if valor not in (None, "") else 0.0
    except (TypeError, ValueError):
        return 0.0


def _cuantas_partes(palets, kg, kg_del_camion_mas_grande):
    """En cuántas partes va la carga de un local que puede recibir dos camiones:
    una por palet (hasta MAXIMO_DE_PARTES); con un solo palet, entera, salvo
    que pase de los kilos del camión más grande; sin palets, en dos mitades."""
    enteros = math.ceil(round(palets, 6)) if palets > 0 else 0
    if enteros >= 2:
        return min(enteros, MAXIMO_DE_PARTES)
    if enteros == 1:
        return 2 if kg > kg_del_camion_mas_grande else 1
    return 2


def _repartir_en_partes(demanda, pesos, partes):
    """La demanda de un local ({producto: kg}) en `partes` partes parejas, con
    las cajas enteras (kg ÷ el peso de la caja); lo que no se puede contar en
    cajas, en kilos iguales. El sobrante de cada producto cae en partes
    distintas para que queden parejas."""
    resultado = [dict() for _ in range(partes)]
    for k, pid in enumerate(sorted(demanda, key=str)):
        kg = _numero(demanda[pid])
        if kg <= 0:
            continue
        if str(pid) == CLAVE_CARGA_EXTRA:
            resultado[0][pid] = kg       # la carga extra no se parte
            continue
        peso = _numero(pesos.get(str(pid), pesos.get(pid)))
        cajas = round(kg / peso) if peso > 0 else 0
        if cajas > 0 and abs(cajas * peso - kg) <= max(0.01, kg * 1e-6):
            base, sobrante = divmod(cajas, partes)
            for i in range(partes):
                c = base + (1 if (i - k) % partes < sobrante else 0)
                if c:
                    resultado[i][pid] = round(c * peso, 6)
        else:
            for i in range(partes):
                resultado[i][pid] = kg / partes
    return resultado


def _sumar_entrega(a, b):
    """Suma a la entrega `a` la parte siguiente `b` del mismo local."""
    a["partes"] = a.get("partes", 1) + 1
    productos = dict(a.get("products") or {})
    for pid, kg in (b.get("products") or {}).items():
        productos[pid] = round(_numero(productos.get(pid)) + _numero(kg), 6)
    a["products"] = productos
    detalle = {str(x.get("product_id")): x for x in (a.get("products_detail") or [])}
    for x in b.get("products_detail") or []:
        clave = str(x.get("product_id"))
        y = detalle.get(clave)
        if y is None:
            detalle[clave] = dict(x)
            continue
        y["kg"] = round(_numero(y.get("kg")) + _numero(x.get("kg")), 2)
        y["subtotal"] = round(_numero(y.get("subtotal")) + _numero(x.get("subtotal")), 2)
        if y.get("units") is not None or x.get("units") is not None:
            y["units"] = round(_numero(y.get("units")) + _numero(x.get("units")), 2)
    a["products_detail"] = list(detalle.values())
    ta, tb = a.get("totals") or {}, b.get("totals") or {}
    ta["kg"] = round(_numero(ta.get("kg")) + _numero(tb.get("kg")), 2)
    if ta.get("units") is not None or tb.get("units") is not None:
        ta["units"] = round(_numero(ta.get("units")) + _numero(tb.get("units")), 2)
    # Los palets se vuelven a sumar sin redondear en _juntar_partes_del_local.
    ta["palets"] = round(_numero(ta.get("palets")) + _numero(tb.get("palets")), 2)
    # Llega con la primera parte y sale con la última; la descarga es la suma
    # (la de la primera: las siguientes no vuelven a esperar).
    ma, mb = a.get("timing") or {}, b.get("timing") or {}
    for k in ("etd_clock", "departure_minutes_from_departure"):
        ma[k] = mb.get(k, ma.get(k))
    ma["wait_minutes"] = int(_numero(ma.get("wait_minutes")) + _numero(mb.get("wait_minutes")))
    if b.get("cumul") is not None:
        a["cumul"] = b["cumul"]


def _juntar_partes_del_local(entregas, local_de_la_parte, palets_del_nodo=None):
    """Las partes SEGUIDAS de un mismo local en un viaje son una sola entrega
    (02-12-2026). `local_de_la_parte`: {nodo: local} de los nodos que son una
    parte de un local que puede recibir dos camiones; `palets_del_nodo`: los
    palets de cada nodo sin redondear (la suma de las partes redondeadas no da
    los palets del local: 3 × 0,83 = 2,49)."""
    juntas = []
    for d in entregas:
        local = local_de_la_parte.get(d.get("node_index")) if d.get("tipo") == "entrega" else None
        previa = juntas[-1] if juntas else None
        if local is not None and previa is not None and previa.get("_local_de_la_parte") == local:
            _sumar_entrega(previa, d)
            previa["_nodos"].append(d.get("node_index"))
            continue
        if local is not None:
            d["_local_de_la_parte"] = local
            d["_nodos"] = [d.get("node_index")]
            d["partes"] = 1
        juntas.append(d)
    for d in juntas:
        d.pop("_local_de_la_parte", None)
        nodos = d.pop("_nodos", None)
        if nodos and palets_del_nodo is not None and d.get("totals") is not None:
            d["totals"]["palets"] = round(sum(palets_del_nodo[n] for n in nodos), 2)
    return juntas


def _marcar_repartos(asignaciones):
    """A cada entrega de un local que quedó en dos camiones le dice con cuántos
    camiones va y lo que lleva el local entre todos («reparto»)."""
    por_local = {}
    for asignacion in asignaciones:
        for viaje in asignacion.get("trips") or []:
            for d in viaje.get("deliveries") or []:
                if d.get("tipo") == "entrega" and d.get("partes"):
                    por_local.setdefault(str(d.get("location_id")), []).append((asignacion.get("vehicle"), d))
    repartidos = []
    for local, lista in por_local.items():
        camiones = sorted({v for v, _ in lista}, key=lambda v: (v is None, v))
        if len(camiones) < 2:
            continue
        kg = round(sum(_numero((d.get("totals") or {}).get("kg")) for _, d in lista), 2)
        palets = round(sum(_numero((d.get("totals") or {}).get("palets")) for _, d in lista), 2)
        for v, d in lista:
            d["reparto"] = {"camiones": len(camiones), "vehiculos": camiones, "kg_total": kg, "palets_total": palets,
                            "otros_vehiculos": [x for x in camiones if x != v]}
        repartidos.append({"location_id": lista[0][1].get("location_id"),
                           "identificador": lista[0][1].get("identificador"),
                           "camiones": len(camiones), "vehiculos": camiones, "kg_total": kg, "palets_total": palets})
    return repartidos


def _leer_bool(valor, por_defecto):
    """true/false del JSON, o «1»/«0» y «true»/«false» como texto."""
    if valor is None:
        return por_defecto
    return bool(valor) and str(valor).strip().lower() not in ("false", "0", "")


# ── Camiones grandes (pedido del usuario, 04-12-2026; corregido el 07-12) ────
# «hay camiones que se consideran grandes y otros no, segun una variable true
# false que va en la tabla de camiones» (en bd_teruel, trucks.grande). El
# 07-12-2026 el usuario corrigió la regla del local: «Un local que permite
# camiones grandes tambien debe permitir camiones chicos, pero un local que no
# permite camiones grandes, solo permite camiones chicos». Llegan en
# `vehicle_grande` (uno por camión, en el orden de los demás `vehicle_*`) y
# `locations[].solo_camiones_chicos` (bd_teruel: locations.solo_camiones_chicos;
# la marca del 04-12, `solo_camiones_grandes`, ya no se lee). Decisiones:
#   · un camión chico va a cualquier local; uno grande no va a un local que
#     sólo acepta camiones chicos (regla dura), tampoco a su retiro ni a
#     ninguna de sus partes si va en dos camiones;
#   · sin `vehicle_grande` (una app de antes) la regla no se aplica.
def _leer_grandes(valores, n):
    """Si cada camión es grande: (lista, None), (None, None) sin la clave o
    (None, error) si no calza con la flota (es un error de la aplicación)."""
    if valores is None:
        return None, None
    if not isinstance(valores, list) or len(valores) != n:
        return None, "vehicle_grande no coincide con max_vehicles"
    return [_leer_bool(v, por_defecto=False) for v in valores], None


# ── Retiros (17-11-2026, docs/PLAN_PARADAS_DE_RETIRO.md de bd_teruel, §4) ───
# Un local puede traer, además de `demanda`, un objeto `retiro` con lo que el
# camión va a BUSCAR (cajas de despacho, envases u otra cosa):
#   "retiro": {"kg": 750.0, "palets": 4, "minutos": 40, "lineas": [...]}
# El servicio usa kg, palets y minutos; las líneas vuelven tal como llegaron.
# Reglas (decisiones del plan):
#   · un nodo de retiro propio, con la fila del local en las matrices; un local
#     solo de retiro no da un nodo de entrega vacío;
#   · primero se entrega y después se retira (D1): no existe el arco de un
#     retiro a una entrega, así que en un camión ninguna entrega va después de
#     un retiro;
#   · lo retirado cabe por separado, en los kg y los palets del camión: cuando
#     empieza a cargar, lo entregado ya bajó;
#   · neutro para los grupos (D5): entra en cualquier modo, no abre uno propio,
#     no paga la multa de mezclar grupos ni las de primera parada; sin mezclar
#     zonas, respeta la zona de su local; nunca exige frío;
#   · cuenta como parada (D6) y su desvío entra en las horas de conducción;
#   · es OPCIONAL (D7): va en una disyunción con la multa de descarte; el que no
#     cabe queda en `retiros_sin_planificar` con su motivo y no deja la ruta
#     sin solución. Las entregas siguen siendo obligatorias.
# Los minutos del retiro son los de carga que escribió quien arma la ruta: el
# tope de espera (limitar_espera) no los recorta.
GRUPO_RETIRO = "RETIRO"


def _numero_no_negativo(valor, campo, nombre):
    if valor is None or valor == "":
        return 0.0
    try:
        numero = float(str(valor).replace(",", ".")) if isinstance(valor, str) else float(valor)
    except (TypeError, ValueError):
        raise ErrorOptimizacion(
            "RETIRO_INVALIDO",
            "Un retiro llegó con datos que no se entienden.",
            detalle=[f"{nombre}: «{campo}» del retiro es «{valor}» y tiene que ser un número."],
            sugerencias=["Es un error de la aplicación, no de los datos que cargaste. Reporta el problema."],
            datos={"local": nombre, "campo": campo},
        )
    if numero != numero or numero in (float("inf"), float("-inf")):
        numero = 0.0
    return max(0.0, numero)


def _leer_retiro(loc, idx=None):
    """El retiro de un local, normalizado, o None si no trae uno."""
    retiro = loc.get("retiro")
    if retiro in (None, False, {}, ""):
        return None
    nombre = _nombre_local(loc, idx)
    if not isinstance(retiro, dict):
        raise ErrorOptimizacion(
            "RETIRO_INVALIDO",
            "Un retiro llegó con datos que no se entienden.",
            detalle=[f"{nombre}: el retiro tiene que ser un objeto con kg, palets y minutos."],
            sugerencias=["Es un error de la aplicación, no de los datos que cargaste. Reporta el problema."],
            datos={"local": nombre},
        )
    lineas = retiro.get("lineas") or []
    return {
        "kg": _numero_no_negativo(retiro.get("kg"), "kg", nombre),
        "palets": _numero_no_negativo(retiro.get("palets"), "palets", nombre),
        "minutos": _numero_no_negativo(retiro.get("minutos"), "minutos", nombre),
        "lineas": lineas if isinstance(lineas, list) else [],
    }


def _pide_entrega(loc):
    """El local pide algún producto (alguna cantidad mayor que 0)."""
    for cantidad in (loc.get("demanda") or {}).values():
        try:
            if float(str(cantidad).replace(",", ".")) > 0:
                return True
        except (TypeError, ValueError):
            continue
    return False


def _solo_retiro(loc):
    """Local que sólo va a retirar: no da un nodo de entrega vacío. Un local
    sin demanda y SIN retiro se sigue visitando, como siempre."""
    return _leer_retiro(loc) is not None and not _pide_entrega(loc)


def _etiqueta_grupo(g, resto="el resto de los locales"):
    """Nombre de un grupo de `_grupos_por_camion` para los mensajes."""
    etiquetas = {"WALMART": "Walmart CD", "CENCOSUD": "Cencosud CD", "OTHER": resto}
    if isinstance(g, tuple):
        grupo, zona = g
        return f"{etiquetas.get(grupo, grupo)} ({ZONA_ETIQUETAS.get(zona, zona)})"
    return etiquetas.get(g, g)


def _grupos_por_camion(nodos):
    """Grupos de locales que necesitan cada uno su propio camión, con sus nodos.

    `nodos` es [(índice, identificador)] o, si no se mezclan zonas,
    [(índice, identificador, zona)]: entonces el mismo reparto se hace dentro
    de cada zona y la clave de cada grupo es (grupo, zona), porque un camión no
    puede tomar locales de dos zonas.
    """
    por_zona = {}
    for nodo in nodos:
        zona = nodo[2] if len(nodo) > 2 else None
        por_zona.setdefault(zona, []).append((nodo[0], nodo[1]))
    grupos = {}
    for zona, lista in por_zona.items():
        for g, idxs in _grupos_de_clientes(lista).items():
            grupos[g if zona is None else (g, zona)] = idxs
    return grupos


def _grupos_de_clientes(nodos):
    """Grupos por cliente de una lista de nodos [(índice, identificador)].

    Walmart CD y Cencosud CD van solos y
    el resto junto ("OTHER"), como en el modelo. Punto Azul y La Vega son la
    excepción: el modelo los deja ir en modo libre O en el de Cencosud (ver
    `allowed` en construir_modelo), así que no abren un grupo propio si ya hay
    resto o Cencosud; sólo lo abren, como resto, cuando no hay ninguno de los dos.

    Antes La Vega contaba siempre como resto, y La Vega + Cencosud CD con un
    solo camión se rechazaba con GRUPOS_EXCEDEN_CAMIONES aunque el modelo sí
    la resolvía (las dos en el mismo viaje, en modo Cencosud).
    """
    grupos, acompanantes = {}, []
    for i, ident in nodos:
        if _group(ident) == "OTHER" and _acompana_a_cencosud(ident):
            acompanantes.append(i)
        else:
            grupos.setdefault(_group(ident), []).append(i)
    if acompanantes:
        destino = "CENCOSUD" if ("CENCOSUD" in grupos and "OTHER" not in grupos) else "OTHER"
        grupos.setdefault(destino, []).extend(acompanantes)
    return grupos


def modos_necesarios(locations, modo_free, modo_w, modo_c):
    """Qué modos hacen falta para ESTA solicitud.

    Cada camión se modelaba siempre como tres vehículos virtuales (libre,
    Walmart, Cencosud) aunque la ruta no tuviera un solo local de esos grupos:
    el modelo era 3× más grande de lo necesario y el solver gastaba su tiempo
    descartando vehículos que nunca podían usarse.

    Un modo sólo se necesita si hay locales que lo exijan:
      · Walmart  → hay locales del grupo WALMART
      · Cencosud → hay locales del grupo CENCOSUD
      · libre    → hay locales del resto
    (Punto Azul y La Vega cuentan aquí como resto y abren el modo libre aunque
    también pueden ir en el de Cencosud: a lo más sobra un modo, que el solver
    no usa. Para contar cuántos camiones hacen falta sí se los junta con
    Cencosud: ver `_grupos_por_camion`.)

    Un local SOLO de retiro no abre modo: el retiro es neutro y va en el modo
    que el camión ya tenga. Si no hay ninguna entrega, queda el modo libre.
    """
    grupos = {_group(loc.get("identificador", "")) for loc in locations[1:] if not _solo_retiro(loc)}
    modos = []
    if "OTHER" in grupos:
        modos.append(modo_free)
    if "WALMART" in grupos:
        modos.append(modo_w)
    if "CENCOSUD" in grupos:
        modos.append(modo_c)
    return tuple(modos) or (modo_free,), grupos


def revisar_estructura(data, truck_ids, diag):
    """Valida que el JSON traiga lo mínimo y con la forma correcta.

    Antes, una clave faltante reventaba con KeyError y el usuario recibía
    'Error interno: locations' sin más contexto.
    """
    faltantes = [k for k in ("locations", "max_vehicles", "vehicle_capacities", "distance_matrix")
                 if k not in data]
    if faltantes:
        raise ErrorOptimizacion(
            "PAYLOAD_INCOMPLETO",
            "La solicitud llegó incompleta al optimizador.",
            detalle=[f"Faltan los campos: {', '.join(faltantes)}."],
            sugerencias=["Es un error de la aplicación, no de los datos que cargaste. Reporta el problema."],
            datos={"campos_faltantes": faltantes},
        )

    locations = data.get("locations") or []
    if len(locations) < 2:
        raise ErrorOptimizacion(
            "SIN_LOCALES",
            "No hay locales que visitar.",
            detalle=[f"Llegaron {len(locations)} ubicaciones y hace falta al menos el depósito más un local."],
            sugerencias=["Vuelve al optimizador y selecciona al menos un local además del packing."],
        )

    n = len(locations)
    etiquetas_matriz = {"distance_matrix": "matriz de distancias", "time_matrix": "matriz de tiempos"}
    for nombre in ("distance_matrix", "time_matrix"):
        matriz = data.get(nombre)
        if matriz is None:
            continue
        if len(matriz) != n or any(len(fila) != n for fila in matriz):
            filas = len(matriz)
            cols = sorted({len(f) for f in matriz})
            raise ErrorOptimizacion(
                "MATRIZ_INCONSISTENTE",
                f"La {etiquetas_matriz[nombre]} no calza con la cantidad de locales.",
                detalle=[f"Se esperaba una matriz de {n}×{n} y llegó de {filas}×{cols}."],
                sugerencias=["Recalcula las matrices desde Ubicaciones y vuelve a intentarlo."],
                datos={"matriz": nombre, "esperado": n, "filas": filas, "columnas": cols},
            )

    if data.get("time_matrix") is None:
        raise ErrorOptimizacion(
            "SIN_MATRIZ_TIEMPO",
            "Falta la matriz de tiempos de viaje.",
            detalle=["Sin tiempos de viaje no se pueden respetar los horarios de atención de los locales."],
            sugerencias=["Recalcula las matrices desde Ubicaciones (botón de recalcular) y reintenta."],
        )

    # Un retiro mal formado se rechaza aquí, antes de armar nada.
    for i, loc in enumerate(locations[1:], start=1):
        _leer_retiro(loc, i)

    faltan_coord = [_nombre_local(l, i) for i, l in enumerate(locations)
                    if l.get("lat") in (None, "") or l.get("lng") in (None, "")]
    if faltan_coord:
        diag.aviso("LOCAL_SIN_COORDENADAS",
                   f"{len(faltan_coord)} ubicación(es) sin coordenadas: {', '.join(faltan_coord[:5])}")

    diag.info("PAYLOAD_OK",
              f"Entrada válida: {n - 1} local(es) + depósito, {data.get('max_vehicles')} camión(es).")


def revisar_factibilidad(ctx, diag):
    """Chequeos de capacidad, palets, refrigeración, paradas y ventanas.

    Todos son condiciones que hacen imposible la ruta y que se pueden detectar
    con aritmética, sin gastar minutos de solver para terminar en un 'no se
    encontró solución'.
    """
    problemas = []

    # ── Capacidad en kilos ────────────────────────────────────────────────
    demanda_total = sum(ctx["extended_demands"][1:])
    capacidad_total = sum(ctx["vehicle_capacities_base"])
    if demanda_total > capacidad_total:
        faltan = demanda_total - capacidad_total
        problemas.append(ErrorOptimizacion(
            "CAPACIDAD_KG_INSUFICIENTE",
            "La carga no cabe en los camiones seleccionados.",
            detalle=[
                f"Demanda total: {_num(demanda_total)} kg.",
                f"Capacidad de la flota: {_num(capacidad_total)} kg "
                f"({len(ctx['vehicle_capacities_base'])} camión(es)).",
                f"Faltan {_num(faltan)} kg de capacidad.",
            ],
            sugerencias=[
                "Agrega otro camión a la selección.",
                "Baja las cantidades pedidas o saca algún local de esta ruta.",
            ],
            datos={"demanda_kg": demanda_total, "capacidad_kg": capacidad_total, "faltan_kg": faltan},
        ))

    # ── Un camión por local, o dos si puede (02-12-2026) ─────────────────
    # Sin marcar, la carga de un local va entera en un camión; marcado, en dos
    # a lo más. Se compara con el camión más grande (o los dos más grandes) de
    # los elegidos, en kilos y en palets.
    por_local = {}
    for i in range(1, ctx["num_nodes"]):
        if not (ctx.get("es_retiro") or [False] * ctx["num_nodes"])[i]:
            por_local.setdefault(ctx.get("split_mapping", {}).get(i, i), []).append(i)
    # Un local que exige frío sólo puede ir en los refrigerados, y uno que sólo
    # acepta camiones chicos (07-12-2026), sólo en los chicos. Si no hay
    # ninguno que le sirva, lo dicen SIN_CAMION_REFRIGERADO y SIN_CAMION_CHICO.
    todos_los_camiones = range(len(ctx["vehicle_capacities_base"]))
    refrigerados = [k for k, f in enumerate(ctx["vehicle_free_base"]) if f]
    chicos = [k for k, g in enumerate(ctx.get("vehicle_grande_base") or []) if not g]
    solo_chicos = ctx.get("node_solo_chicos") or [False] * ctx["num_nodes"]

    def _elegibles(frio, chico):
        return [k for k in todos_los_camiones
                if (not frio or not refrigerados or k in refrigerados) and (not chico or k in chicos)]

    def _flota(camiones):
        return (sorted((ctx["vehicle_capacities_base"][k] for k in camiones), reverse=True),
                sorted((ctx["vehicle_palets_base"][k] for k in camiones), reverse=True))

    def _los_camiones(frio, chico, camiones, cuantos):
        # Se nombran los refrigerados o los chicos sólo si dejan fuera a alguno.
        if len(camiones) == len(todos_los_camiones):
            return "el camión más grande lleva" if cuantos == 1 else "los dos camiones más grandes llevan"
        if not chico:
            if cuantos == 1:
                return "el refrigerado más grande lleva"
            return "el único refrigerado elegido lleva" if len(camiones) == 1 else "los dos refrigerados más grandes llevan"
        con_frio = frio and refrigerados and len(refrigerados) < len(todos_los_camiones)
        clase, uno = (("camiones chicos y refrigerados", "camión chico y refrigerado") if con_frio
                      else ("camiones chicos", "camión chico"))
        if len(camiones) == 1:
            return f"el único {uno} elegido lleva"
        if cuantos == 1:
            return f"el de más capacidad de los {clase} lleva"
        return f"los dos de más capacidad de los {clase} llevan"

    varios = ctx.get("varios_camiones_local") or {}
    no_caben = {1: [], MAXIMO_CAMIONES_POR_LOCAL: []}
    # Si alguno de los que no caben sólo acepta camiones chicos, se sugiere uno chico.
    no_caben_chicos = {1: False, MAXIMO_CAMIONES_POR_LOCAL: False}
    # Los marcados que no caben en el camión más grande: van sí o sí en dos
    # camiones de su grupo (ver «Grupos exclusivos» y «Refrigerados vs grupos»).
    en_dos_camiones = {}
    for local, nodos in sorted(por_local.items()):
        cuantos = MAXIMO_CAMIONES_POR_LOCAL if varios.get(local) else 1
        frio = any(ctx["extended_refrigerate"][n] for n in nodos)
        chico = any(solo_chicos[n] for n in nodos)
        camiones = _elegibles(frio, chico)
        if not camiones:
            continue  # ningún camión le sirve: lo dice SIN_CAMION_CHICO
        kg_camiones, palets_camiones = _flota(camiones)
        kg = (ctx.get("kg_del_local") or {}).get(local, sum(ctx["extended_demands"][n] for n in nodos))
        palets = sum(ctx["extended_palets"][n] for n in nodos)
        nombre = _nombre_local(ctx["extended_locations"][nodos[0]], nodos[0])
        kg_max, palets_max = sum(kg_camiones[:cuantos]), sum(palets_camiones[:cuantos])
        if kg > kg_max or palets > palets_max + 1e-6:
            no_caben[cuantos].append((nombre, kg, palets, kg_max, palets_max,
                                      _los_camiones(frio, chico, camiones, cuantos)))
            no_caben_chicos[cuantos] = no_caben_chicos[cuantos] or chico
        elif cuantos > 1 and (kg > kg_camiones[0] or palets > palets_camiones[0] + 1e-6):
            en_dos_camiones[local] = (nombre, kg, palets, kg_camiones[0], palets_camiones[0],
                                      _los_camiones(frio, chico, camiones, 1))

    def _cuanto(kg, palets, palets_max):
        return f"{_num(kg)} kg y {_num_justo(palets)} palets" if palets_max < ctx["PALLET_INF"] else f"{_num(kg)} kg"

    sugerencia_chicos = ("Un local que sólo acepta camiones chicos no puede ir en uno grande: "
                         "elige un camión chico de más capacidad.")
    if no_caben[1]:
        problemas.append(ErrorOptimizacion(
            "NO_CABE_EN_UN_CAMION",
            "Hay locales cuya carga no cabe en ningún camión elegido, y van en un solo camión.",
            detalle=[f"{nombre}: {_cuanto(kg, palets, pmax)}; {camiones} {_cuanto(kmax, pmax, pmax)}."
                     for nombre, kg, palets, kmax, pmax, camiones in no_caben[1][:10]],
            sugerencias=[
                "Si el local puede recibir dos camiones, activa «Hasta 2 camiones» en ese local al editar la solicitud "
                "(vale sólo para esta optimización) o márcalo en su ficha (Ubicaciones › «Puede recibir más de un camión»).",
                "O elige un camión más grande, o baja la carga.",
            ] + ([sugerencia_chicos] if no_caben_chicos[1] else []),
            datos={"locales": [x[0] for x in no_caben[1]]},
        ))
    if no_caben[MAXIMO_CAMIONES_POR_LOCAL]:
        problemas.append(ErrorOptimizacion(
            "NO_CABE_EN_DOS_CAMIONES",
            "Hay locales cuya carga no cabe ni en los dos camiones más grandes elegidos (un local recibe a lo más dos).",
            detalle=[f"{nombre}: {_cuanto(kg, palets, pmax)}; {camiones} {_cuanto(kmax, pmax, pmax)}."
                     for nombre, kg, palets, kmax, pmax, camiones in no_caben[MAXIMO_CAMIONES_POR_LOCAL][:10]],
            sugerencias=["Elige camiones más grandes (refrigerados, si el local exige frío) o baja la carga de esos locales."]
                        + ([sugerencia_chicos] if no_caben_chicos[MAXIMO_CAMIONES_POR_LOCAL] else []),
            datos={"locales": [x[0] for x in no_caben[MAXIMO_CAMIONES_POR_LOCAL]]},
        ))

    # ── Prioridad de zona (24-11-2026) ────────────────────────────────────
    # Un camión con prioridad no sale de su zona: un local de otra zona solo
    # lo pueden llevar los camiones sin prioridad (o los de su zona).
    prioridades = ctx.get("vehicle_prioridad_base") or []
    if any(prioridades):
        zonas_nodo = ctx["node_zona_prioridad"]
        entregas = [i for i in range(1, ctx["num_nodes"]) if not ctx["es_retiro"][i]]

        def _donde(i):
            return PRIORIDAD_ETIQUETAS.get(zonas_nodo[i]) or (ctx["extended_locations"][i].get("zona") or "Sin zona")

        sin_camion = [i for i in entregas if all(p is not None and p != zonas_nodo[i] for p in prioridades)]
        if sin_camion:
            por_zona = {}
            for i in sin_camion:
                por_zona.setdefault(_donde(i), set()).add(_nombre_local(ctx["extended_locations"][i], i))
            problemas.append(ErrorOptimizacion(
                "PRIORIDAD_DE_ZONA",
                "Hay locales a los que no puede ir ningún camión elegido: todos tienen prioridad de otra zona.",
                detalle=[f"{zona}: {', '.join(sorted(nombres)[:10])}." for zona, nombres in sorted(por_zona.items())]
                        + [_resumen_de_prioridades(prioridades),
                           "Un camión con prioridad de zona solo reparte en su zona."],
                sugerencias=[
                    "Agrega un camión sin prioridad de zona, o uno con la prioridad de esa zona.",
                    "O cambia la prioridad del camión en su ficha (Camiones).",
                    "O saca esos locales de esta ruta.",
                ],
                datos={"locales": sorted({n for ns in por_zona.values() for n in ns})},
            ))
        else:
            # La carga de cada conjunto de zonas tiene que caber en los camiones
            # que pueden ir a alguna de ellas (si no, ningún reparto la arma).
            zonas_presentes = sorted({zonas_nodo[i] for i in entregas}, key=lambda z: (z is None, z or ""))
            for k in range(1, 1 << len(zonas_presentes)):
                juntas = [z for b, z in enumerate(zonas_presentes) if k >> b & 1]
                kg = sum(ctx["extended_demands"][i] for i in entregas if zonas_nodo[i] in juntas)
                pueden = [b for b, p in enumerate(prioridades) if p is None or p in juntas]
                capacidad = sum(ctx["vehicle_capacities_base"][b] for b in pueden)
                if kg > capacidad:
                    nombres = [PRIORIDAD_ETIQUETAS.get(z) or "las zonas sin camión con prioridad" for z in juntas]
                    problemas.append(ErrorOptimizacion(
                        "PRIORIDAD_DE_ZONA_CAPACIDAD",
                        f"La carga de {' y '.join(nombres)} no cabe en los camiones que pueden ir ahí.",
                        detalle=[
                            f"Carga: {_num(kg)} kg. Camiones que pueden ir: {len(pueden)}, con {_num(capacidad)} kg.",
                            _resumen_de_prioridades(prioridades),
                            "Un camión con prioridad de zona solo reparte en su zona.",
                        ],
                        sugerencias=[
                            "Agrega un camión sin prioridad de zona, o uno con la prioridad de esa zona.",
                            "O cambia la prioridad del camión en su ficha (Camiones).",
                        ],
                        datos={"zonas": nombres, "kg": kg, "capacidad_kg": capacidad},
                    ))
                    break

    # ── Palets ────────────────────────────────────────────────────────────
    palets_total = sum(ctx["extended_palets"][1:])
    palets_flota = sum(p for p in ctx["vehicle_palets_base"] if p < ctx["PALLET_INF"])
    camiones_con_limite = sum(1 for p in ctx["vehicle_palets_base"] if p < ctx["PALLET_INF"])
    if camiones_con_limite == len(ctx["vehicle_palets_base"]) and palets_total > palets_flota:
        problemas.append(ErrorOptimizacion(
            "PALETS_INSUFICIENTES",
            "Los palets en suelo no caben en los camiones seleccionados.",
            detalle=[
                f"Palets pedidos: {_num(palets_total, 1)}.",
                f"Palets disponibles en la flota: {_num(palets_flota)}.",
                f"Faltan {_num(palets_total - palets_flota, 1)} palets.",
            ],
            sugerencias=[
                "Agrega un camión con más capacidad de palets.",
                "Revisa los palets en suelo cargados en la pantalla de demandas.",
            ],
            datos={"palets_pedidos": palets_total, "palets_flota": palets_flota},
        ))

    # ── Refrigeración ─────────────────────────────────────────────────────
    nodos_refrigerados = [i for i in range(1, ctx["num_nodes"]) if ctx["extended_refrigerate"][i]]
    if nodos_refrigerados:
        camiones_refri = [i for i, f in enumerate(ctx["vehicle_free_base"]) if f]
        if not camiones_refri:
            nombres = [_nombre_local(ctx["extended_locations"][i], i) for i in nodos_refrigerados]
            problemas.append(ErrorOptimizacion(
                "SIN_CAMION_REFRIGERADO",
                "Hay locales que exigen camión refrigerado y no seleccionaste ninguno.",
                detalle=[f"Locales que lo exigen: {', '.join(sorted(set(nombres))[:10])}."],
                sugerencias=["Selecciona al menos un camión refrigerado, o saca esos locales de la ruta."],
                datos={"locales": sorted(set(nombres))},
            ))
        else:
            kg_refri = sum(ctx["extended_demands"][i] for i in nodos_refrigerados)
            cap_refri = sum(ctx["vehicle_capacities_base"][i] for i in camiones_refri)
            if kg_refri > cap_refri:
                problemas.append(ErrorOptimizacion(
                    "CAPACIDAD_REFRIGERADA_INSUFICIENTE",
                    "La carga que necesita frío no cabe en los camiones refrigerados.",
                    detalle=[
                        f"Carga refrigerada: {_num(kg_refri)} kg.",
                        f"Capacidad refrigerada: {_num(cap_refri)} kg en {len(camiones_refri)} camión(es).",
                    ],
                    sugerencias=["Suma otro camión refrigerado o reparte la carga en otra fecha."],
                    datos={"kg_refrigerado": kg_refri, "capacidad_refrigerada": cap_refri},
                ))

    # ── Camiones chicos (07-12-2026) ──────────────────────────────────────
    # Un local que sólo acepta camiones chicos necesita uno chico (y
    # refrigerado, si exige frío). Sólo las entregas: un retiro sin camión
    # queda fuera con su motivo (D7). Cada local una vez (sus partes, juntas).
    es_retiro_c = ctx.get("es_retiro") or [False] * ctx["num_nodes"]
    nodos_solo_chicos = [i for i in range(1, ctx["num_nodes"]) if solo_chicos[i] and not es_retiro_c[i]]
    locales_solo_chicos = {}
    for i in nodos_solo_chicos:
        locales_solo_chicos.setdefault(ctx.get("split_mapping", {}).get(i, i), []).append(i)
    sin_camion_chico = {}
    for local, nodos in locales_solo_chicos.items():
        frio = any(ctx["extended_refrigerate"][n] for n in nodos)
        if not _elegibles(frio, True):
            nombre = _nombre_local(ctx["extended_locations"][nodos[0]], nodos[0])
            sin_camion_chico[local] = (
                f"{nombre}: sólo acepta camiones chicos y exige frío; ningún camión elegido es chico y refrigerado."
                if chicos and frio and refrigerados else f"{nombre}: sólo acepta camiones chicos.")
    if sin_camion_chico:
        problemas.append(ErrorOptimizacion(
            "SIN_CAMION_CHICO",
            "Hay locales que sólo aceptan camiones chicos y ningún camión elegido les sirve.",
            detalle=list(sin_camion_chico.values())[:10]
                    + [f"Camiones chicos elegidos: {len(chicos)} de {len(todos_los_camiones)}."],
            sugerencias=["Elige un camión chico (uno que no esté marcado como grande en Camiones).",
                         "O saca esos locales de esta ruta."],
            datos={"locales": [t.split(":")[0] for t in sin_camion_chico.values()], "chicos": len(chicos)},
        ))
    elif locales_solo_chicos:
        kg_c = sum((ctx.get("kg_del_local") or {}).get(local, sum(ctx["extended_demands"][n] for n in nodos))
                   for local, nodos in locales_solo_chicos.items())
        palets_c = sum(ctx["extended_palets"][i] for i in nodos_solo_chicos)
        cap_kg_c = sum(ctx["vehicle_capacities_base"][k] for k in chicos)
        cap_palets_c = sum(ctx["vehicle_palets_base"][k] for k in chicos)
        tope_palets = cap_palets_c if all(ctx["vehicle_palets_base"][k] < ctx["PALLET_INF"] for k in chicos) \
            else ctx["PALLET_INF"]
        if kg_c > cap_kg_c or palets_c > tope_palets + 1e-6:
            problemas.append(ErrorOptimizacion(
                "CAPACIDAD_CHICOS_INSUFICIENTE",
                "La carga de los locales que sólo aceptan camiones chicos no cabe en los camiones chicos elegidos.",
                detalle=[f"Carga de esos locales: {_cuanto(kg_c, palets_c, tope_palets)}.",
                         f"Camiones chicos elegidos: {len(chicos)}, que llevan {_cuanto(cap_kg_c, cap_palets_c, tope_palets)}."],
                sugerencias=["Agrega otro camión chico (uno que no esté marcado como grande en Camiones).",
                             "O baja la carga de esos locales o saca alguno de esta ruta."],
                datos={"kg": kg_c, "palets": palets_c, "capacidad_kg": cap_kg_c, "capacidad_palets": cap_palets_c},
            ))

    # ── Grupos exclusivos: cada camión sólo puede tomar UN grupo por viaje ──
    # Sin mezclar zonas, cada grupo además se parte por zona (Región
    # Metropolitana / otras zonas): un camión no toma locales de las dos.
    def _ident(i):
        return ctx["extended_locations"][i].get("identificador", "")

    zonas = ctx.get("node_zona_clase")  # None: se pueden mezclar zonas

    def _nodo(i):
        return (i, _ident(i)) if zonas is None else (i, _ident(i), zonas[i])

    # Los retiros son opcionales y neutros (no abren grupo ni piden camión):
    # las revisiones de abajo miran sólo las entregas.
    es_retiro = ctx.get("es_retiro") or [False] * ctx["num_nodes"]
    entregas = [i for i in range(1, ctx["num_nodes"]) if not es_retiro[i]]

    nota_zonas = ("No se mezclan zonas: un camión que va a la Región Metropolitana no reparte en otras "
                  "zonas, así que cada zona necesita su propio camión.")
    # Un local en partes (02-12-2026) cuenta una vez.
    una_por_local = list({ctx.get("split_mapping", {}).get(i, i): i for i in entregas}.values())
    grupos = _grupos_por_camion([_nodo(i) for i in una_por_local])
    if len(grupos) > ctx["base_num_vehicles"]:
        detalle = [f"{_etiqueta_grupo(g)}: {len(v)} local(es)." for g, v in sorted(grupos.items())]
        sin_zonas = len(_grupos_por_camion([(i, _ident(i)) for i in una_por_local]))
        por_zonas = zonas is not None and sin_zonas <= ctx["base_num_vehicles"]
        problemas.append(ErrorOptimizacion(
            "ZONAS_EXCEDEN_CAMIONES" if por_zonas else "GRUPOS_EXCEDEN_CAMIONES",
            ("Sin mezclar zonas, hacen falta más camiones de los seleccionados." if por_zonas
             else "Hay más grupos excluyentes de locales que camiones disponibles."),
            detalle=([nota_zonas] if zonas is not None else []) + [
                "Walmart y Cencosud no pueden ir en el mismo viaje que otros clientes "
                "(Punto Azul y La Vega sí pueden ir con Cencosud, antes que el CD), "
                "así que cada grupo necesita su propio camión.",
                f"Grupos en esta ruta: {len(grupos)}. Camiones seleccionados: {ctx['base_num_vehicles']}.",
            ] + detalle,
            sugerencias=[
                f"Selecciona al menos {len(grupos)} camiones.",
            ] + (["O permite mezclar zonas en los ajustes del algoritmo."] if zonas is not None else []) + [
                "O deja los locales de un grupo para otra ruta.",
            ],
            datos={"grupos": {_etiqueta_grupo(g): len(v) for g, v in grupos.items()},
                   "camiones": ctx["base_num_vehicles"]},
        ))
    # Un local que no cabe en el camión más grande va en dos camiones de su
    # grupo (02-12-2026), así que su grupo ocupa dos. Sin esto terminaba en «no
    # encaja junto con el resto de las paradas»: Tottus CD en dos camiones más
    # Walmart CD, que va solo, con dos camiones elegidos (cada camión hace un viaje).
    faltan_camiones_por_reparto = False
    if len(grupos) <= ctx["base_num_vehicles"] and en_dos_camiones:
        mapa = ctx.get("split_mapping", {})
        dobles = {g: [en_dos_camiones[mapa.get(i, i)] for i in v if mapa.get(i, i) in en_dos_camiones]
                  for g, v in grupos.items()}
        necesarios = sum(2 if dobles[g] else 1 for g in grupos)
        if necesarios > ctx["base_num_vehicles"]:
            faltan_camiones_por_reparto = True
            problemas.append(ErrorOptimizacion(
                "GRUPOS_EXCEDEN_CAMIONES",
                "Faltan camiones: un local va en dos camiones y cada grupo necesita el suyo.",
                detalle=[f"{nombre} no cabe en un camión ({_cuanto(kg, palets, pmax)}; {camiones} "
                         f"{_cuanto(kmax, pmax, pmax)}): va en dos."
                         for g in sorted(dobles) for nombre, kg, palets, kmax, pmax, camiones in dobles[g]]
                       + ["Walmart y Cencosud no pueden ir en el mismo viaje que otros clientes "
                          "(Punto Azul y La Vega sí pueden ir con Cencosud), así que cada grupo necesita su propio camión."]
                       + ([nota_zonas] if zonas is not None else [])
                       + [f"{_etiqueta_grupo(g)[:1].upper()}{_etiqueta_grupo(g)[1:]}: {2 if dobles[g] else 1} camión(es)."
                          for g in sorted(grupos)]
                       + [f"Hacen falta {necesarios} camiones. Camiones seleccionados: {ctx['base_num_vehicles']}."],
                sugerencias=[
                    f"Selecciona al menos {necesarios} camiones.",
                    "O baja la carga del local que va en dos camiones, o deja un grupo para otra ruta.",
                ],
                datos={"grupos": {_etiqueta_grupo(g): (2 if dobles[g] else 1) for g in grupos},
                       "camiones": ctx["base_num_vehicles"], "necesarios": necesarios},
            ))

    # ── Refrigerados vs grupos ────────────────────────────────────────────
    # Cada camión atiende UN grupo por viaje (Walmart, Cencosud o el resto), y
    # sólo un refrigerado puede llevar a un local que exige frío. Si los locales
    # que exigen frío forman más grupos que refrigerados hay, uno queda sin
    # camión. Antes esto terminaba en "no encaja junto con el resto de las
    # paradas", que no dice nada: pasó con Walmart + Cencosud + Jumbo y dos
    # refrigerados (el tercero de la flota era de carga seca).
    if nodos_refrigerados:
        camiones_refri = [i for i, f in enumerate(ctx["vehicle_free_base"]) if f]
        grupos_frio = {
            g: {_nombre_local(ctx["extended_locations"][i], i) for i in nodos}
            for g, nodos in _grupos_por_camion([_nodo(i) for i in nodos_refrigerados]).items()
        }
        if camiones_refri and len(grupos_frio) > len(camiones_refri):
            faltan = len(grupos_frio) - len(camiones_refri)
            problemas.append(ErrorOptimizacion(
                "REFRIGERADOS_INSUFICIENTES_POR_GRUPO",
                "Faltan camiones refrigerados: los locales que exigen frío no pueden ir todos juntos.",
                detalle=[
                    "Walmart y Cencosud no comparten camión con otros clientes, y cada camión "
                    "atiende un solo grupo por viaje: cada grupo que exige frío necesita su propio refrigerado.",
                    f"Refrigerados seleccionados: {len(camiones_refri)} de {len(ctx['vehicle_free_base'])} camiones. "
                    f"Grupos que exigen frío: {len(grupos_frio)}.",
                ] + ([nota_zonas] if zonas is not None else [])
                  + [f"{_etiqueta_grupo(g, 'el resto de los clientes')}: {', '.join(sorted(n))}."
                     for g, n in sorted(grupos_frio.items())],
                sugerencias=[
                    f"Selecciona {faltan} camión(es) refrigerado(s) más.",
                ] + (["O permite mezclar zonas en los ajustes del algoritmo."] if zonas is not None else []) + [
                    "O deja los locales de uno de esos grupos para otra ruta.",
                ],
                datos={"grupos_frio": {_etiqueta_grupo(g, 'el resto de los clientes'): sorted(n)
                                       for g, n in grupos_frio.items()},
                       "refrigerados": len(camiones_refri)},
            ))
        # Un local que exige frío y no cabe en el refrigerado más grande va en
        # dos refrigerados de su grupo (02-12-2026). Si ya faltan camiones en
        # total por el mismo reparto, eso basta.
        elif camiones_refri and en_dos_camiones and not faltan_camiones_por_reparto:
            mapa = ctx.get("split_mapping", {})
            dobles_frio = {
                g: sorted({en_dos_camiones[mapa.get(i, i)] for i in nodos if mapa.get(i, i) in en_dos_camiones})
                for g, nodos in _grupos_por_camion([_nodo(i) for i in nodos_refrigerados]).items()
            }
            necesarios = sum(2 if d else 1 for d in dobles_frio.values())
            if necesarios > len(camiones_refri):
                problemas.append(ErrorOptimizacion(
                    "REFRIGERADOS_INSUFICIENTES_POR_GRUPO",
                    "Faltan camiones refrigerados: un local que exige frío va en dos camiones.",
                    detalle=[f"{nombre} no cabe en un camión ({_cuanto(kg, palets, pmax)}; {camiones} "
                             f"{_cuanto(kmax, pmax, pmax)}): va en dos refrigerados."
                             for g in sorted(dobles_frio) for nombre, kg, palets, kmax, pmax, camiones in dobles_frio[g]]
                           + ["Walmart y Cencosud no comparten camión con otros clientes, y cada camión "
                              "atiende un solo grupo por viaje: cada grupo que exige frío necesita su propio refrigerado."]
                           + ([nota_zonas] if zonas is not None else [])
                           + [f"{_etiqueta_grupo(g, 'el resto de los clientes')[:1].upper()}"
                              f"{_etiqueta_grupo(g, 'el resto de los clientes')[1:]}: {2 if d else 1} refrigerado(s)."
                              for g, d in sorted(dobles_frio.items())]
                           + [f"Hacen falta {necesarios} refrigerados. Refrigerados seleccionados: "
                              f"{len(camiones_refri)} de {len(ctx['vehicle_free_base'])} camiones."],
                    sugerencias=[
                        f"Selecciona {necesarios - len(camiones_refri)} camión(es) refrigerado(s) más.",
                        "O baja la carga del local que va en dos camiones, o deja un grupo para otra ruta.",
                    ],
                    datos={"grupos_frio": {_etiqueta_grupo(g, 'el resto de los clientes'): (2 if d else 1)
                                           for g, d in dobles_frio.items()},
                           "refrigerados": len(camiones_refri), "necesarios": necesarios},
                ))

    # ── Camiones chicos vs grupos (07-12-2026) ────────────────────────────
    # Como con el frío: cada camión atiende un grupo por viaje, así que los
    # locales que sólo aceptan camiones chicos necesitan un chico por grupo
    # (dos, si uno de ellos va en dos camiones).
    if locales_solo_chicos and chicos and not sin_camion_chico:
        mapa = ctx.get("split_mapping", {})
        grupos_c = _grupos_por_camion([_nodo(i) for i in nodos_solo_chicos])
        dobles_c = {g: sorted({en_dos_camiones[mapa.get(i, i)][0] for i in nodos if mapa.get(i, i) in en_dos_camiones})
                    for g, nodos in grupos_c.items()}
        necesarios_c = sum(2 if d else 1 for d in dobles_c.values())
        if necesarios_c > len(chicos):
            def _locales_del_grupo(nodos):
                return ", ".join(sorted({_nombre_local(ctx["extended_locations"][i], i) for i in nodos}))
            problemas.append(ErrorOptimizacion(
                "CHICOS_INSUFICIENTES_POR_GRUPO",
                "Faltan camiones chicos: los locales que sólo los aceptan no pueden ir todos juntos.",
                detalle=["Walmart y Cencosud no comparten camión con otros clientes, y cada camión atiende un solo "
                         "grupo por viaje: cada grupo con locales que sólo aceptan camiones chicos necesita su "
                         "propio camión chico."]
                       + ([nota_zonas] if zonas is not None else [])
                       + [f"{_etiqueta_grupo(g, 'el resto de los clientes')[:1].upper()}"
                          f"{_etiqueta_grupo(g, 'el resto de los clientes')[1:]}: {_locales_del_grupo(nodos)}"
                          + (" (uno va en dos camiones)" if dobles_c[g] else "") + "."
                          for g, nodos in sorted(grupos_c.items())]
                       + [f"Hacen falta {necesarios_c} camiones chicos. Camiones chicos elegidos: "
                          f"{len(chicos)} de {len(todos_los_camiones)}."],
                sugerencias=[
                    f"Selecciona {necesarios_c - len(chicos)} camión(es) chico(s) más.",
                    "O deja los locales de uno de esos grupos para otra ruta.",
                ],
                datos={"grupos": {_etiqueta_grupo(g, 'el resto de los clientes'): (2 if d else 1)
                                  for g, d in dobles_c.items()},
                       "chicos": len(chicos), "necesarios": necesarios_c},
            ))

    # ── Máximo de paradas ─────────────────────────────────────────────────
    # Sólo las entregas, que son obligatorias: un retiro que no alcanza a
    # entrar queda fuera con su motivo (D7), no deja la ruta sin solución.
    # Un local en partes cuenta una vez (en dos camiones serían dos paradas, pero eso es opcional).
    paradas_necesarias = len({ctx["split_mapping"].get(i, i) for i in entregas})
    paradas_posibles = ctx["maximo_de_paradas"] * ctx["base_num_vehicles"]
    if paradas_necesarias > paradas_posibles:
        problemas.append(ErrorOptimizacion(
            "PARADAS_INSUFICIENTES",
            "El máximo de paradas por camión no alcanza para todos los locales.",
            detalle=[
                f"Paradas a repartir: {paradas_necesarias}.",
                f"Tope actual: {ctx['maximo_de_paradas']} paradas × {ctx['base_num_vehicles']} camión(es) "
                f"= {paradas_posibles}.",
            ],
            sugerencias=[
                f"Sube 'Máx. paradas / camión' a {-(-paradas_necesarias // max(ctx['base_num_vehicles'], 1))} o más.",
                "O agrega otro camión.",
            ],
            datos={"paradas_necesarias": paradas_necesarias, "paradas_posibles": paradas_posibles},
        ))

    # ── Retiros ───────────────────────────────────────────────────────────
    # Un retiro no se parte: tiene que caber entero (kg y palets) en algún
    # camión. Uno que no cabe en ninguno es un error de los datos (§4.4 del
    # plan): se dice antes de calcular, con el nombre del local. Que todos los
    # retiros juntos pasen de la flota NO es un error (D7): los que no quepan
    # quedan fuera con su motivo; aquí sólo se avisa.
    retiros = [i for i in range(1, ctx["num_nodes"]) if es_retiro[i]]
    if retiros:
        inf = ctx["PALLET_INF"]
        camiones = list(zip(ctx["vehicle_capacities_base"], ctx["vehicle_palets_base"]))

        def _cabe(i):
            kg, pal = ctx["retiro_kg"][i], ctx["retiro_palets"][i]
            return any(kg <= cap and (p >= inf or pal <= p) for cap, p in camiones)

        grandes = [i for i in retiros if not _cabe(i)]
        if grandes:
            cap_max = max(ctx["vehicle_capacities_base"], default=0)
            limitados = [p for p in ctx["vehicle_palets_base"] if p < inf]
            flota = (f"El camión más grande lleva {_num(cap_max)} kg"
                     + (f"; el de más palets, {max(limitados)} palets." if len(limitados) == len(camiones) and limitados
                        else "."))
            problemas.append(ErrorOptimizacion(
                "RETIRO_MAS_GRANDE_QUE_EL_CAMION",
                ("Hay un retiro que no cabe en ningún camión seleccionado." if len(grandes) == 1
                 else f"Hay {len(grandes)} retiros que no caben en ningún camión seleccionado."),
                detalle=["Un retiro no se parte: tiene que caber entero, en kilos y en palets, en un camión."]
                        + [f"{_nombre_local(ctx['extended_locations'][i], i)}: {_num_justo(ctx['retiro_kg'][i])} kg y "
                           f"{_num_justo(ctx['retiro_palets'][i])} palets." for i in grandes]
                        + [flota],
                sugerencias=[
                    "Selecciona un camión más grande.",
                    "O baja lo que se retira en ese local y deja el resto para otra ruta.",
                ],
                datos={"retiros": [_nombre_local(ctx["extended_locations"][i], i) for i in grandes],
                       "capacidad_max_kg": cap_max},
            ))

        kg_retiros = sum(ctx["retiro_kg"][i] for i in retiros)
        kg_flota = sum(ctx["vehicle_capacities_base"])
        if kg_retiros > kg_flota:
            diag.aviso("RETIROS_EXCEDEN_LA_FLOTA",
                       f"Los retiros suman {_num(kg_retiros)} kg y la flota lleva {_num(kg_flota)} kg: "
                       f"alguno va a quedar fuera de la ruta.")
        palets_retiros = sum(ctx["retiro_palets"][i] for i in retiros)
        if all(p < inf for p in ctx["vehicle_palets_base"]):
            palets_flota = sum(ctx["vehicle_palets_base"])
            if palets_retiros > palets_flota:
                diag.aviso("RETIROS_EXCEDEN_LA_FLOTA",
                           f"Los retiros ocupan {_num_justo(palets_retiros)} palets y la flota lleva "
                           f"{_num(palets_flota)}: alguno va a quedar fuera de la ruta.")

    return problemas


def _descarga_mas_larga_que_ventana(apertura, cierre, cl_gap, servicio):
    """La descarga no cabe entre la apertura y el cierre (menos la tolerancia de cierre).

    Desde el 15-10-2026 esos locales se aceptan si el camión llega antes de que
    abra: la descarga empieza al abrir y termina después del cierre. Antes
    dejaban la ruta entera sin solución.
    """
    if apertura is None or cierre is None or cierre <= apertura:
        return False
    largo = cierre - max(0, int(cl_gap or 0)) - apertura
    return int(round(servicio)) > largo


def _por_que_llegar_antes_de_abrir(ref, apertura, cierre, cl_gap, minutos, que="descarga"):
    """Por qué el camión tiene que llegar antes de que abra (ver la función de arriba).

    La holgura de cierre es el margen ANTES del cierre en que la descarga ya
    tiene que haber terminado, no una tolerancia después. Si es tan larga como
    el horario se lo come entero, dure lo que dure la descarga, y entonces es
    ella la que hay que nombrar: el 11-12-2026 la del Cencosud CD pasó de 35 a
    200 min (atiende de 00:00 a 02:00) y el aviso culpaba a una descarga de
    30 min (reclamo del 15-12).
    """
    horario = f"de {_fmt_hhmm(ref + apertura)} a {_fmt_hhmm(ref + cierre)}"
    cl_gap = max(0, int(cl_gap or 0))
    if cl_gap >= cierre - apertura:
        return (f"su holgura de cierre ({cl_gap} min) es igual o más larga que su horario ({horario}) "
                f"y no deja tiempo para la {que}")
    if cl_gap:
        return (f"la {que} ({int(round(minutos))} min) más la holgura de cierre ({cl_gap} min) "
                f"no caben en su horario ({horario})")
    return f"la {que} ({int(round(minutos))} min) dura más que su horario ({horario})"


# ---------------------------------------------------------------------
# Hora de salida de cada camión
# ---------------------------------------------------------------------
#
# El modelo minimiza la jornada de la FLOTA (de la primera salida al último
# regreso): la hora en que arranca cada camión le da lo mismo, salvo la del que
# sale primero. Así todos quedaban con el mismo atraso (cuatro camiones pedidos
# a las 22:00 salían los cuatro a las 23:00: el del CD llegaba sin margen y los
# otros tres esperaban cinco horas a que abriera su primer local), y el ajuste
# de después atrasaba la salida aunque no hubiera espera que ahorrar. Desde el
# 15-10-2026 la salida de cada camión se calcula sobre SU recorrido.

SEGURIDAD_LLEGADA_MINUTOS = 30


def _recorrer_viaje(paradas, salida, vuelta):
    """Horario de un viaje que sale a `salida`: si llega antes de que pueda
    estar en el andén, espera; descarga desde que abre. Devuelve (llegadas,
    inicios de descarga, salidas, regreso, minutos de espera en cada parada)."""
    t = salida
    llegadas, inicios, salidas, esperas = [], [], [], []
    for p in paradas:
        en_el_lugar = t + p["viaje"]
        llegada = en_el_lugar if p["desde"] is None else max(en_el_lugar, p["desde"])
        inicio = llegada if p["abre"] is None else max(llegada, p["abre"])
        t = inicio + p["descarga"]
        llegadas.append(llegada)
        inicios.append(inicio)
        salidas.append(t)
        esperas.append(inicio - en_el_lugar)
    return llegadas, inicios, salidas, t + vuelta, esperas


def horario_del_viaje(paradas, salida_pedida, margen, vuelta, seguridad=SEGURIDAD_LLEGADA_MINUTOS):
    """La salida de UN camión y su horario, sin mirar a los demás.

    Sale a la hora pedida y se atrasa sólo lo que le ahorra espera (a que abra
    un local), sin pasar del margen y sin acercar ninguna llegada a su tope a
    menos de `seguridad` minutos (la que ya estaba más cerca no se mueve).

    paradas: [{"viaje", "desde", "abre", "tope", "descarga"}] en orden, en
    minutos desde la salida de referencia; desde, abre y tope pueden ser None.
    Devuelve None si a la hora pedida ya no se cumple algún tope (el solver lo
    asegura, así que no debería pasar): entonces vale el horario del solver.
    """
    llegadas0, _, _, _, esperas0 = _recorrer_viaje(paradas, salida_pedida, vuelta)
    espera0 = sum(esperas0)
    if any(p["tope"] is not None and llegada > p["tope"] for p, llegada in zip(paradas, llegadas0)):
        return None

    def cabe(atraso):
        llegadas = _recorrer_viaje(paradas, salida_pedida + atraso, vuelta)[0]
        return all(p["tope"] is None or ahora - antes <= max(0, p["tope"] - antes - seguridad)
                   for p, antes, ahora in zip(paradas, llegadas0, llegadas))

    # Atrasar sirve hasta comerse la espera: más allá corre todo el viaje. Lo
    # que cabe disminuye con el atraso, así que se busca el mayor por mitades.
    bajo, alto = 0, max(0, int(espera0))
    while bajo < alto:
        medio = (bajo + alto + 1) // 2
        if cabe(medio):
            bajo = medio
        else:
            alto = medio - 1
    sin_espera = bajo
    atraso = min(sin_espera, max(0, int(margen)))

    llegadas, inicios, salidas, regreso, esperas = _recorrer_viaje(paradas, salida_pedida + atraso, vuelta)
    return {
        "salida": salida_pedida + atraso,
        "atraso": atraso,
        "llegadas": llegadas,
        "inicios": inicios,
        "salidas": salidas,
        "regreso": regreso,
        "esperas": esperas,
        "espera": sum(esperas),
        "esperas_sin_atraso": esperas0,
        "espera_sin_atraso": espera0,
        # Lo que se atrasaría con margen de sobra, y la espera que quedaría.
        "atraso_sin_tope": sin_espera,
        "espera_sin_tope": espera0 - sin_espera,
    }


def revisar_ventanas(ctx, diag):
    """Locales cuya ventana horaria es imposible de cumplir.

    Devuelve (problemas_duros, avisos). Un problema duro es un local al que no
    se puede llegar a tiempo ni saliendo directo del packing: mientras todos los
    locales sean obligatorios, uno solo así deja la ruta entera sin solución.

    Para un local cuya descarga dura más que su horario, «a tiempo» es antes de
    que abra (ver _descarga_mas_larga_que_ventana).
    """
    duros, avisos = [], []
    ref = ctx["reference_departure_minutes"]
    if ref is None:
        return duros, avisos

    tiempos_desde_deposito = ctx["extended_time_matrix"][0] if ctx["extended_time_matrix"] else None
    salida_min = min([o for o in ctx["vehicle_start_offsets_base"] if o is not None], default=0)
    antes_de_abrir = ctx.get("antes_de_abrir") or [False] * ctx["num_nodes"]
    es_retiro = ctx.get("es_retiro") or [False] * ctx["num_nodes"]

    for i in range(1, ctx["num_nodes"]):
        # Un retiro con un horario imposible no deja la ruta sin solución (D7):
        # queda fuera y `retiros_sin_planificar` dice por qué.
        if es_retiro[i]:
            continue
        loc = ctx["extended_locations"][i]
        nombre = _nombre_local(loc, i)
        apertura = ctx["extended_opening"][i]
        cierre = ctx["extended_deadline"][i]
        servicio = int(round(ctx["extended_wait"][i]))
        cl_gap = int(ctx["extended_closing_gap"][i] or 0)

        if apertura is not None and cierre is not None and cierre <= apertura:
            duros.append((i, nombre, "VENTANA_INVERTIDA",
                          f"{nombre}: el horario de atención cierra ({_fmt_hhmm(ref + cierre)}) "
                          f"antes de abrir ({_fmt_hhmm(ref + apertura)})."))
            continue

        if cierre is not None and tiempos_desde_deposito is not None:
            # La matriz ya está extendida: se indexa con el nodo, no con el local original.
            viaje = int(round(tiempos_desde_deposito[i]))
            llegada_mas_temprana = salida_min + viaje
            if antes_de_abrir[i]:
                tope_llegada = apertura
                exigencia = (f"y como {_por_que_llegar_antes_de_abrir(ref, apertura, cierre, cl_gap, servicio)}, "
                             f"hay que llegar antes de que abra, a las {_fmt_hhmm(ref + apertura)}.")
            else:
                tope_llegada = cierre - cl_gap - servicio
                exigencia = (f"y hay que estar antes de las {_fmt_hhmm(ref + tope_llegada)} "
                             f"(cierre {_fmt_hhmm(ref + cierre)} − {cl_gap} min de tolerancia "
                             f"− {servicio} min de descarga).")
            if llegada_mas_temprana > tope_llegada:
                duros.append((i, nombre, "VENTANA_INALCANZABLE",
                              f"{nombre}: saliendo del packing a las {_fmt_hhmm(ref + salida_min)} "
                              f"se llega a las {_fmt_hhmm(ref + llegada_mas_temprana)} como muy pronto, "
                              f"{exigencia}"))
                continue

            if antes_de_abrir[i]:
                diag.aviso("LLEGAR_ANTES_DE_ABRIR",
                           f"{nombre}: {_por_que_llegar_antes_de_abrir(ref, apertura, cierre, cl_gap, servicio)}, "
                           f"así que el camión tiene que llegar antes de que abra ({_fmt_hhmm(ref + apertura)}).")
            margen = tope_llegada - llegada_mas_temprana
            if margen < 30:
                avisos.append(f"{nombre}: quedan sólo {margen} min de margen para llegar "
                              f"{'antes de que abra' if antes_de_abrir[i] else 'a tiempo'}.")

    return duros, avisos


# ---------------------------------------------------------------------
# Diagnóstico DESPUÉS de que el solver no encontró solución
# ---------------------------------------------------------------------
#
# La técnica es la estándar para explicar una infactibilidad: volver a resolver
# soltando UNA restricción por vez. La primera que hace aparecer una solución es
# la que estaba bloqueando la ruta. Cada intento usa un presupuesto corto: no se
# busca la mejor ruta, sólo saber si existe alguna.

RELAJACIONES = [
    # Solo se prueba si un local que puede recibir dos camiones va en 3 partes o más (02-12-2026).
    ("dos_camiones", "MAXIMO_DOS_CAMIONES_POR_LOCAL",
     "La regla de que un local reciba a lo más dos camiones impide armar la ruta.",
     ["Elige camiones más grandes para los locales que reciben dos camiones, o baja su carga.",
      "O saca otros locales de esos camiones."]),
    # Solo se prueba si algún local sólo acepta camiones chicos (07-12-2026).
    ("camion_chico", "SOLO_CAMIONES_CHICOS",
     "Los locales que sólo aceptan camiones chicos impiden armar la ruta: los camiones chicos elegidos "
     "no alcanzan para ellos.",
     ["Agrega otro camión chico (uno que no esté marcado como grande en Camiones).",
      "O saca de esta ruta alguno de los locales que sólo aceptan camiones chicos."]),
    # Solo se prueba si algún camión tiene prioridad de zona (24-11-2026).
    ("prioridad_zona", "PRIORIDAD_DE_ZONA",
     "La prioridad de zona de los camiones impide armar la ruta: los que tienen prioridad no salen de su zona "
     "y los demás no alcanzan para el resto.",
     ["Agrega un camión sin prioridad de zona.",
      "O cambia la prioridad del camión en su ficha (Camiones)."]),
    # Solo se prueba si se pidió no mezclar zonas (ver diagnosticar_infactibilidad).
    ("zonas", "ZONAS_SEPARADAS",
     "La regla de no mezclar la Región Metropolitana con otras zonas impide armar la ruta.",
     ["Permite mezclar zonas en los ajustes del algoritmo.",
      "O selecciona otro camión para que cada zona tenga el suyo."]),
    # Solo se prueba si la ruta lleva Cencosud CD con Punto Azul o La Vega
    # (17-12-2026). Antes iba sólo dentro de «grupos», que se prueba al final:
    # soltar los horarios destrababa primero y el aviso culpaba a los horarios
    # (o, con un local fuera, a la descarga del CD).
    ("orden_cencosud", "ORDEN_CENCOSUD",
     "La regla de que Punto Azul y La Vega vayan antes que Cencosud CD cuando comparten camión "
     "impide armar la ruta: con estos horarios no alcanzan a ir antes.",
     ["Lleva Punto Azul o La Vega en otro camión: así no tienen que ir antes del CD.",
      "O revisa sus horarios en Ubicaciones: tienen que alcanzar a descargar y llegar al CD antes de su cierre."]),
    ("ventanas", "VENTANAS_HORARIAS",
     "Los horarios de atención de los locales hacen imposible la ruta.",
     ["Revisa los horarios de apertura y cierre de los locales de esta ruta.",
      "Adelanta o atrasa la hora de salida de los camiones.",
      "Marca el local como festivo si hoy atiende en otro horario."]),
    ("espera", "TIEMPOS_DE_ESPERA",
     "Los tiempos de descarga estimados no caben en la jornada.",
     ["Activa el límite de tiempo de espera por local, o bájalo.",
      "Revisa en Análisis de Transportes si algún local tiene una espera desproporcionada."]),
    ("horizonte", "HORIZONTE_CONDUCCION",
     "La ruta no cabe en el máximo de horas de conducción por camión.",
     ["Agrega otro camión para repartir los locales.",
      "Saca de la ruta los locales más lejanos."]),
    ("paradas", "MAXIMO_DE_PARADAS",
     "El máximo de paradas por camión impide cubrir todos los locales.",
     ["Sube 'Máx. paradas / camión' en los ajustes del algoritmo.",
      "O agrega otro camión."]),
    ("palets", "PALETS",
     "Los palets en suelo no caben en los camiones.",
     ["Agrega un camión con más palets.",
      "Revisa los palets en suelo cargados por local."]),
    ("capacidad", "CAPACIDAD_KG",
     "La carga en kilos no cabe en los camiones.",
     ["Agrega otro camión o baja las cantidades pedidas."]),
    ("refrigeracion", "REFRIGERACION",
     "La exigencia de camión refrigerado impide armar la ruta.",
     ["Selecciona más camiones refrigerados.",
      "O deja los locales que exigen frío para otra ruta."]),
    ("grupos", "GRUPOS_EXCLUSIVOS",
     "La regla de que Walmart y Cencosud viajen separados (y de que Punto Azul y La Vega "
     "vayan antes que Cencosud CD cuando comparten camión) impide armar la ruta.",
     ["Selecciona un camión más para que cada grupo tenga el suyo.",
      "O arma rutas distintas para Walmart y Cencosud."]),
]

# Cómo se nombra cada restricción al explicar un fallo y en el avance del
# diagnóstico (17-12-2026): (nombre, plural), para «lo impide la regla…» o
# «lo impiden los horarios…». Antes el avance mostraba la clave («probando sin
# «ventanas»»).
NOMBRE_DE_LA_RELAJACION = {
    "dos_camiones": ("la regla de que un local reciba a lo más dos camiones", False),
    "camion_chico": ("la regla de que algunos locales sólo aceptan camiones chicos", False),
    "prioridad_zona": ("la prioridad de zona de los camiones", False),
    "zonas": ("la regla de no mezclar zonas", False),
    "orden_cencosud": ("la regla de que Punto Azul y La Vega vayan antes que Cencosud CD", False),
    "ventanas": ("los horarios de atención de los locales", True),
    "espera": ("los tiempos de descarga", True),
    "horizonte": ("el máximo de horas de conducción por camión", False),
    "paradas": ("el máximo de paradas por camión", False),
    "palets": ("el límite de palets en suelo de los camiones", False),
    "capacidad": ("el límite de kilos de los camiones", False),
    "refrigeracion": ("la exigencia de camión refrigerado", False),
    "grupos": ("la regla de que Walmart y Cencosud viajen separados", False),
}


def _nombre_de_la_relajacion(clave):
    return NOMBRE_DE_LA_RELAJACION.get(clave, (f"la restricción «{clave}»", False))


def _hay_orden_de_cencosud(ctx):
    """¿La ruta lleva Cencosud CD y alguna entrega a Punto Azul o La Vega?"""
    grupos = ctx.get("node_group") or []
    locales = ctx.get("extended_locations") or []
    return "CENCOSUD" in grupos and any(
        g == "OTHER" and _acompana_a_cencosud(loc.get("identificador", ""))
        for g, loc in zip(grupos, locales))


def _sugerencias_de_la_causa(clave, sugerencias, ctx):
    """Las sugerencias de la regla que bloquea, con los nombres de esta ruta:
    si sólo va Punto Azul, «Lleva Punto Azul en otro camión», no «Punto Azul o
    La Vega»."""
    if clave != "orden_cencosud":
        return list(sugerencias)
    presentes = []
    for g, loc in zip(ctx.get("node_group") or [], ctx.get("extended_locations") or []):
        ident = (loc.get("identificador") or "").upper()
        for tag in ACOMPANANTES_DE_CENCOSUD:
            nombre = tag.title()
            if g == "OTHER" and tag in ident and nombre not in presentes:
                presentes.append(nombre)
    if len(presentes) != 1:
        return list(sugerencias)
    quien = presentes[0]
    return [f"Lleva {quien} en otro camión: así no tiene que ir antes del CD.",
            f"O revisa el horario de {quien} en Ubicaciones: tiene que alcanzar a descargar y llegar "
            f"al CD antes de su cierre."]


def _relajaciones_aplicables(ctx):
    """Las de RELAJACIONES que pueden cambiar algo en esta ruta: soltar una
    regla que no se usa no destraba nada y sólo gasta tiempo."""
    return [r for r in RELAJACIONES
            if (r[0] != "zonas" or ctx.get("node_zona_clase") is not None)
            and (r[0] != "prioridad_zona" or any(ctx.get("vehicle_prioridad_base") or []))
            and (r[0] != "camion_chico" or any(ctx.get("node_solo_chicos") or []))
            and (r[0] != "orden_cencosud" or _hay_orden_de_cencosud(ctx))
            and (r[0] != "dos_camiones"
                 or any(len(n) >= 3 for n in (ctx.get("partes_por_local") or {}).values()))]


def _primera_relajacion_que_destraba(construir_modelo, ctx, diag, segundos):
    """Suelta UNA restricción a la vez, en el orden de RELAJACIONES, y devuelve
    la primera con la que sí hay ruta (su fila de RELAJACIONES), o None."""
    relajaciones = _relajaciones_aplicables(ctx)
    for n_prueba, relajacion in enumerate(relajaciones, start=1):
        clave, codigo = relajacion[0], relajacion[1]
        update_job_status(diag.job_id, "diagnosticando",
                          f"Buscando la causa: probando sin {_nombre_de_la_relajacion(clave)[0]} "
                          f"({n_prueba} de {len(relajaciones)})...",
                          84 + int(12 * n_prueba / len(relajaciones)))
        try:
            modelo = construir_modelo(relajar=frozenset([clave]), silencioso=True)
            sol = modelo["routing"].SolveWithParameters(_parametros_rapidos(segundos))
        except Exception as e:
            diag.aviso("DIAGNOSTICO_RELAJACION_FALLO", f"Prueba '{clave}' falló: {e}")
            continue

        if sol:
            diag.error(f"BLOQUEA_{codigo}", f"Sin la restricción «{clave}» sí hay solución: es la que bloquea.")
            return relajacion
        diag.info(f"DIAGNOSTICO_{codigo}", f"Soltar «{clave}» tampoco alcanza.")
    return None


def _resumen_de_paradas(ctx):
    """Las paradas como las vio el optimizador, para explicar un fallo (17-12-2026).

    Va en `diagnostico` y la app lo pasa a TomatAI: con esto puede contestar
    «¿y si salgo antes?» sin adivinar los horarios. Un local partido en varias
    partes va una sola vez.
    """
    ref = ctx["reference_departure_minutes"]
    antes = ctx.get("antes_de_abrir") or [False] * ctx["num_nodes"]
    es_retiro = ctx.get("es_retiro") or [False] * ctx["num_nodes"]
    tiempos = ctx["extended_time_matrix"] or []

    def hora(m):
        return _fmt_hhmm(ref + int(m)) if ref is not None and m is not None else None

    paradas, vistos = [], set()
    for i in range(1, ctx["num_nodes"]):
        nombre = _nombre_local(ctx["extended_locations"][i], i)
        tipo = "retiro" if es_retiro[i] else "entrega"
        if (nombre, tipo) in vistos:
            continue
        vistos.add((nombre, tipo))
        kg = sum(ctx["extended_demands"][j] for j in range(1, ctx["num_nodes"])
                 if not es_retiro[j] and _nombre_local(ctx["extended_locations"][j], j) == nombre)
        paradas.append({
            "local": nombre,
            "tipo": tipo,
            "abre": hora(ctx["extended_opening"][i]),
            "cierra": hora(ctx["extended_deadline"][i]),
            "holgura_de_apertura_min": int(ctx["extended_opening_gap"][i] or 0),
            "holgura_de_cierre_min": int(ctx["extended_closing_gap"][i] or 0),
            "descarga_min": int(round(ctx["extended_wait"][i])),
            "llega_antes_de_abrir": bool(antes[i]),
            "viaje_desde_el_packing_min": int(round(tiempos[0][i])) if tiempos else None,
            "kg": (None if es_retiro[i] else round(kg, 1)),
        })
    return {"salida": hora(0), "camiones": ctx["base_num_vehicles"], "paradas": paradas}


def _viajes_cercanos(i, ctx, cuantos=6):
    """Los minutos de viaje entre el local `i` y sus `cuantos` vecinos más cercanos, en los dos sentidos."""
    tiempos = ctx["extended_time_matrix"] or []
    if not tiempos:
        return []
    nombre_i = _nombre_local(ctx["extended_locations"][i], i)
    otros = {}
    for j in range(1, ctx["num_nodes"]):
        nombre_j = _nombre_local(ctx["extended_locations"][j], j)
        if nombre_j != nombre_i and nombre_j not in otros:
            otros[nombre_j] = j
    cercanos = sorted(otros.items(), key=lambda par: min(tiempos[i][par[1]], tiempos[par[1]][i]))[:cuantos]
    viajes = []
    for nombre_j, j in cercanos:
        viajes.append({"desde": nombre_j, "hasta": nombre_i, "min": int(round(tiempos[j][i]))})
        viajes.append({"desde": nombre_i, "hasta": nombre_j, "min": int(round(tiempos[i][j]))})
    return viajes


def _parametros_rapidos(segundos):
    p = pywrapcp.DefaultRoutingSearchParameters()
    p.first_solution_strategy = routing_enums_pb2.FirstSolutionStrategy.PATH_CHEAPEST_ARC
    p.time_limit.FromSeconds(max(1, int(segundos)))
    return p


def _motivo_probable_del_descarte(i, ctx):
    """Por qué un local concreto quedó fuera. Se responde con las mismas
    comprobaciones de las revisiones previas, pero aplicadas a ese nodo."""
    loc = ctx["extended_locations"][i]
    ref = ctx["reference_departure_minutes"]
    servicio = int(round(ctx["extended_wait"][i]))
    apertura = ctx["extended_opening"][i]
    cierre = ctx["extended_deadline"][i]
    cl_gap = int(ctx["extended_closing_gap"][i] or 0)

    if ctx["extended_demands"][i] > max(ctx["vehicle_capacities_base"], default=0):
        return (f"pide {_num(ctx['extended_demands'][i])} kg y el camión más grande "
                f"lleva {_num(max(ctx['vehicle_capacities_base'], default=0))} kg")

    if ctx["extended_refrigerate"][i] and not any(ctx["vehicle_free_base"]):
        return "exige camión refrigerado y no hay ninguno seleccionado"

    solo_chicos_i = (ctx.get("node_solo_chicos") or [False] * ctx["num_nodes"])[i]
    grandes_base = ctx.get("vehicle_grande_base") or []
    if solo_chicos_i and grandes_base and all(grandes_base):
        return "sólo acepta camiones chicos y todos los camiones seleccionados son grandes"

    antes = (ctx.get("antes_de_abrir") or [False] * ctx["num_nodes"])[i]

    # La matriz ya está extendida: se indexa con el nodo, no con el local original.
    if ref is not None and cierre is not None:
        tiempos = ctx["extended_time_matrix"][0] if ctx["extended_time_matrix"] else None
        if tiempos is not None:
            viaje = int(round(tiempos[i]))
            salida_min = min([o for o in ctx["vehicle_start_offsets_base"] if o is not None], default=0)
            tope = apertura if antes else cierre - cl_gap - servicio
            if salida_min + viaje > tope:
                if antes:
                    return (f"{_por_que_llegar_antes_de_abrir(ref, apertura, cierre, cl_gap, servicio)}, así que "
                            f"hay que llegar antes de que abra ({_fmt_hhmm(ref + apertura)}), y el viaje desde "
                            f"el packing toma {viaje} min: no se alcanza")
                return (f"cierra a las {_fmt_hhmm(ref + cierre)} y el viaje desde el packing "
                        f"toma {viaje} min: no se alcanza a llegar")

    tiempos = ctx["extended_time_matrix"][0] if ctx["extended_time_matrix"] else None
    if tiempos is not None:
        ida_vuelta = int(round(tiempos[i])) + int(round(ctx["extended_time_matrix"][i][0]))
        if ida_vuelta > ctx["HORIZON"]:
            return (f"ir y volver toma {ida_vuelta} min de conducción y el tope por camión "
                    f"es de {ctx['HORIZON']} min")

    palet_i = ctx["extended_palets"][i]
    max_palets = max([p for p in ctx["vehicle_palets_base"] if p < ctx["PALLET_INF"]], default=None)
    if max_palets is not None and palet_i > max_palets:
        return f"ocupa {_num(palet_i, 1)} palets y el camión con más espacio lleva {max_palets}"

    if antes and ref is not None:
        return (f"{_por_que_llegar_antes_de_abrir(ref, apertura, cierre, cl_gap, servicio)}, así que el camión "
                f"tiene que llegar antes de que abra ({_fmt_hhmm(ref + apertura)}): no calza con el resto "
                f"de las paradas")

    prioridades = ctx.get("vehicle_prioridad_base") or []
    if any(prioridades):
        zona_i = ctx["node_zona_prioridad"][i]
        pueden = [p for p in prioridades if p is None or p == zona_i]
        if len(pueden) < len(prioridades):
            donde = PRIORIDAD_ETIQUETAS.get(zona_i) or (loc.get("zona") or "sin zona")
            return (f"es de {donde} y solo {len(pueden)} de los {len(prioridades)} camiones pueden ir ahí "
                    f"(los demás tienen prioridad de otra zona): no encaja dentro de sus tiempos")

    if solo_chicos_i:
        n_chicos = sum(1 for g in grandes_base if not g)
        if n_chicos < len(grandes_base):
            return (f"sólo acepta camiones chicos y solo {n_chicos} de los {len(grandes_base)} camiones lo son: "
                    f"no encaja dentro de sus tiempos")

    if ctx.get("node_zona_clase") is not None:
        zona = {ZONA_METRO: "de la Región Metropolitana", ZONA_OTRA: "de otras zonas"}.get(
            ctx["node_zona_clase"][i], "de su zona")
        return (f"no encaja junto con el resto de las paradas {zona} dentro de los tiempos disponibles "
                f"(no se mezclan zonas: permitirlo en los ajustes del algoritmo puede destrabarlo)")

    # Punto Azul / La Vega en una ruta con Cencosud CD: en el camión del CD
    # solo pueden ir ANTES que el CD, y eso puede no alcanzar su horario.
    grupos = ctx.get("node_group") or []
    if (_acompana_a_cencosud(loc.get("identificador", "")) and "CENCOSUD" in grupos
            and (i >= len(grupos) or grupos[i] == "OTHER")):
        return ("no encaja dentro de los tiempos disponibles: en el camión de Cencosud CD solo puede ir "
                "antes que el CD y así no se alcanza; con un camión más puede ir aparte")

    return "no encaja junto con el resto de las paradas dentro de los tiempos disponibles"


def _motivo_del_retiro_sin_planificar(i, ctx, rutas, camiones_libres):
    """Por qué el retiro del nodo `i` quedó fuera de la ruta (D7).

    Se mira lo que podría haberlo hecho: cada camión de la solución, pasando
    después de su última entrega (D1), y cada camión que no salió, desde el
    packing. Primero el horario, después el espacio, las paradas y la
    conducción; el primero que ningún camión cumple es el motivo.

    rutas: [{"zona", "ultima_entrega", "sale_de_ultima_entrega", "ultimo",
             "kg_libre", "palets_libre", "paradas_libres", "conduccion"}]
    camiones_libres: [(camión, minuto de salida)] los que no salieron.
    """
    tiempos = ctx["extended_time_matrix"]
    ref = ctx["reference_departure_minutes"]
    zonas = ctx.get("node_zona_clase")
    inf = ctx["PALLET_INF"]
    kg, pal = ctx["retiro_kg"][i], ctx["retiro_palets"][i]
    minutos = int(round(ctx["extended_wait"][i]))

    prioridades = ctx.get("vehicle_prioridad_base") or [None] * ctx["base_num_vehicles"]
    zona_prioridad = (ctx.get("node_zona_prioridad") or [None] * ctx["num_nodes"])[i]
    # Un retiro en un local que sólo acepta camiones chicos, sólo en uno chico (07-12-2026).
    solo_chicos_i = (ctx.get("node_solo_chicos") or [False] * ctx["num_nodes"])[i]
    grandes_base = ctx.get("vehicle_grande_base") or [False] * ctx["base_num_vehicles"]

    def _puede_ir(base):  # un camión con prioridad no sale de su zona; uno grande no va donde sólo entran chicos
        return ((prioridades[base] is None or prioridades[base] == zona_prioridad)
                and (not solo_chicos_i or not grandes_base[base]))

    candidatos = []
    for r in rutas:
        if zonas is not None and r["zona"] is not None and r["zona"] != zonas[i]:
            continue  # sin mezclar zonas, sólo los camiones de su zona
        if not _puede_ir(r["base"]):
            continue
        ultimo = r["ultimo"]
        desvio = int(round(tiempos[ultimo][i] + tiempos[i][0] - tiempos[ultimo][0]))
        candidatos.append({
            "llegada": r["sale_de_ultima_entrega"] + int(round(tiempos[r["ultima_entrega"]][i])),
            "kg_libre": r["kg_libre"], "palets_libre": r["palets_libre"],
            "paradas_libres": r["paradas_libres"], "conduccion": r["conduccion"] + desvio,
        })
    for base, salida in camiones_libres:
        if not _puede_ir(base):
            continue
        palets = ctx["vehicle_palets_base"][base]
        candidatos.append({
            "llegada": int(salida or 0) + int(round(tiempos[0][i])),
            "kg_libre": ctx["vehicle_capacities_base"][base],
            "palets_libre": None if palets >= inf else palets,
            "paradas_libres": ctx["maximo_de_paradas"],
            "conduccion": int(round(tiempos[0][i] + tiempos[i][0])),
        })
    if not candidatos:
        if solo_chicos_i:
            return "sólo acepta camiones chicos y ningún camión chico pasa por ahí ni queda libre para ir a retirar"
        return "ningún camión de su zona pasa por ahí y no queda un camión libre para ir a retirar"

    # 1) El horario: el tope de llegada es el de una entrega (cierre −
    #    tolerancia − carga), o la apertura si la carga dura más que el horario.
    tope = None
    apertura, cierre = ctx["extended_opening"][i], ctx["extended_deadline"][i]
    antes = (ctx.get("antes_de_abrir") or [False] * ctx["num_nodes"])[i]
    tolerancia = max(0, int(ctx["extended_closing_gap"][i] or 0))
    if ref is not None:
        if antes and apertura is not None:
            tope = int(apertura)
        elif cierre is not None:
            t = int(cierre) - tolerancia - minutos
            tope = t if t > 0 else None
    a_tiempo = [c for c in candidatos if tope is None or c["llegada"] <= tope]
    if not a_tiempo:
        primero = _fmt_hhmm(ref + min(c["llegada"] for c in candidatos))
        if antes:
            por_que = _por_que_llegar_antes_de_abrir(ref, apertura, cierre, tolerancia, minutos, que="carga")
            return (f"{por_que}, así que hay que llegar antes de que abra ({_fmt_hhmm(ref + tope)}), y el "
                    f"primer camión que puede pasar después de sus entregas llega a las {primero}")
        # La tolerancia del cierre se dice: sin ella, «12:00 − 30 min» no da
        # las 11:20 que exige (como en el motivo de una entrega).
        con_tolerancia = f" y {tolerancia} min de tolerancia" if tolerancia else ""
        return (f"cierra a las {_fmt_hhmm(ref + int(cierre))}: con {minutos} min de carga{con_tolerancia} hay que "
                f"llegar antes de las {_fmt_hhmm(ref + tope)}, y el primer camión que puede pasar después de sus "
                f"entregas llega a las {primero}")

    # 2) El espacio, por separado de lo entregado.
    def _cabe(c):
        return c["kg_libre"] >= kg and (c["palets_libre"] is None or c["palets_libre"] >= pal)

    con_espacio = [c for c in a_tiempo if _cabe(c)]
    if not con_espacio:
        mejor = max(a_tiempo, key=lambda c: (c["kg_libre"],
                                             inf if c["palets_libre"] is None else c["palets_libre"]))
        libre = (f"{_num(max(0, mejor['kg_libre']))} kg"
                 + ("" if mejor["palets_libre"] is None else f" y {_num_justo(max(0, mejor['palets_libre']))} palets"))
        return (f"no queda espacio: el retiro ocupa {_num_justo(kg)} kg y {_num_justo(pal)} palets, y al camión con más "
                f"lugar que alcanza a llegar le quedan {libre} después de sus otros retiros")

    # 3) Las paradas (D6: el retiro es una parada más).
    con_parada = [c for c in con_espacio if c["paradas_libres"] >= 1]
    if not con_parada:
        return (f"los camiones que alcanzan a llegar y tienen espacio ya hacen el máximo de "
                f"{ctx['maximo_de_paradas']} paradas")

    # 4) Las horas de conducción.
    if all(c["conduccion"] > ctx["HORIZON"] for c in con_parada):
        return f"pasar a retirar dejaría a cada camión con más de {ctx['HORIZON']} min de conducción"

    return ("no calza con los horarios y el espacio de los camiones después de sus entregas "
            "(junto con sus otros retiros)")


def diagnosticar_infactibilidad(construir_modelo, ctx, diag, segundos_por_intento=8,
                                estado_solver=None, tiempo_calculo=None):
    """Identifica QUÉ restricción bloquea la ruta y devuelve un ErrorOptimizacion.

    `estado_solver` sirve para el caso en que NINGUNA restricción explique el
    fallo: si además se agotó el tiempo, lo más probable es que el problema sea
    grande y no imposible.
    """

    diag.info("DIAGNOSTICO_INICIO",
              "No hubo solución: probando qué restricción la impide "
              f"({segundos_por_intento}s por prueba).")
    update_job_status(diag.job_id, "diagnosticando",
                      "No hubo ruta posible: buscando qué locales no se pueden atender...", 82)

    # ── Paso 1: ¿qué locales son los imposibles? ──────────────────────────
    # Con disyunciones el solver puede dejar locales fuera pagando una multa.
    # Los que deje fuera son, literalmente, los que no se pueden atender.
    try:
        modelo = construir_modelo(permitir_descartes=True, silencioso=True)
        sol = modelo["routing"].SolveWithParameters(_parametros_rapidos(segundos_por_intento * 2))
    except Exception as e:
        diag.aviso("DIAGNOSTICO_DESCARTES_FALLO", f"No se pudo probar con descartes: {e}")
        sol, modelo = None, None

    if sol and modelo:
        routing_d, manager_d = modelo["routing"], modelo["manager"]
        visitados = set()
        for v in range(routing_d.vehicles()):
            idx = routing_d.Start(v)
            while not routing_d.IsEnd(idx):
                visitados.add(manager_d.IndexToNode(idx))
                idx = sol.Value(routing_d.NextVar(idx))
        # Sólo las entregas: un retiro siempre se puede dejar fuera (es
        # opcional), así que nunca es el que impide la ruta.
        es_retiro = ctx.get("es_retiro") or [False] * ctx["num_nodes"]
        entregas = [i for i in range(1, ctx["num_nodes"]) if not es_retiro[i]]
        fuera = [i for i in entregas if i not in visitados]

        # Si quedan fuera TODOS los locales, el problema no es de un local
        # concreto sino una restricción global (horizonte, paradas, capacidad):
        # eso lo responde mejor la escalera de relajaciones de más abajo.
        if fuera and len(fuera) == len(entregas):
            diag.info("DESCARTE_TOTAL",
                      "Ningún local es alcanzable: la causa es global, no de un local puntual.")
            fuera = []

        if fuera:
            return _error_de_locales_fuera(fuera, construir_modelo, ctx, diag, segundos_por_intento)

    # ── Paso 2: soltar una restricción a la vez ───────────────────────────
    # Sólo las que se usan en esta ruta (_relajaciones_aplicables).
    causa = _primera_relajacion_que_destraba(construir_modelo, ctx, diag, segundos_por_intento)
    if causa:
        clave, codigo, mensaje, sugerencias = causa
        return ErrorOptimizacion(
            codigo,
            mensaje,
            detalle=[
                "Se probó a armar la ruta ignorando esa restricción y ahí sí hubo solución, "
                "así que es la que está impidiendo el cálculo.",
            ],
            sugerencias=_sugerencias_de_la_causa(clave, sugerencias, ctx),
            datos={"restriccion_que_bloquea": clave, "causa": _nombre_de_la_relajacion(clave)[0],
                   "ruta": _ruta_para_explicar(ctx)},
        )

    # ── Paso 3: ninguna restricción por sí sola lo explica ────────────────
    # Si además se acabó el tiempo, el diagnóstico honesto es "es grande", no
    # "es imposible": son problemas con soluciones opuestas.
    if estado_solver == routing_enums_pb2.RoutingSearchStatus.ROUTING_FAIL_TIMEOUT:
        minutos = max(1, int(round((tiempo_calculo or 0) / 60)))
        return ErrorOptimizacion(
            "TIEMPO_DE_CALCULO_INSUFICIENTE",
            "Se acabó el tiempo de cálculo antes de encontrar una ruta.",
            detalle=[
                f"Se usaron {minutos} min de cálculo para {ctx['num_nodes'] - 1} paradas "
                f"y {ctx['base_num_vehicles']} camión(es).",
                "Se probó soltando cada restricción por separado y ninguna destraba el cálculo "
                "por sí sola, así que no parece haber una condición imposible: el problema es "
                "grande y no alcanzó el tiempo.",
            ],
            sugerencias=[
                "Sube el 'Tiempo de cálculo' en los ajustes del algoritmo.",
                "O divide la carga en dos optimizaciones con menos locales.",
            ],
            datos={"solver_status": int(estado_solver), "ruta": _ruta_para_explicar(ctx)},
        )

    return ErrorOptimizacion(
        "SIN_SOLUCION",
        "No se encontró ninguna ruta que cumpla las restricciones, y no hay una sola causa.",
        detalle=[
            "Se probó soltando cada restricción por separado (horarios, paradas, palets, "
            "capacidad, refrigeración, grupos) y ninguna por sí sola destraba el cálculo: "
            "hay varias condiciones apretadas a la vez.",
            f"Locales: {sum(1 for r in (ctx.get('es_retiro') or [False] * ctx['num_nodes'])[1:] if not r)} · "
            f"camiones: {ctx['base_num_vehicles']} · "
            f"carga: {_num(sum(ctx['extended_demands'][1:]))} kg de "
            f"{_num(sum(ctx['vehicle_capacities_base']))} kg disponibles.",
        ],
        sugerencias=[
            "Divide la carga en dos rutas con menos locales.",
            "Agrega camiones o sube el tiempo de cálculo.",
            "Revisa los horarios de los locales más restrictivos.",
        ],
        datos={"ruta": _ruta_para_explicar(ctx)},
    )


def _ruta_para_explicar(ctx):
    """_resumen_de_paradas sin riesgo: explicar un fallo nunca debe romper el aviso."""
    try:
        return _resumen_de_paradas(ctx)
    except Exception as e:
        print(f"⚠️ No se pudo resumir la ruta para el diagnóstico: {type(e).__name__}: {e}", flush=True)
        return None


def _error_de_locales_fuera(fuera, construir_modelo, ctx, diag, segundos):
    """LOCALES_IMPOSIBLES: qué locales quedan fuera y, desde el 17-12-2026,
    también QUÉ regla los deja fuera.

    El motivo de cada local se adivina mirando sólo ese local. Con Punto Azul
    obligado a ir antes del Cencosud CD, eso culpaba a la descarga del CD
    (reclamo del 15-12). Por eso además se suelta una regla a la vez, como
    cuando no queda fuera un local concreto: la primera con la que sí hay ruta
    es la causa, y va en el mensaje.
    """
    nombres, vistos, indices = [], set(), []
    for i in fuera:
        nombre = _nombre_local(ctx["extended_locations"][i], i)
        if nombre in vistos:
            continue
        vistos.add(nombre)
        indices.append(i)
        nombres.append(f"{nombre}: {_motivo_probable_del_descarte(i, ctx)}.")
    n = len(vistos)
    diag.error("LOCALES_IMPOSIBLES", f"{n} local(es) no se pueden atender con esta configuración.")

    # Una holgura de cierre que se come el horario entero casi siempre es un
    # dato mal puesto: la ayuda de Ubicaciones la explicaba al revés (15-12).
    antes = ctx.get("antes_de_abrir") or [False] * ctx["num_nodes"]
    revisar_holgura = []
    for i in indices:
        apertura, cierre = ctx["extended_opening"][i], ctx["extended_deadline"][i]
        cl_gap = max(0, int(ctx["extended_closing_gap"][i] or 0))
        if antes[i] and apertura is not None and cierre is not None and cl_gap >= cierre - apertura:
            revisar_holgura.append(
                f"Revisa la «Holgura de cierre» de {_nombre_local(ctx['extended_locations'][i], i)} en "
                f"Ubicaciones: son los minutos ANTES del cierre en que la descarga ya tiene que haber "
                f"terminado, y con {cl_gap} min no le queda horario.")

    try:
        viajes = [v for i in indices for v in _viajes_cercanos(i, ctx)]
    except Exception as e:
        print(f"⚠️ No se pudieron calcular los viajes para el diagnóstico: {e}", flush=True)
        viajes = []
    datos = {"locales_sin_solucion": nombres, "viajes": viajes, "ruta": _ruta_para_explicar(ctx)}

    fuera_de_alcance = f"{n} {'local queda' if n == 1 else 'locales quedan'} fuera de alcance"
    sacarlos = f"saca {'ese local' if n == 1 else 'esos locales'} de la ruta y vuelve a optimizar."

    causa = _primera_relajacion_que_destraba(construir_modelo, ctx, diag, segundos)
    if causa:
        clave, codigo, _mensaje, sugerencias_de_la_causa = causa
        nombre, plural = _nombre_de_la_relajacion(clave)
        datos.update(restriccion_que_bloquea=clave, codigo_de_la_causa=codigo, causa=nombre)
        return ErrorOptimizacion(
            "LOCALES_IMPOSIBLES",
            (f"No se puede armar la ruta porque {fuera_de_alcance}: "
             f"{'lo impiden' if plural else 'lo impide'} {nombre}."),
            detalle=nombres + [f"Se probó armar la ruta sin {nombre}, con todo lo demás igual, y ahí sí sale."],
            sugerencias=(_sugerencias_de_la_causa(clave, sugerencias_de_la_causa, ctx)
                         + revisar_holgura + [f"O {sacarlos}"]),
            datos=datos,
        )

    return ErrorOptimizacion(
        "LOCALES_IMPOSIBLES",
        f"No se puede armar la ruta porque {fuera_de_alcance}.",
        detalle=nombres,
        sugerencias=revisar_holgura + [
            sacarlos[0].upper() + sacarlos[1:],
            "O corrige lo que los deja fuera (horario, camión, cantidades) y reintenta.",
        ],
        datos=datos,
    )


# ---------------------------------------------------------------------
# API
# ---------------------------------------------------------------------

@app.route("/optimize", methods=["POST"])
def optimize():
    job_id = None
    
    # ---------------------- Datos fijos de negocio ---------------------
    ubicaciones_refrigeradas = [
        "WALMART CD", "CENCOSUD CD", "SANTA ISABEL LOCAL", "JUMBO LOCAL",
        "TOTTUS CD", "TOTTUS LOCAL", "UNIMARC CD", "UNIMARC LOCAL",
        "ARAMARK", "SODEXO"
    ]

    # ------------------------- Parse de entrada ------------------------
    try:
        raw_data = request.get_json()
        if raw_data is None:
            return jsonify(error="No se recibió JSON válido"), 400

        if isinstance(raw_data, list):
            if len(raw_data) != 3:
                return jsonify(error="Se esperaba [data, truck_ids, user_id]"), 400
            data, truck_ids, user_id = raw_data
        else:
            data, truck_ids, user_id = raw_data, [], None

        job_id = data.get("job_id")
        diag = Diagnostico(job_id)
        update_job_status(job_id, "preparacion", "Recibiendo datos y revisando que la ruta sea posible...", 10)

        # Revisión de estructura ANTES de tocar nada: una clave faltante reventaba
        # con KeyError y el usuario recibía "Error interno: locations".
        revisar_estructura(data, truck_ids, diag)

        _fecha_str = data.get("fecha") or data.get("date")
        if _fecha_str:
            try:
                if "T" in str(_fecha_str):
                    _dia_semana = datetime.fromisoformat(str(_fecha_str)).weekday()
                else:
                    from datetime import date as _date_cls
                    _dia_semana = _date_cls.fromisoformat(str(_fecha_str)).weekday()
            except Exception:
                _dia_semana = datetime.now().weekday()
        else:
            _dia_semana = datetime.now().weekday()
        
        _DIA_NOMBRES = ["Lun", "Mar", "Mié", "Jue", "Vie", "Sáb", "Dom"]
        es_dia_segunda_ventana_np = _dia_semana in (3, 4, 5) 
        print(f"📆 Día detectado: {_DIA_NOMBRES[_dia_semana]} "
              f"(weekday={_dia_semana}) — "
              f"{'✅ Aplica 2da ventana Nicolas Palma' if es_dia_segunda_ventana_np else '⏭ Sin 2da ventana'}")

        locations = data["locations"]
        base_num_vehicles = data["max_vehicles"]
        vehicle_capacities_base = data["vehicle_capacities"]
        distance_matrix = data["distance_matrix"]
        time_matrix = data.get("time_matrix")

        vehicle_palets_base = data.get("vehicle_palets", [0] * base_num_vehicles)
        vehicle_consume_base = data.get("vehicle_consume", [1] * base_num_vehicles)
        vehicle_free_base = data.get("vehicle_free", [0] * base_num_vehicles)
        multiplicador_tiempo = float(data.get("multiplicador_tiempo", 1.0) or 1.0)
        
        if multiplicador_tiempo <= 0:
            return jsonify(error="multiplicador_tiempo debe ser > 0"), 400

        maximo_de_paradas = int(data.get("maximas_paradas_camion", 100))
        if maximo_de_paradas <= 0:
            return jsonify(error="maximas_paradas_camion debe ser > 0"), 400

        tiempo_calculo_min = float(data.get("tiempo_calculo", 2))
        tiempo_calculo = int(tiempo_calculo_min * 60)
        HORIZON = int(data.get("max_time_per_trip", 480))
        reload_service_time = int(data.get("reload_service_time", 0))

        # ─────────────────────────────────────────────────────────────────────
        # TOPE DEL TIEMPO DE ESPERA POR LOCAL (minutos)
        # ─────────────────────────────────────────────────────────────────────
        # Lo decide quien arma la ruta, desde la pantalla de demandas:
        #   limitar_espera=False → se usa la espera real estimada de cada local,
        #                          sin recortar (rutas más realistas, pero un
        #                          local con espera enorme puede dejar el
        #                          problema sin solución).
        #   limitar_espera=True  → se recorta a max_wait_minutes (por defecto 30).
        # Antes era una constante en el código y hubo que editarla y desplegar
        # cada vez que se quería probar otro valor (ver historial del repo).
        limitar_espera = data.get("limitar_espera")
        if limitar_espera is None:
            limitar_espera = True
        limitar_espera = bool(limitar_espera) and str(limitar_espera).lower() not in ("false", "0")

        try:
            max_wait_minutes_cfg = float(data.get("max_wait_minutes", 30) or 30)
        except Exception:
            return jsonify(error="max_wait_minutes debe ser un número"), 400
        if max_wait_minutes_cfg <= 0:
            limitar_espera = False

        max_wait_minutes_cap = max_wait_minutes_cfg if limitar_espera else float("inf")
        esperas_recortadas = []

        # ─────────────────────────────────────────────────────────────────────
        # MEZCLAR ZONAS (pedido del usuario, 13-10-2026)
        # ─────────────────────────────────────────────────────────────────────
        # Lo decide quien arma la ruta, junto al tope de espera. Sin el dato se
        # mezclan, como siempre. En falso, un camión que lleva algo a la Región
        # Metropolitana solo reparte en la Región Metropolitana (ver _zona_clase).
        mezclar_zonas = _leer_bool(data.get("mezclar_zonas"), por_defecto=True)

        # ─────────────────────────────────────────────────────────────────────
        # HOLGURA DE LA HORA DE SALIDA (minutos)
        # ─────────────────────────────────────────────────────────────────────
        # La hora de salida que se elige por camión es un compromiso operativo
        # (turnos, carga), no una sugerencia. El modelo la trataba como un piso
        # con 12 HORAS de holgura, y encima el ajuste fino posterior la corría
        # más: alguien ponía 07:00 y podía recibir una ruta que sale mucho
        # después, sin que nada lo explicara. Ahora el margen lo decide quien
        # arma la ruta y el resultado dice cuánto se movió y por qué.
        try:
            max_departure_slack = int(float(data.get("max_departure_slack_minutes", 60)))
        except Exception:
            return jsonify(error="max_departure_slack_minutes debe ser un número"), 400
        max_departure_slack = max(0, min(max_departure_slack, 12 * 60))

        vehicle_departure_times_raw = data.get("vehicle_departure_times") or []
        if not isinstance(vehicle_departure_times_raw, list):
            vehicle_departure_times_raw = []

        departure_time_global_str = data.get("departure_time_global") or data.get("departure_time")

        departure_times_by_truck_raw = {}
        for idx in range(base_num_vehicles):
            dep_str = None
            if idx < len(vehicle_departure_times_raw):
                dep_str = vehicle_departure_times_raw[idx] or None
            if dep_str and truck_ids and idx < len(truck_ids):
                departure_times_by_truck_raw[str(truck_ids[idx])] = dep_str

        reference_candidates = []
        vehicle_departure_minutes_base = [None] * base_num_vehicles

        for idx in range(base_num_vehicles):
            dep_str = None
            if idx < len(vehicle_departure_times_raw):
                dep_str = vehicle_departure_times_raw[idx] or None
            if not dep_str and departure_time_global_str:
                dep_str = departure_time_global_str

            if dep_str:
                try:
                    minutes = _parse_departure_minutes(dep_str)
                except Exception:
                    return jsonify(error=f"Formato inválido en hora de salida para camión {idx}; esperado 'HH:MM'"), 400
                vehicle_departure_minutes_base[idx] = minutes
                reference_candidates.append(minutes)

        # DESPUÉS
        reference_departure_minutes = None
        if reference_candidates:
            # Si hay salidas que cruzan medianoche (ej: 22:00 y 00:00 en el mismo ciclo),
            # min() elegiría 00:00 siendo que 22:00 es la salida más temprana del ciclo real.
            # Se normalizan los tiempos < 12h sumando 24h para resolverlo.
            if max(reference_candidates) - min(reference_candidates) > 12 * 60:
                adjusted = [t + 24 * 60 if t < 12 * 60 else t for t in reference_candidates]
                reference_departure_minutes = min(adjusted) % (24 * 60)
            else:
                reference_departure_minutes = min(reference_candidates)
        if len(vehicle_capacities_base) != base_num_vehicles:
            return jsonify(error="capacidades no coinciden con max_vehicles"), 400
        if len(vehicle_consume_base) != base_num_vehicles:
            return jsonify(error="consumos no coinciden con max_vehicles"), 400
        if len(vehicle_free_base) != base_num_vehicles:
            return jsonify(error="vehicle_free no coincide con max_vehicles"), 400
        if len(vehicle_palets_base) != base_num_vehicles:
            return jsonify(error="palets por vehículo no coincide con max_vehicles"), 400
        # Prioridad de zona de cada camión (24-11-2026, ver _zona_de_prioridad).
        vehicle_prioridad_base, _error_prioridad = _leer_prioridades(data.get("vehicle_zona_prioridad"),
                                                                     base_num_vehicles)
        if _error_prioridad:
            return jsonify(error=_error_prioridad), 400
        hay_prioridades = any(vehicle_prioridad_base)
        zonas_con_prioridad = {p for p in vehicle_prioridad_base if p}
        # Camiones grandes (04-12-2026, ver _leer_grandes): None = sin el dato.
        vehicle_grande_base, _error_grande = _leer_grandes(data.get("vehicle_grande"), base_num_vehicles)
        if _error_grande:
            return jsonify(error=_error_grande), 400

        PALLET_INF = 10**9
        try:
            vehicle_palets_base = [int(p) for p in vehicle_palets_base]
        except Exception:
            return jsonify(error="vehicle_palets debe ser lista de enteros"), 400
        vehicle_palets_base = [(p if p > 0 else PALLET_INF) for p in vehicle_palets_base]

        MODE_FREE = 0
        MODE_W    = 1
        MODE_C    = 2

        # Sólo los modos que esta solicitud necesita: con rutas de un solo grupo
        # el modelo pasa de 3 vehículos virtuales por camión a 1.
        MODES, _grupos_presentes = modos_necesarios(locations, MODE_FREE, MODE_W, MODE_C)
        _nombres_modo = {MODE_FREE: "libre", MODE_W: "Walmart", MODE_C: "Cencosud"}

        # Cada vehículo virtual es un camión en un modo y, sin mezclar zonas,
        # además en una zona: el modelo ya obliga a que cada camión use uno
        # solo, así que con la zona en el vehículo un camión queda en UNA zona
        # sin otra restricción. Mezclando zonas la flota es la de siempre.
        if mezclar_zonas:
            COMBOS = [(m, None) for m in MODES]
        else:
            COMBOS = []
            for _clase in (ZONA_METRO, ZONA_OTRA):
                _de_la_zona = [loc for loc in locations[1:] if _zona_clase(loc.get("zona")) == _clase]
                if _de_la_zona:
                    _modos_zona, _ = modos_necesarios([locations[0]] + _de_la_zona, MODE_FREE, MODE_W, MODE_C)
                    COMBOS.extend((m, _clase) for m in _modos_zona)
            COMBOS = COMBOS or [(MODE_FREE, ZONA_OTRA)]

        diag.info("FLOTA_VIRTUAL",
                  f"Grupos en la ruta: {', '.join(sorted(_grupos_presentes))}. "
                  f"Modos activos: {', '.join(_nombres_modo[m] + (f' ({ZONA_ETIQUETAS[z]})' if z else '') for m, z in COMBOS)} "
                  f"→ {base_num_vehicles * len(COMBOS)} vehículos en el modelo "
                  f"(antes siempre {base_num_vehicles * 3}).")

        vehicle_capacities, vehicle_consume, vehicle_free, vehicle_palets = [], [], [], []
        vehicle_mapping, vehicle_trip_no, vehicle_mode, vehicle_zona = {}, {}, {}, {}
        max_trips_per_vehicle = 1 

        for idx in range(base_num_vehicles):
            for trip in range(max_trips_per_vehicle):
                for mode, zona_v in COMBOS:
                    vehicle_capacities.append(vehicle_capacities_base[idx])
                    vehicle_consume.append(vehicle_consume_base[idx])
                    vehicle_free.append(vehicle_free_base[idx])
                    vehicle_palets.append(vehicle_palets_base[idx])
                    v_idx = len(vehicle_capacities) - 1
                    vehicle_mapping[v_idx] = idx
                    vehicle_trip_no[v_idx] = trip
                    vehicle_mode[v_idx] = mode
                    vehicle_zona[v_idx] = zona_v

        num_vehicles = len(vehicle_capacities)
        max_vehicle_capacity = max(vehicle_capacities)
        depot = 0

        update_job_status(job_id, "construyendo_modelo", "Agrupando ubicaciones y dividiendo demanda de carga...", 25)
        
        all_products = set()
        for loc in locations:
            all_products.update(loc.get("demanda", {}).keys())
        all_products = sorted(all_products)

        extended_locations   = [locations[0]]
        extended_demands     = [0]        
        extended_palets      = [0.0]      
        extended_wait        = [0.0]      
        extended_deadline    = [None]     
        extended_opening     = [None]     
        extended_opening_gap = [0]        
        extended_closing_gap = [0]        
        extended_refrigerate = [False]
        split_mapping        = {}
        # Locales que pueden recibir dos camiones (02-12-2026): {local: bool} y
        # los nodos de cada uno que va en partes ({local: [nodos]}).
        varios_camiones_local = {}
        partes_por_local      = {}
        kg_del_local          = {}   # los kilos de cada local, sin el redondeo de las partes
        # El horario de cada local (apertura, cierre, tolerancias), para su
        # nodo de retiro, que se arma después de todas las entregas.
        ventana_por_local    = {}

        for idx_loc, loc in enumerate(locations[1:], start=1):
            # Un local sólo de retiro no da un nodo de entrega vacío (§4.2).
            solo_retiro = _solo_retiro(loc)
            prod_quantities = {
                p: int(float(loc.get("demanda", {}).get(p, 0)))
                for p in all_products
            }
            total_demand = sum(prod_quantities.values())

            palets_total = float(loc.get("palets_en_suelo", 0) or 0)
            palets_total = max(0.0, palets_total)

            wait_minutes = float(loc.get("wait_minutes", 0) or 0.0)
            wait_minutes = max(0.0, wait_minutes)
            if not solo_retiro and wait_minutes > max_wait_minutes_cap:
                esperas_recortadas.append((_nombre_local(loc, idx_loc), wait_minutes, max_wait_minutes_cap))
                wait_minutes = max_wait_minutes_cap

            opening_gap = loc.get("opening_gap")
            closing_gap = loc.get("closing_gap")
            
            if opening_gap is None or opening_gap == "":
                opening_gap = 0
            else:
                opening_gap = int(opening_gap)
                if opening_gap < 0:
                    opening_gap = 0
            
            if closing_gap is None or closing_gap == "":
                closing_gap = 0
            else:
                closing_gap = int(closing_gap)
                if closing_gap < 0:
                    closing_gap = 0

            open_time_raw = loc.get("open_time")
            opening_minutes_rel = None
            if reference_departure_minutes is not None and open_time_raw:
                try:
                    if "T" in str(open_time_raw):
                        open_dt = datetime.fromisoformat(open_time_raw)
                        open_minutes = open_dt.hour * 60 + open_dt.minute
                    else:
                        open_minutes = _parse_departure_minutes(str(open_time_raw))
                    delta_open = open_minutes - reference_departure_minutes
                    if delta_open < 0:
                        delta_open += 24 * 60
                    opening_minutes_rel = int(delta_open)
                except Exception:
                    opening_minutes_rel = None

            close_time_raw = loc.get("close_time")
            deadline_minutes_rel = None
            if reference_departure_minutes is not None and close_time_raw:
                try:
                    if "T" in str(close_time_raw):
                        close_dt = datetime.fromisoformat(close_time_raw)
                        close_minutes = close_dt.hour * 60 + close_dt.minute
                    else:
                        close_minutes = _parse_departure_minutes(str(close_time_raw))
                    delta = close_minutes - reference_departure_minutes
                    if delta < 0:
                        delta += 24 * 60
                    deadline_minutes_rel = int(delta)
                except Exception:
                    deadline_minutes_rel = None

            if (opening_minutes_rel is not None and deadline_minutes_rel is not None
                    and 0 < deadline_minutes_rel < opening_minutes_rel):
                opening_minutes_rel -= 24 * 60
                _loc_ident_debug = (loc.get("identificador") or "?")
                print(f"🌙 Ventana cross-midnight corregida — {_loc_ident_debug}: "
                      f"apertura={_fmt_hhmm((reference_departure_minutes + opening_minutes_rel) % (24 * 60))} "
                      f"(ya abierta al salir), "
                      f"cierre={_fmt_hhmm((reference_departure_minutes + deadline_minutes_rel) % (24 * 60))}")

            identificador = (loc.get("identificador", "") or "").upper()
            requires_refrigeration = any(
                name in identificador for name in [s.upper() for s in ubicaciones_refrigeradas]
            )

            ventana_por_local[idx_loc] = (opening_minutes_rel, deadline_minutes_rel, opening_gap, closing_gap)
            if solo_retiro:
                continue

            # Puede recibir dos camiones (02-12-2026): en partes. Si no, entero,
            # aunque no quepa (revisar_factibilidad lo dice antes de calcular).
            varios_camiones_local[idx_loc] = _varios_camiones(loc)
            kg_del_local[idx_loc] = total_demand
            partes = (_cuantas_partes(palets_total, total_demand, max_vehicle_capacity)
                      if varios_camiones_local[idx_loc] else 1)

            if partes <= 1:
                extended_locations.append(loc)
                extended_demands.append(int(total_demand))
                extended_palets.append(palets_total)            
                extended_wait.append(wait_minutes)
                extended_deadline.append(deadline_minutes_rel)
                extended_opening.append(opening_minutes_rel)
                extended_opening_gap.append(opening_gap)
                extended_closing_gap.append(closing_gap)
                extended_refrigerate.append(requires_refrigeration)
                split_mapping[len(extended_locations) - 1] = idx_loc
            else:
                # Una parte por palet (o dos mitades), con las cajas enteras.
                cargas = _repartir_en_partes(loc.get("demanda", {}) or {}, loc.get("pesos", {}) or {}, partes)
                nodos_del_local = []
                for carga in cargas:
                    parte = copy.deepcopy(loc)
                    parte["demanda"] = {p: kg for p, kg in carga.items() if kg > 0}
                    extended_locations.append(parte)
                    extended_demands.append(int(round(sum(carga.values()))))
                    extended_palets.append(palets_total / partes)
                    extended_wait.append(wait_minutes)
                    extended_deadline.append(deadline_minutes_rel)
                    extended_opening.append(opening_minutes_rel)
                    extended_opening_gap.append(opening_gap)
                    extended_closing_gap.append(closing_gap)
                    extended_refrigerate.append(requires_refrigeration)
                    split_mapping[len(extended_locations) - 1] = idx_loc
                    nodos_del_local.append(len(extended_locations) - 1)
                partes_por_local[idx_loc] = nodos_del_local

        # ── Nodos de retiro (§4.2 del plan) ─────────────────────────────────
        # Uno por local con `retiro`, DESPUÉS de todas las entregas (así los
        # nodos de entrega quedan con el mismo índice que sin retiros). Usa la
        # fila del local en las matrices (split_mapping), su horario y sus
        # tolerancias; su tiempo en el local son los minutos de carga. No pide
        # kilos ni palets de ENTREGA: lo suyo va en RetiroKg y RetiroPalets.
        primer_retiro = len(extended_locations)
        retiro_kg_nodo, retiro_palets_nodo, retiro_info_nodo = {}, {}, {}
        for idx_loc, loc in enumerate(locations[1:], start=1):
            retiro = _leer_retiro(loc, idx_loc)
            if retiro is None:
                continue
            apertura_r, cierre_r, op_gap_r, cl_gap_r = ventana_por_local[idx_loc]
            nodo_retiro = dict(loc)
            nodo_retiro["demanda"] = {}
            extended_locations.append(nodo_retiro)
            extended_demands.append(0)
            extended_palets.append(0.0)
            extended_wait.append(retiro["minutos"])
            extended_deadline.append(cierre_r)
            extended_opening.append(apertura_r)
            extended_opening_gap.append(op_gap_r)
            extended_closing_gap.append(cl_gap_r)
            extended_refrigerate.append(False)          # un retiro nunca exige frío
            nodo = len(extended_locations) - 1
            split_mapping[nodo] = idx_loc
            retiro_kg_nodo[nodo] = retiro["kg"]
            retiro_palets_nodo[nodo] = retiro["palets"]
            retiro_info_nodo[nodo] = retiro

        num_nodes = len(extended_locations)
        local_de_la_parte = {n: local for local, nodos in partes_por_local.items() for n in nodos}
        es_retiro = [i >= primer_retiro for i in range(num_nodes)]
        retiro_kg = [retiro_kg_nodo.get(i, 0.0) for i in range(num_nodes)]
        retiro_palets = [retiro_palets_nodo.get(i, 0.0) for i in range(num_nodes)]
        nodos_entrega = [i for i in range(1, num_nodes) if not es_retiro[i]]
        nodos_retiro = [i for i in range(1, num_nodes) if es_retiro[i]]
        node_group = [GRUPO_RETIRO if es_retiro[i] else _group(loc.get("identificador", ""))
                      for i, loc in enumerate(extended_locations)]
        node_zona_clase = [_zona_clase(loc.get("zona")) for loc in extended_locations]
        node_zona_prioridad = [_zona_de_prioridad(loc.get("zona")) for loc in extended_locations]
        # Sólo camiones chicos (07-12-2026): la entrega, sus partes y su retiro
        # (copias del local). Sin `vehicle_grande` no se aplica.
        node_solo_chicos = [i > 0 and vehicle_grande_base is not None
                            and _leer_bool(loc.get("solo_camiones_chicos"), por_defecto=False)
                            for i, loc in enumerate(extended_locations)]
        hay_solo_chicos = any(node_solo_chicos)
        # Locales cuya descarga dura más que su horario: se atienden si el camión
        # llega antes de que abran (el tope de llegada pasa a ser la apertura).
        antes_de_abrir = [False] + [
            _descarga_mas_larga_que_ventana(extended_opening[i], extended_deadline[i],
                                            extended_closing_gap[i], extended_wait[i])
            for i in range(1, num_nodes)
        ]

        # -------------------------------------------------------------------------
        # FUNCIÓN DE PARES DE BODEGA COMPARTIDA (POR ID)
        # -------------------------------------------------------------------------
        def is_shared_warehouse_pair(from_node, to_node):
            if from_node == depot or to_node == depot:
                return False
            # Un retiro tiene su propia carga y es su propia parada (D6).
            if es_retiro[from_node] or es_retiro[to_node]:
                return False

            # Dos partes del mismo local (uno que puede recibir dos camiones,
            # 02-12-2026): una sola parada y una sola descarga.
            if split_mapping.get(from_node) is not None and split_mapping.get(from_node) == split_mapping.get(to_node):
                return True

            # Extraemos los IDs de manera segura y los convertimos a string 
            # para evitar problemas si vienen como integer (ej. 6 vs "6")
            loc_from = extended_locations[from_node]
            id_from = str(loc_from.get("id") or loc_from.get("location_id") or "")
            
            loc_to = extended_locations[to_node]
            id_to = str(loc_to.get("id") or loc_to.get("location_id") or "")
            
            # Par 1: Jumbo Costanera + Dark Store (IDs 6 y 232)
            if (id_from == "6" and id_to == "232") or (id_from == "232" and id_to == "6"):
                return True
                
            # Par 2: Jumbo 1 Norte + Dark Store (IDs 115 y 116)
            if (id_from == "115" and id_to == "116") or (id_from == "116" and id_to == "115"):
                return True
                
            return False

        def extend_matrix(base_matrix):
            new_matrix = [[0] * num_nodes for _ in range(num_nodes)]
            for i in range(num_nodes):
                for j in range(num_nodes):
                    orig_i = 0 if i == 0 else split_mapping.get(i, i)
                    orig_j = 0 if j == 0 else split_mapping.get(j, j)
                    new_matrix[i][j] = base_matrix[orig_i][orig_j]
            return new_matrix

        extended_distance_matrix = extend_matrix(distance_matrix)
        extended_time_matrix = extend_matrix(time_matrix) if time_matrix else None
        if extended_time_matrix is None:
            return jsonify(error="Se requiere 'time_matrix' para limitar tiempos."), 400

        if multiplicador_tiempo != 1.0:
            extended_time_matrix = [
                [cell * multiplicador_tiempo for cell in row]
                for row in extended_time_matrix
            ]

        # ─────────────────────────────────────────────────────────────────
        # REVISIONES DE FACTIBILIDAD (antes de gastar minutos de solver)
        # ─────────────────────────────────────────────────────────────────
        # Todas estas condiciones hacen imposible la ruta y se detectan con
        # aritmética. Antes se descubrían igual, pero después de esperar el
        # tiempo de cálculo completo y con el mensaje "No se pudo encontrar
        # solución", que no dice qué cambiar.
        vehicle_start_offsets_base = []
        for _i in range(base_num_vehicles):
            _dep = vehicle_departure_minutes_base[_i]
            if _dep is None or reference_departure_minutes is None:
                vehicle_start_offsets_base.append(0)
            else:
                _off = _dep - reference_departure_minutes
                if _off < 0:
                    _off += 24 * 60
                elif _off > 12 * 60:
                    _off -= 24 * 60
                vehicle_start_offsets_base.append(max(0, _off))

        ctx = {
            "extended_locations": extended_locations,
            "extended_demands": extended_demands,
            "extended_palets": extended_palets,
            "extended_wait": extended_wait,
            "extended_opening": extended_opening,
            "extended_deadline": extended_deadline,
            "extended_opening_gap": extended_opening_gap,
            "extended_closing_gap": extended_closing_gap,
            "extended_refrigerate": extended_refrigerate,
            "extended_time_matrix": extended_time_matrix,
            "split_mapping": split_mapping,
            # Locales que pueden recibir dos camiones y sus partes (02-12-2026).
            "varios_camiones_local": varios_camiones_local,
            "partes_por_local": partes_por_local,
            "kg_del_local": kg_del_local,
            "es_retiro": es_retiro,
            "retiro_kg": retiro_kg,
            "retiro_palets": retiro_palets,
            "node_group": node_group,
            # None si se pueden mezclar zonas: las revisiones lo usan para saberlo.
            "node_zona_clase": (None if mezclar_zonas else node_zona_clase),
            # Prioridad de zona por camión (None = sin) y la zona de cada nodo para ella.
            "vehicle_prioridad_base": vehicle_prioridad_base,
            "node_zona_prioridad": node_zona_prioridad,
            "vehicle_grande_base": vehicle_grande_base,
            "node_solo_chicos": node_solo_chicos,
            "antes_de_abrir": antes_de_abrir,
            "num_nodes": num_nodes,
            "base_num_vehicles": base_num_vehicles,
            "vehicle_capacities_base": vehicle_capacities_base,
            "vehicle_palets_base": vehicle_palets_base,
            "vehicle_free_base": vehicle_free_base,
            "vehicle_start_offsets_base": vehicle_start_offsets_base,
            "reference_departure_minutes": reference_departure_minutes,
            "maximo_de_paradas": maximo_de_paradas,
            "PALLET_INF": PALLET_INF,
            "HORIZON": HORIZON,
        }

        diag.info("CARGA",
                  f"Carga total {_num(sum(extended_demands[1:]))} kg de "
                  f"{_num(sum(vehicle_capacities_base))} kg disponibles "
                  f"({len(nodos_entrega)} paradas"
                  + (f" y {len(nodos_retiro)} retiro(s) por {_num_justo(sum(retiro_kg))} kg"
                     if nodos_retiro else "") + ").")

        if esperas_recortadas:
            for nombre, original, tope in esperas_recortadas[:10]:
                diag.aviso("ESPERA_RECORTADA",
                           f"{nombre}: espera estimada {int(original)} min, recortada al tope de {int(tope)} min.")
        if not limitar_espera:
            diag.info("ESPERA_SIN_TOPE", "Sin tope de espera: se usa la espera real estimada de cada local.")
        if not mezclar_zonas:
            _n_metro = sum(1 for z in node_zona_clase[1:] if z == ZONA_METRO)
            diag.info("ZONAS_SEPARADAS",
                      f"No se mezclan zonas: {_n_metro} parada(s) de la Región Metropolitana y "
                      f"{num_nodes - 1 - _n_metro} de otras zonas van en camiones distintos.")

        if hay_prioridades:
            diag.info("PRIORIDAD_DE_ZONA",
                      _resumen_de_prioridades(vehicle_prioridad_base) +
                      " Un camión con prioridad solo reparte en su zona; los demás pueden ayudar ahí si hace falta.")
        if hay_solo_chicos:
            _solo_chicos = sorted({_nombre_local(extended_locations[i], split_mapping.get(i, i))
                                   for i in range(1, num_nodes) if node_solo_chicos[i]})
            diag.info("CAMIONES_CHICOS",
                      f"{_cuantos_camiones(sum(1 for g in vehicle_grande_base if not g))} chico(s) de "
                      f"{base_num_vehicles}. Sólo aceptan camiones chicos: {', '.join(_solo_chicos[:10])}.")

        problemas = revisar_factibilidad(ctx, diag)
        ventanas_duras, ventanas_avisos = revisar_ventanas(ctx, diag)
        for aviso in ventanas_avisos[:10]:
            diag.aviso("MARGEN_JUSTO", aviso)

        if ventanas_duras:
            for _i, _nombre, _cod, _msg in ventanas_duras:
                diag.error(_cod, _msg)
            problemas.append(ErrorOptimizacion(
                "VENTANAS_IMPOSIBLES",
                (f"{len(ventanas_duras)} "
                 f"{'local tiene un horario imposible' if len(ventanas_duras) == 1 else 'locales tienen horarios imposibles'} "
                 f"de cumplir."),
                detalle=[m for _, _, _, m in ventanas_duras],
                sugerencias=[
                    "Corrige el horario del local en Ubicaciones, o adelanta la hora de salida del camión.",
                    "Si hoy atiende en horario especial, marca el local como festivo.",
                    "O saca esos locales de esta ruta.",
                ],
                datos={"locales": [n for _, n, _, _ in ventanas_duras]},
            ))

        if problemas:
            principal = problemas[0]
            for extra in problemas[1:]:
                principal.detalle.append("")
                principal.detalle.append(f"Además — {extra.mensaje}")
                principal.detalle.extend(extra.detalle)
                principal.sugerencias.extend(extra.sugerencias)
            principal.datos["problemas"] = [p.codigo for p in problemas]
            raise principal

        diag.info("FACTIBILIDAD_OK", "Las restricciones básicas se pueden cumplir; se arma el modelo.")

        # ------------------------------- OR-Tools ---------------------------------
        update_job_status(job_id, "construyendo_modelo", "Aplicando restricciones de tiempo y reglas de exclusividad...", 40)
        
        # ─────────────────────────────────────────────────────────────────
        # CONSTRUCCIÓN DEL MODELO
        # ─────────────────────────────────────────────────────────────────
        # Está en una función para poder volver a armarlo RELAJANDO una
        # restricción a la vez cuando no hay solución: comparar qué versión sí
        # es factible es lo que permite decir *cuál* restricción bloquea la ruta
        # en vez de un "no se pudo encontrar solución".
        #
        #   relajar: conjunto de restricciones a desactivar. Valores posibles:
        #     "ventanas" · "horizonte" · "paradas" · "palets" · "capacidad"
        #     "refrigeracion" · "grupos" · "espera" · "orden_cencosud" (sólo el
        #     orden de Punto Azul / La Vega antes del CD; "grupos" también lo suelta)
        #     · "zonas" · "prioridad_zona" · "camion_chico" · "dos_camiones"
        #   permitir_descartes: agrega disyunciones para que el solver pueda
        #     DEJAR FUERA locales (con penalización). Sirve para identificar
        #     exactamente qué locales son los imposibles.
        def construir_modelo(relajar=frozenset(), permitir_descartes=False, silencioso=False):
            _p = (lambda *a, **k: None) if silencioso else print
            manager = pywrapcp.RoutingIndexManager(num_nodes, num_vehicles, depot)
            routing = pywrapcp.RoutingModel(manager)

            if "refrigeracion" not in relajar:
                for node_index in range(1, num_nodes):
                    if extended_refrigerate[node_index]:
                        node_idx = manager.NodeToIndex(node_index)
                        for vehicle_id in range(num_vehicles):
                            if not vehicle_free[vehicle_id]:
                                routing.VehicleVar(node_idx).RemoveValue(vehicle_id)

            prioridad_pa_tag = "PUNTO AZUL"
            prioridad_lv_tag = "LA VEGA"
            prioridad_tottus_tag = "TOTTUS CD"
            prioridad_unimarc_tag = "UNIMARC CD"

            is_pa_node, is_lv_node, is_tottus_node, is_unimarc_node, is_nicolas_palma_node = [], [], [], [], []
            for _i_loc, loc in enumerate(extended_locations):
                ident = (loc.get("identificador", "") or "").upper()
                # Las prioridades de primera parada son de las ENTREGAS: un
                # retiro en Punto Azul no las activa ni las paga (D5).
                ident_prio = "" if es_retiro[_i_loc] else ident
                is_pa_node.append(prioridad_pa_tag in ident_prio)
                is_lv_node.append(prioridad_lv_tag in ident_prio)
                is_tottus_node.append(prioridad_tottus_tag in ident_prio)
                is_unimarc_node.append(prioridad_unimarc_tag in ident_prio)
                # La segunda ventana es del local: también vale para su retiro.
                is_nicolas_palma_node.append(
                    "NICOLAS PALMA" in ident or "NICOLÁS PALMA" in ident
                )
            # Punto Azul y La Vega: pueden ir con Cencosud CD, antes que el CD.
            acompana_a_cencosud = [
                node_group[i] == "OTHER" and _acompana_a_cencosud(loc.get("identificador", ""))
                for i, loc in enumerate(extended_locations)
            ]

            MODE_FREE, MODE_W, MODE_C = 0, 1, 2
            if "grupos" not in relajar:
                for node_index in range(1, num_nodes):
                    g = node_group[node_index]
                    if g == GRUPO_RETIRO:
                        continue  # neutro: entra en cualquier modo (D5)
                    node_idx = manager.NodeToIndex(node_index)
                    if g == "WALMART":
                        allowed = {MODE_W}
                    elif g == "CENCOSUD":
                        allowed = {MODE_C}
                    else:
                        if acompana_a_cencosud[node_index]:
                            allowed = {MODE_FREE, MODE_C}
                        else:
                            allowed = {MODE_FREE}
                    for v in range(num_vehicles):
                        if vehicle_mode[v] not in allowed:
                            routing.VehicleVar(node_idx).RemoveValue(v)

            # ── No mezclar zonas: cada local solo en los vehículos de su zona ──
            # (un vehículo con zona None es de la flota de siempre: acepta todo)
            if not mezclar_zonas and "zonas" not in relajar:
                for node_index in range(1, num_nodes):
                    node_idx = manager.NodeToIndex(node_index)
                    for v in range(num_vehicles):
                        if vehicle_zona[v] is not None and vehicle_zona[v] != node_zona_clase[node_index]:
                            routing.VehicleVar(node_idx).RemoveValue(v)

            # ── Prioridad de zona: un camión con prioridad solo reparte en su
            #    zona (24-11-2026). También sus retiros. ──
            if hay_prioridades and "prioridad_zona" not in relajar:
                for node_index in range(1, num_nodes):
                    node_idx = manager.NodeToIndex(node_index)
                    for v in range(num_vehicles):
                        prioridad = vehicle_prioridad_base[vehicle_mapping[v]]
                        if prioridad is not None and prioridad != node_zona_prioridad[node_index]:
                            routing.VehicleVar(node_idx).RemoveValue(v)

            # ── Sólo camiones chicos (07-12-2026): un local que no acepta
            #    camiones grandes (sus partes y su retiro) no va en uno grande. ──
            if hay_solo_chicos and "camion_chico" not in relajar:
                for node_index in range(1, num_nodes):
                    if not node_solo_chicos[node_index]:
                        continue
                    node_idx = manager.NodeToIndex(node_index)
                    for v in range(num_vehicles):
                        if vehicle_grande_base[vehicle_mapping[v]]:
                            routing.VehicleVar(node_idx).RemoveValue(v)

            solver = routing.solver()

            # ── Un local que puede recibir dos camiones (02-12-2026): cada
            #    parte va en el camión de la primera o en el de la última, así
            #    que a lo más dos camiones (MAXIMO_CAMIONES_POR_LOCAL). Dos
            #    vehículos virtuales distintos son dos camiones: uno solo
            #    puede tener un modo activo por viaje. ──
            if "dos_camiones" not in relajar:
                for _nodos in partes_por_local.values():
                    if len(_nodos) < 3:
                        continue
                    _primera = routing.VehicleVar(manager.NodeToIndex(_nodos[0]))
                    _ultima = routing.VehicleVar(manager.NodeToIndex(_nodos[-1]))
                    for _n in _nodos[1:-1]:
                        _v = routing.VehicleVar(manager.NodeToIndex(_n))
                        solver.Add(solver.IsEqualVar(_v, _primera) + solver.IsEqualVar(_v, _ultima) >= 1)

            # ── Un camión físico solo puede activar UN modo virtual por trip ──
            for base in range(base_num_vehicles):
                for trip in range(max_trips_per_vehicle):
                    trip_vs = [
                        v for v in range(num_vehicles)
                        if vehicle_mapping[v] == base and vehicle_trip_no[v] == trip
                    ]
                    n = len(trip_vs)
                    if n > 1:
                        # is_empty[v] = 1 si el vehículo virtual no tiene ruta (next_start == end)
                        is_empty_list = [
                            solver.IsEqualCstVar(
                                routing.NextVar(routing.Start(v)), routing.End(v)
                            )
                            for v in trip_vs
                        ]
                        # "a lo sumo 1 activo" ≡ "al menos N-1 vacíos"
                        solver.Add(solver.Sum(is_empty_list) >= n - 1)



            # ── Punto Azul y La Vega van ANTES que Cencosud CD ──
            # En un viaje de Cencosud solo hay Cencosud CD (y sus partes, si se
            # dividió) y Punto Azul / La Vega. Sin ningún arco de un Cencosud CD
            # a uno de ellos, ninguno puede quedar después de un Cencosud: el
            # primero que lo hiciera tendría a un Cencosud justo antes. Es regla
            # dura (antes La Vega después del CD solo costaba una multa, y
            # `enforce_lv_first_hard`, que nadie mandaba, exigía que La Vega
            # fuera la PRIMERA parada de todo vehículo de Cencosud).
            # Se suelta sola con "orden_cencosud" (17-12-2026): así el
            # diagnóstico puede decir que es ESTA regla la que bloquea.
            if "grupos" not in relajar and "orden_cencosud" not in relajar:
                acompanantes_idx = [manager.NodeToIndex(i) for i in range(1, num_nodes)
                                    if acompana_a_cencosud[i]]
                for c in range(1, num_nodes):
                    if node_group[c] != "CENCOSUD":
                        continue
                    siguiente = routing.NextVar(manager.NodeToIndex(c))
                    for x_idx in acompanantes_idx:
                        siguiente.RemoveValue(x_idx)

            any_pa_exists = any(is_pa_node[1:])
            any_lv_exists = any(is_lv_node[1:])
            any_tier3_exists = any(
                (is_tottus_node[i] or is_unimarc_node[i]) for i in range(1, len(is_tottus_node))
            )

            def is_tier3(i):
                return is_tottus_node[i] or is_unimarc_node[i]

            HIGH_PENALTY = 100_000
            START_PENALTY_OTHER_WITH_PA = 90_000
            START_PENALTY_TIER3_WITH_PA = 60_000
            START_PENALTY_LV_WITH_PA    = 35_000
            START_PENALTY_OTHER_WITH_LV = 60_000
            START_PENALTY_TIER3_WITH_LV = 25_000
            START_PENALTY_OTHER_WITH_TIER3 = 45_000
            PA_LATE_ENTRY_PENALTY       = 100_000
            LV_LATE_ENTRY_PENALTY       = 70_000
            TIER3_LATE_ENTRY_PENALTY    = 45_000
            PA_AFTER_TIER3_EXTRA_PENALTY = 70_000
            LV_AFTER_TIER3_EXTRA_PENALTY = 40_000

            for v in range(num_vehicles):
                def make_vehicle_callback(v_idx):
                    # Sin prioridad propia, en una zona que tiene camión con prioridad paga la multa.
                    paga_zona_ajena = bool(zonas_con_prioridad) and vehicle_prioridad_base[vehicle_mapping[v_idx]] is None

                    def distance(from_index, to_index, rate=vehicle_consume[v_idx]):
                        from_node = manager.IndexToNode(from_index)
                        to_node   = manager.IndexToNode(to_index)
                        base_dist = extended_distance_matrix[from_node][to_node]
                        base = max(0, int(round((base_dist / max(rate, 1e-9)) * 1000)))

                        if paga_zona_ajena and to_node != depot and node_zona_prioridad[to_node] in zonas_con_prioridad:
                            base += PRIORIDAD_ZONA_PENALTY

                        if node_group[to_node] == "OTHER":
                            if to_node != depot and from_node == depot:
                                if any_pa_exists:
                                    if is_pa_node[to_node]:
                                        pass
                                    elif is_lv_node[to_node]:
                                        base += START_PENALTY_LV_WITH_PA
                                    elif is_tier3(to_node):
                                        base += START_PENALTY_TIER3_WITH_PA
                                    else:
                                        base += START_PENALTY_OTHER_WITH_PA
                                elif any_lv_exists:
                                    if is_lv_node[to_node]:
                                        pass
                                    elif is_tier3(to_node):
                                        base += START_PENALTY_TIER3_WITH_LV
                                    else:
                                        base += START_PENALTY_OTHER_WITH_LV
                                elif any_tier3_exists:
                                    if not is_tier3(to_node):
                                        base += START_PENALTY_OTHER_WITH_TIER3
                            if from_node != depot and to_node != depot:
                                if is_pa_node[to_node] and not is_pa_node[from_node]:
                                    base += PA_LATE_ENTRY_PENALTY
                                if is_lv_node[to_node] and (
                                    not is_lv_node[from_node]
                                    and not is_pa_node[from_node]
                                    and not is_tier3(from_node)
                                ):
                                    base += LV_LATE_ENTRY_PENALTY
                                if is_tier3(to_node) and (
                                    not is_pa_node[from_node]
                                    and not is_lv_node[from_node]
                                    and not is_tier3(from_node)
                                ):
                                    base += TIER3_LATE_ENTRY_PENALTY
                                if is_tier3(from_node) and is_pa_node[to_node]:
                                    base += PA_AFTER_TIER3_EXTRA_PENALTY
                                if is_tier3(from_node) and is_lv_node[to_node]:
                                    base += LV_AFTER_TIER3_EXTRA_PENALTY

                        if from_node != depot and to_node != depot:
                            g_from, g_to = node_group[from_node], node_group[to_node]
                            # Punto Azul / La Vega → Cencosud CD no es mezclar
                            # grupos: es el orden permitido. Al revés el arco ni
                            # existe (ver «van ANTES que Cencosud CD»).
                            antes_de_cencosud = acompana_a_cencosud[from_node] and g_to == "CENCOSUD"
                            # Un retiro es neutro: pasar de Walmart o Cencosud
                            # a un retiro no es mezclar grupos (D5).
                            con_retiro = GRUPO_RETIRO in (g_from, g_to)

                            if not antes_de_cencosud and not con_retiro:
                                if g_from != g_to and ("WALMART" in (g_from, g_to) or "CENCOSUD" in (g_from, g_to)):
                                    base += HIGH_PENALTY

                        return base
                    return distance
                callback_idx = routing.RegisterTransitCallback(make_vehicle_callback(v))
                routing.SetArcCostEvaluatorOfVehicle(callback_idx, v)

            def demand_callback(from_index):
                node = manager.IndexToNode(from_index)
                return int(extended_demands[node])
            demand_callback_index = routing.RegisterUnaryTransitCallback(demand_callback)
            capacidades_eff = ([10**9] * num_vehicles) if "capacidad" in relajar else vehicle_capacities
            routing.AddDimensionWithVehicleCapacity(
                demand_callback_index, 0, capacidades_eff, True, "Capacity"
            )

            PALET_SCALE = 100
            vehicle_palets_scaled = [int(round(p * PALET_SCALE)) if p < PALLET_INF else PALLET_INF
                                     for p in vehicle_palets]
            extended_palets_scaled = [int(round(p * PALET_SCALE)) for p in extended_palets]

            def palet_demand_callback(from_index):
                node = manager.IndexToNode(from_index)
                return extended_palets_scaled[node]
            palet_cb_idx = routing.RegisterUnaryTransitCallback(palet_demand_callback)
            palets_eff = ([PALLET_INF] * num_vehicles) if "palets" in relajar else vehicle_palets_scaled
            routing.AddDimensionWithVehicleCapacity(
                palet_cb_idx, 0, palets_eff, True, "Palets"
            )

            start_indices = set(routing.Start(v) for v in range(num_vehicles))

            # -------------------------------------------------------------------------
            # CALLBACK DE TIEMPO (Ahora el servicio se gestiona en el SlackVar)
            # -------------------------------------------------------------------------
            def time_callback(from_index, to_index):
                from_node = manager.IndexToNode(from_index)
                to_node   = manager.IndexToNode(to_index)
                travel = int(round(extended_time_matrix[from_node][to_node]))
                service = 0
                if from_node == depot and from_index not in start_indices:
                    service += reload_service_time 
                # El tiempo de espera se maneja ahora dinámicamente con SlackVar
                return travel + service

            time_cb = routing.RegisterTransitCallback(time_callback)

            # -------------------------------------------------------------------------
            # DIMENSIÓN DE TIEMPO CON SLACK DINÁMICO
            # -------------------------------------------------------------------------
            _max_opening_rel = max((int(v) for v in extended_opening[1:] if v is not None), default=0)
            max_wait_val = max((int(round(w)) for w in extended_wait[1:]), default=0)

            slack_tiempo_espera = max(_max_opening_rel + 120, 120) + max_wait_val
            _p(f"⏳ Slack de espera habilitado: {slack_tiempo_espera} min")

            routing.AddDimension(time_cb, slack_tiempo_espera, 10**7, False, "Time")
            time_dimension = routing.GetDimensionOrDie("Time")

            for node in range(1, num_nodes):
                idx = manager.NodeToIndex(node)
                w_here = 0 if "espera" in relajar else int(round(extended_wait[node]))
                if w_here > 0:
                    pair_prev_indices = []
                    for prev_node in range(1, num_nodes):
                        if is_shared_warehouse_pair(prev_node, node):
                            pair_prev_indices.append(manager.NodeToIndex(prev_node))

                    if pair_prev_indices:
                        is_preceded_expr = solver.Sum([
                            solver.IsEqualCstVar(routing.NextVar(p_idx), idx) 
                            for p_idx in pair_prev_indices
                        ])
                        is_active = routing.ActiveVar(idx)
                        solver.Add(time_dimension.SlackVar(idx) >= w_here * (is_active - is_preceded_expr))
                    else:
                        solver.Add(time_dimension.SlackVar(idx) >= w_here * routing.ActiveVar(idx))

            vehicle_start_offsets = {}
            if reference_departure_minutes is not None:
                for v in range(num_vehicles):
                    base_idx = vehicle_mapping[v]
                    dep_abs  = vehicle_departure_minutes_base[base_idx]
                    if dep_abs is None:
                        offset = 0
                    else:
                        offset = dep_abs - reference_departure_minutes
                        if offset < 0:
                            offset += 24 * 60
                        elif offset > 12 * 60:
                            offset -= 24 * 60
                            _p(f"🌙 Offset cross-midnight corregido para vehículo base {base_idx}: "
                                  f"{offset + 24*60} min → {offset} min "
                                  f"({_fmt_hhmm(dep_abs)} salió antes que referencia {_fmt_hhmm(reference_departure_minutes)})")
                    start_idx = routing.Start(v)
                    effective_start = max(0, offset)

                    time_dimension.CumulVar(start_idx).SetRange(
                        effective_start,
                        effective_start + max_departure_slack
                    )
                    vehicle_start_offsets[v] = offset 
            else:
                for v in range(num_vehicles):
                    start_idx = routing.Start(v)
                    time_dimension.CumulVar(start_idx).SetRange(0, 0)
                    vehicle_start_offsets[v] = 0

            NP_SV_OPEN_ABS  = 20 * 60        
            NP_SV_CLOSE_ABS = 23 * 60 + 59   

            if reference_departure_minutes is not None and "ventanas" not in relajar:
                for node in range(1, num_nodes):
                    idx       = manager.NodeToIndex(node)
                    wait_here = int(round(extended_wait[node]))
                    loc_id    = extended_locations[node].get('id', node)
                    loc_name  = extended_locations[node].get('identificador', 'unknown')

                    use_double_window = is_nicolas_palma_node[node] and es_dia_segunda_ventana_np

                    if use_double_window:
                        arrival_var = time_dimension.CumulVar(idx)

                        sv_open_rel  = NP_SV_OPEN_ABS  - reference_departure_minutes
                        sv_close_rel = NP_SV_CLOSE_ABS - reference_departure_minutes
                        if sv_open_rel  < -12 * 60: sv_open_rel  += 24 * 60
                        if sv_close_rel < -12 * 60: sv_close_rel += 24 * 60

                        w1_ub        = None   
                        w1_open_real = None   

                        if extended_deadline[node] is not None:
                            cl_gap = max(0, int(extended_closing_gap[node] or 0))
                            _w1_raw = int(extended_deadline[node]) - cl_gap - wait_here
                            w1_ub  = max(0, _w1_raw if _w1_raw >= 0 else int(extended_deadline[node]) - cl_gap)  # arrival deadline

                        if extended_opening[node] is not None:
                            w1_open_real = int(extended_opening[node])

                        if w1_ub is not None:
                            overall_ub = max(w1_ub, sv_close_rel)
                            arrival_var.SetRange(0, overall_ub)

                            if w1_ub < sv_open_rel:
                                solver.Add(
                                    solver.Max(w1_ub - arrival_var, arrival_var - sv_open_rel) >= 0
                                )

                            if w1_open_real is not None:
                                sv_earliest = max(0, sv_open_rel - wait_here)
                                solver.Add(
                                    solver.Max(
                                        arrival_var + wait_here - w1_open_real,
                                        arrival_var - sv_earliest
                                    ) >= 0
                                )

                            v1_open_str  = (_fmt_hhmm((reference_departure_minutes + w1_open_real) % (24 * 60))
                                            if w1_open_real is not None else "sin apertura")
                            v1_close_str = _fmt_hhmm((reference_departure_minutes + w1_ub) % (24 * 60))

                        else:
                            arrival_var.SetRange(0, sv_close_rel)
                            v1_open_str  = "—"
                            v1_close_str = "sin cierre"

                        sv_open_clock  = _fmt_hhmm((reference_departure_minutes + sv_open_rel)  % (24 * 60))
                        sv_close_clock = _fmt_hhmm((reference_departure_minutes + sv_close_rel) % (24 * 60))
                        dia_str        = _DIA_NOMBRES[_dia_semana] if _dia_semana < 7 else "?"

                        _p(f"🌙 DOBLE VENTANA ({dia_str}) — {loc_name} (ID {loc_id}):")
                        _p(f"   Ventana 1 (JSON):   {v1_open_str} → {v1_close_str}")
                        _p(f"   Ventana 2 (fija):   {sv_open_clock} → {sv_close_clock}")

                    else:
                        if antes_de_abrir[node]:
                            # La descarga dura más que el horario: el camión tiene que
                            # llegar antes de que abra (la restricción 1 de abajo dice
                            # desde cuándo). La descarga empieza al abrir y termina
                            # después del cierre, por eso no rige «cierre − descarga».
                            apertura_rel = int(extended_opening[node])
                            time_dimension.CumulVar(idx).SetRange(0, max(0, apertura_rel))
                            _p(f"🚪 {loc_name} (ID {loc_id}): la descarga ({wait_here} min) dura más que "
                               f"su horario → llegada ≤ apertura "
                               f"{_fmt_hhmm((reference_departure_minutes + apertura_rel) % (24 * 60))}")
                        elif extended_deadline[node] is not None:
                            cl_gap = int(extended_closing_gap[node]) if extended_closing_gap[node] is not None else 0
                            if cl_gap < 0:
                                cl_gap = 0

                            # El camión debe COMPLETAR el servicio antes de close_eff.
                            # deadline_llegada = close_clock - closing_gap - service_time
                            close_eff_rel = int(extended_deadline[node]) - cl_gap
                            eff_deadline  = close_eff_rel - wait_here
                            close_eff_display = _fmt_hhmm((reference_departure_minutes + close_eff_rel) % (24 * 60))

                            if eff_deadline > 0:
                                # Caso normal: hay margen para llegar y hacer el servicio.
                                time_dimension.CumulVar(idx).SetRange(0, eff_deadline)
                                deadline_clock = _fmt_hhmm((reference_departure_minutes + eff_deadline) % (24 * 60))
                                _p(f"📅 {loc_name} (ID {loc_id}): llegada ≤ {deadline_clock} "
                                      f"(cierre_eff={close_eff_display}, gap={cl_gap} min, servicio={wait_here} min)")
                            else:
                                # El tiempo de servicio es mayor que la ventana disponible.
                                # No se aplica upper bound de llegada para evitar infactibilidad;
                                # la restricción de salida (departure >= opening + wait) del bloque
                                # siguiente se encarga de mantener la coherencia temporal.
                                _p(f"⚠️  {loc_name} (ID {loc_id}): servicio ({wait_here} min) ≥ "
                                      f"ventana hasta cierre_eff={close_eff_display} ({close_eff_rel} min) "
                                      f"— omitiendo upper bound de llegada")

                        if extended_opening[node] is not None:
                            opening_real = int(extended_opening[node])
                            arrival_var  = time_dimension.CumulVar(idx)

                            op_gap = int(extended_opening_gap[node]) if extended_opening_gap[node] is not None else 0

                            # ── Restricción 1: llegada mínima ─────────────────────────────────
                            # El camión no puede llegar antes de (apertura - opening_gap).
                            # El opening_gap define desde cuándo puede estar en el muelle/cola.
                            # Si opening - op_gap <= 0 (ventana comienza antes de la referencia),
                            # no se aplica límite inferior (el camión puede llegar en cualquier momento).
                            earliest_arrival_rel = opening_real - op_gap
                            if earliest_arrival_rel > 0:
                                solver.Add(
                                    arrival_var >= earliest_arrival_rel * routing.ActiveVar(idx)
                                )

                            # ── Restricción 2: salida mínima ──────────────────────────────────
                            # El camión debe SALIR después de (apertura + servicio).
                            # Si llega antes de que abra, espera idle y el servicio empieza
                            # en la apertura. departure = arrival + SlackVar >= opening + wait.
                            solver.Add(
                                arrival_var + time_dimension.SlackVar(idx) >=
                                (opening_real + wait_here) * routing.ActiveVar(idx)
                            )

                            opening_clock          = _fmt_hhmm((reference_departure_minutes + opening_real) % (24 * 60))
                            earliest_arrival_clock = _fmt_hhmm((reference_departure_minutes + opening_real - op_gap) % (24 * 60))
                            earliest_departure_clock = _fmt_hhmm((reference_departure_minutes + opening_real + wait_here) % (24 * 60))

                            _p(f"📍 {loc_name} (ID {loc_id}):")
                            _p(f"   ✓ Llegada mínima: {earliest_arrival_clock} (gap={op_gap} min, {'aplicada' if earliest_arrival_rel > 0 else 'sin restricción'})")
                            _p(f"   ✓ Apertura real:  {opening_clock}")
                            _p(f"   ✓ Salida mínima:  {earliest_departure_clock} (apertura + {wait_here} min servicio)")

            def drive_callback(from_index, to_index):
                from_node = manager.IndexToNode(from_index)
                to_node   = manager.IndexToNode(to_index)
                return int(round(extended_time_matrix[from_node][to_node]))

            drive_cb = routing.RegisterTransitCallback(drive_callback)
            horizonte_eff = 10**6 if "horizonte" in relajar else HORIZON
            routing.AddDimension(drive_cb, 0, horizonte_eff, True, "Drive")
            drive_dimension = routing.GetDimensionOrDie("Drive")

            for v in range(num_vehicles):
                drive_dimension.CumulVar(routing.End(v)).SetMax(horizonte_eff)

            for base in range(base_num_vehicles):
                end_cumuls = [
                    drive_dimension.CumulVar(routing.End(v))
                    for v in range(num_vehicles) if vehicle_mapping[v] == base
                ]
                solver.Add(solver.Sum(end_cumuls) <= horizonte_eff)

            # -------------------------------------------------------------------------
            # CALLBACK DE PARADAS (Omite el límite para nodos emparejados)
            # -------------------------------------------------------------------------
            def stop_callback(from_index, to_index):
                from_node = manager.IndexToNode(from_index)
                to_node = manager.IndexToNode(to_index)
                if to_node == depot: 
                    return 0
                if is_shared_warehouse_pair(from_node, to_node):
                    return 0  
                return 1

            stop_cb = routing.RegisterTransitCallback(stop_callback)
            paradas_eff = 10**5 if "paradas" in relajar else maximo_de_paradas
            routing.AddDimension(stop_cb, 0, paradas_eff, True, "Stops")
            stops_dimension = routing.GetDimensionOrDie("Stops")
            for v in range(num_vehicles):
                stops_dimension.CumulVar(routing.End(v)).SetMax(paradas_eff)

            # -------------------------------------------------------------------------
            # RETIROS (§4.3 del plan). Sólo si la solicitud trae alguno: sin
            # retiros el modelo es exactamente el de antes.
            # -------------------------------------------------------------------------
            if nodos_retiro:
                # Primero se entrega, después se retira (D1): no existe el arco
                # de un retiro a una entrega. Una vez que un camión retira,
                # sólo le quedan otros retiros o volver al packing.
                indices_entrega = [manager.NodeToIndex(n) for n in nodos_entrega]
                for r in nodos_retiro:
                    siguiente_r = routing.NextVar(manager.NodeToIndex(r))
                    for e_idx in indices_entrega:
                        siguiente_r.RemoveValue(e_idx)

                # Lo retirado ocupa el camión por separado de lo entregado
                # (cuando empieza a cargar, lo entregado ya bajó): sus propios
                # kilos y palets contra la capacidad del camión. Hacia arriba,
                # para no dejar pasar un retiro que no cabe por decimales.
                retiro_kg_int = [int(math.ceil(round(k, 6))) for k in retiro_kg]

                def retiro_kg_callback(from_index):
                    return retiro_kg_int[manager.IndexToNode(from_index)]
                routing.AddDimensionWithVehicleCapacity(
                    routing.RegisterUnaryTransitCallback(retiro_kg_callback), 0, vehicle_capacities, True,
                    "RetiroKg"
                )

                retiro_palets_scaled = [int(math.ceil(round(p * PALET_SCALE, 6))) for p in retiro_palets]

                def retiro_palets_callback(from_index):
                    return retiro_palets_scaled[manager.IndexToNode(from_index)]
                routing.AddDimensionWithVehicleCapacity(
                    routing.RegisterUnaryTransitCallback(retiro_palets_callback), 0, vehicle_palets_scaled, True,
                    "RetiroPalets"
                )

                # Opcional (D7): el solver lo deja fuera sólo si no cabe; la
                # multa es la del diagnóstico, mucho mayor que cualquier costo.
                for r in nodos_retiro:
                    routing.AddDisjunction([manager.NodeToIndex(r)], PENALIZACION_DESCARTE)

            time_dimension.SetGlobalSpanCostCoefficient(50)

            costo_varias_rutas = True
            costo_reingreso_valor = int(data.get("costo_reingreso_valor", 100_000))
            if costo_varias_rutas:
                for v in range(num_vehicles):
                    if vehicle_trip_no[v] > 0:
                        routing.SetFixedCostOfVehicle(costo_reingreso_valor, v)

            # Disyunciones: permiten dejar un local fuera pagando una multa. Sólo
            # se usan en el diagnóstico, nunca en la corrida real, para no
            # devolver en silencio una ruta a la que le faltan locales.
            if permitir_descartes:
                for _n in nodos_entrega:  # los retiros ya tienen la suya
                    routing.AddDisjunction([manager.NodeToIndex(_n)], PENALIZACION_DESCARTE)

            return {
                "manager": manager, "routing": routing, "solver": solver,
                "time": time_dimension, "drive": drive_dimension, "stops": stops_dimension,
            }

        _modelo = construir_modelo()
        manager        = _modelo["manager"]
        routing        = _modelo["routing"]
        solver         = _modelo["solver"]
        time_dimension = _modelo["time"]
        drive_dimension = _modelo["drive"]
        stops_dimension = _modelo["stops"]


        # ------------------------ Resolución del modelo ----------------------------
        update_job_status(job_id, "buscando", "Buscando la primera ruta posible...", 50,
                          limite_s=tiempo_calculo, t=0)
        
        search_parameters = pywrapcp.DefaultRoutingSearchParameters()
        search_parameters.first_solution_strategy = (
            routing_enums_pb2.FirstSolutionStrategy.PATH_CHEAPEST_ARC
        )
        search_parameters.local_search_metaheuristic = (
            routing_enums_pb2.LocalSearchMetaheuristic.GUIDED_LOCAL_SEARCH
        )
        search_parameters.time_limit.FromSeconds(tiempo_calculo)

        req_workers = data.get("search_workers")
        if req_workers is None:
            req_workers = 32
        try:
            req_workers = int(req_workers) if req_workers is not None else 0
        except Exception:
            req_workers = 0
        if req_workers <= 0:
            req_workers = min(32, os.cpu_count() or 1)
        workers_aplicado = _safe_set(search_parameters, "number_of_workers", req_workers, diag)
        _safe_set(search_parameters, "log_search", bool(data.get("log_search", False)), diag)
        _tope_txt = (f"{tiempo_calculo / 60:.0f} min" if tiempo_calculo >= 60
                     else f"{tiempo_calculo} s")
        diag.info("BUSQUEDA",
                  f"Búsqueda guiada con {_tope_txt} de tope"
                  + (f", {req_workers} hilos." if workers_aplicado else "."))

        class RoutingMonitor:
            """Informa el progreso, pero como mucho una vez cada 2 segundos.

            Antes escribía en Redis en CADA mejora: con búsqueda guiada son
            cientos de llamadas de red dentro del solver, que se come parte del
            tiempo de cálculo en I/O."""

            INTERVALO_SEGUNDOS = 2.0

            def __init__(self, routing_model, current_job_id, manager_model, distancias, limite_s):
                self.routing = routing_model
                self.manager = manager_model
                self.distancias = distancias
                self.job_id = current_job_id
                self.limite_s = limite_s
                self.best_cost = float('inf')
                self.mejoras = 0
                self.ultimo_aviso = 0.0
                self.inicio = time.monotonic()

            def cifras(self):
                """Camiones, paradas y km de la solución que se acaba de encontrar."""
                camiones, paradas, km = 0, 0, 0.0
                for v in range(self.routing.vehicles()):
                    idx = self.routing.Start(v)
                    siguiente = self.routing.NextVar(idx).Value()
                    if self.routing.IsEnd(siguiente):
                        continue
                    camiones += 1
                    while not self.routing.IsEnd(idx):
                        siguiente = self.routing.NextVar(idx).Value()
                        a = self.manager.IndexToNode(idx)
                        b = self.manager.IndexToNode(siguiente)
                        km += float(self.distancias[a][b] or 0)
                        if b != 0:
                            paradas += 1
                        idx = siguiente
                return camiones, paradas, round(km, 1)

            def __call__(self):
                cost = self.routing.CostVar().Min()
                if cost >= self.best_cost:
                    return
                self.best_cost = cost
                self.mejoras += 1
                ahora = time.monotonic()
                # La primera solución se informa siempre: es el salto de "buscando"
                # a "mejorando". Las siguientes, como mucho cada 2 segundos.
                if self.mejoras > 1 and ahora - self.ultimo_aviso < self.INTERVALO_SEGUNDOS:
                    return
                self.ultimo_aviso = ahora
                try:
                    camiones, paradas, km = self.cifras()
                except Exception:
                    camiones = paradas = km = None
                t = round(ahora - self.inicio, 1)
                avance = min(1.0, t / self.limite_s) if self.limite_s else 0
                texto = ("Primera ruta encontrada; ahora se busca una mejor..." if self.mejoras == 1
                         else f"Mejorando la ruta ({self.mejoras} mejoras encontradas)...")
                update_job_status(self.job_id, "mejorando", texto, 50 + int(40 * avance),
                                  mejoras=self.mejoras, camiones=camiones, paradas=paradas,
                                  km=km, t=t, limite_s=self.limite_s)

        monitor = RoutingMonitor(routing, job_id, manager, extended_distance_matrix, tiempo_calculo)
        routing.AddAtSolutionCallback(monitor)

        solution = routing.SolveWithParameters(search_parameters)
        if not solution:
            # `status()` distingue "no existe ruta posible" de "se acabó el
            # tiempo de cálculo", que son dos problemas con soluciones opuestas.
            estado_solver = routing.status()
            _nombres_estado = {0: "no resuelto", 1: "éxito", 2: "óptimo local no alcanzado",
                               3: "sin solución", 4: "sin solución y se acabó el tiempo",
                               5: "modelo inválido", 6: "infactible", 7: "óptimo"}
            diag.error("SOLVER_SIN_SOLUCION",
                       f"El solver terminó sin solución: {_nombres_estado.get(estado_solver, estado_solver)}.")

            update_job_status(job_id, "optimizando",
                              "No hubo solución: analizando qué restricción la impide...", 80)
            # Presupuesto del diagnóstico: proporcional al del cálculo, acotado.
            _seg_diag = int(max(8, min(30, tiempo_calculo / 4)))
            raise diagnosticar_infactibilidad(construir_modelo, ctx, diag,
                                              segundos_por_intento=_seg_diag,
                                              estado_solver=estado_solver,
                                              tiempo_calculo=tiempo_calculo)

        update_job_status(job_id, "procesando_resultados", "Ruta definitiva calculada. Extrayendo itinerarios...", 90)

        # ----------------------------- Extracción -------------------------------
        vehicle_trips = {}
        rutas_resueltas = []   # para explicar los retiros que quedaron fuera
        total_distance, total_fuel_liters = 0.0, 0.0
        total_kg, total_units, total_palets_sum = 0.0, 0.0, 0.0
        total_kg_retiro, total_palets_retiro = 0.0, 0.0

        total_time_minutes_total = 0      
        total_time_minutes_drive = 0      
        total_stops_global = 0

        def cumul(dim, idx):
            return solution.Value(dim.CumulVar(idx))

        def _paradas_del_viaje(nodos):
            """Las paradas de un recorrido para horario_del_viaje, con las
            reglas de tiempo del modelo (ventana, tolerancias, descarga)."""
            paradas, previo = [], depot
            for node in nodos:
                abre = extended_opening[node]
                op_gap = max(0, int(extended_opening_gap[node] or 0))
                servicio = int(round(extended_wait[node]))
                if antes_de_abrir[node]:
                    tope = max(0, int(abre))
                elif extended_deadline[node] is not None:
                    _cl_gap = max(0, int(extended_closing_gap[node] or 0))
                    tope = int(extended_deadline[node]) - _cl_gap - servicio
                    tope = tope if tope > 0 else None   # el modelo no pone tope en ese caso
                else:
                    tope = None
                paradas.append({
                    "viaje": int(round(extended_time_matrix[previo][node])),
                    "desde": (int(abre) - op_gap) if abre is not None and int(abre) - op_gap > 0 else None,
                    "abre": int(abre) if abre is not None else None,
                    "tope": tope,
                    "descarga": 0 if is_shared_warehouse_pair(previo, node) else servicio,
                })
                previo = node
            return paradas, int(round(extended_time_matrix[previo][depot]))

        def _es_nicolas_palma(node):
            ident = (extended_locations[node].get("identificador", "") or "").upper()
            return "NICOLAS PALMA" in ident or "NICOLÁS PALMA" in ident

        for v in range(num_vehicles):
            start = routing.Start(v)
            if routing.IsEnd(solution.Value(routing.NextVar(start))):
                continue

            main_vehicle = vehicle_mapping[v]
            trip_no = vehicle_trip_no[v]
            mode = vehicle_mode[v]
            actual_start = solution.Value(time_dimension.CumulVar(routing.Start(v)))
            start_offset = actual_start  # en vez del offset calculado del input

            # Horario propio del camión (ver horario_del_viaje): sale a SU hora
            # pedida y se atrasa sólo si eso le ahorra espera. Queda el del
            # solver sin hora de referencia, en viajes de recarga y con la doble
            # ventana de Nicolás Palma, que este cálculo no conoce.
            horario = None
            _nodos_viaje = []
            _idx = solution.Value(routing.NextVar(start))
            while not routing.IsEnd(_idx):
                _nodos_viaje.append(manager.IndexToNode(_idx))
                _idx = solution.Value(routing.NextVar(_idx))
            if (reference_departure_minutes is not None and trip_no == 0
                    and not (es_dia_segunda_ventana_np and any(_es_nicolas_palma(n) for n in _nodos_viaje))):
                _paradas, _vuelta = _paradas_del_viaje(_nodos_viaje)
                horario = horario_del_viaje(_paradas, vehicle_start_offsets_base[main_vehicle],
                                            max_departure_slack, _vuelta)
            if horario is not None:
                start_offset = horario["salida"]
                llegada_al_nodo = dict(zip(_nodos_viaje, horario["llegadas"]))

            # La hora de salida real del camión:
            if reference_departure_minutes is not None:
                actual_departure_abs = reference_departure_minutes + start_offset
                departure_clock_v = _fmt_hhmm(actual_departure_abs)

            route_nodes = []
            deliveries = []
            dist_v = 0.0

            index = start
            while not routing.IsEnd(index):
                node = manager.IndexToNode(index)
                route_nodes.append(node)

                if node != depot:
                    ext = extended_locations[node]
                    loc_id   = ext.get("id")
                    demanda  = ext.get("demanda", {}) or {}
                    precios  = ext.get("precios", {}) or {}
                    pesos    = ext.get("pesos", {}) or {}
                    packs    = ext.get("unidades", {}) or {}

                    products_detail = []
                    stop_kg, stop_units = 0.0, 0.0
                    for pid_key, kg_val in demanda.items():
                        pid_str = str(pid_key)
                        try:
                            kg = float(kg_val)
                        except Exception:
                            kg = float(str(kg_val).replace(",", ".")) if kg_val is not None else 0.0
                        price = float(precios.get(pid_str, 0) or 0)
                        unit_weight = float(pesos.get(pid_str, 0) or 0)
                        pack_units  = int(packs.get(pid_str, 0) or 0)
                        units = (kg / unit_weight) if unit_weight > 0 else None
                        subtotal = kg * price
                        stop_kg += kg
                        if units is not None:
                            stop_units += units
                        products_detail.append({
                            "product_id": int(pid_str) if pid_str.isdigit() else pid_str,
                            "kg": round(kg, 2),
                            "price_unit": price,
                            "unit_weight_kg": (unit_weight if unit_weight > 0 else None),
                            "units": (round(units, 2) if units is not None else None),
                            "pack_units": (pack_units if pack_units > 0 else None),
                            "subtotal": round(subtotal, 2)
                        })

                    idx = index
                    time_cumul = (llegada_al_nodo[node] if horario is not None
                                  else cumul(time_dimension, idx))
                    drive_cumul = cumul(drive_dimension, idx)   
                    stops_cumul = cumul(stops_dimension, idx)
                    
                    # -----------------------------------------------------------------
                    # APLICAR LECTURA DE ESPERA DE BODEGA COMPARTIDA EN LA EXTRACCIÓN
                    # -----------------------------------------------------------------
                    prev_node_in_route = route_nodes[-2] if len(route_nodes) > 1 else depot
                    if is_shared_warehouse_pair(prev_node_in_route, node):
                        wait_here = 0
                    else:
                        wait_here = int(round(extended_wait[node]))
                        
                    op_gap = int(extended_opening_gap[node]) if extended_opening_gap[node] is not None else 0
                    cl_gap = int(extended_closing_gap[node]) if extended_closing_gap[node] is not None else 0
                    if op_gap < 0: op_gap = 0
                    if cl_gap < 0: cl_gap = 0

                    arrival_from_departure = time_cumul - start_offset
                    if arrival_from_departure < 0:
                        arrival_from_departure = 0

                    # Calcular la espera idle ANTES del ETD: si el camión llega antes de que
                    # abra el local, la espera empieza desde la llegada (no desde la apertura).
                    if extended_opening[node] is not None:
                        waiting_at_node_minutes = max(0, int(extended_opening[node]) - int(time_cumul))
                    else:
                        waiting_at_node_minutes = 0

                    # ETD real = llegada + espera idle (por apertura) + tiempo de servicio
                    departure_from_departure = time_cumul + waiting_at_node_minutes + wait_here - start_offset
                    if departure_from_departure < 0:
                        departure_from_departure = 0

                    deadline_rel = extended_deadline[node]          
                    deadline_ub_eff = None
                    deadline_slack = None
                    latest_arrival_from_departure = None
                    deadline_from_departure = None

                    llega_antes_de_abrir = bool(antes_de_abrir[node])
                    if deadline_rel is not None:
                        if llega_antes_de_abrir:
                            # La descarga dura más que el horario: el tope de llegada es la apertura.
                            eff_deadline = int(extended_opening[node])
                        else:
                            # deadline de llegada = close - closing_gap - service_time
                            _raw_eff_ext = int(deadline_rel) - cl_gap - wait_here
                            eff_deadline = _raw_eff_ext if _raw_eff_ext >= 0 else int(deadline_rel) - cl_gap
                        deadline_ub_eff = max(0, eff_deadline)
                        deadline_from_departure = eff_deadline - start_offset
                        latest_arrival_from_departure = deadline_ub_eff - start_offset

                        if latest_arrival_from_departure is not None:
                            deadline_slack = latest_arrival_from_departure - arrival_from_departure

                    truck_departure_abs = (
                        (reference_departure_minutes + start_offset)
                        if reference_departure_minutes is not None
                        else None
                    )

                    eta_clock  = None
                    etd_clock  = None
                    open_clock = None      
                    close_clock = None     
                    open_eff_clock  = None   
                    close_eff_clock = None   

                    if truck_departure_abs is not None:
                        eta_clock  = _fmt_hhmm(truck_departure_abs + arrival_from_departure)
                        etd_clock  = _fmt_hhmm(truck_departure_abs + departure_from_departure)

                    if reference_departure_minutes is not None:
                        if extended_opening[node] is not None:
                            open_abs        = reference_departure_minutes + extended_opening[node]
                            open_clock      = _fmt_hhmm(open_abs)
                            open_eff_clock  = _fmt_hhmm(open_abs - op_gap)
                        if extended_deadline[node] is not None:
                            close_abs        = reference_departure_minutes + extended_deadline[node]
                            close_clock      = _fmt_hhmm(close_abs)
                            # tope de llegada: cierre − tolerancia − descarga, o la apertura
                            # cuando la descarga dura más que el horario
                            close_eff_clock  = (open_clock if llega_antes_de_abrir
                                                else _fmt_hhmm(close_abs - cl_gap - wait_here))

                    opening_from_departure = None
                    closing_from_departure = None
                    if extended_opening[node] is not None:
                        opening_from_departure = int(extended_opening[node]) - start_offset
                    if extended_deadline[node] is not None:
                        closing_from_departure = int(extended_deadline[node]) - start_offset

                    margin_open = None
                    if opening_from_departure is not None:
                        eff_open_from_dep = opening_from_departure - op_gap
                        margin_open = int(eff_open_from_dep) - int(arrival_from_departure)

                    deliveries.append({
                        # «retiro»: el camión va a buscar (§4.5 del plan); no
                        # trae productos ni kilos de entrega, y su eco va en
                        # "retiro". «entrega»: lo de siempre.
                        "tipo": "retiro" if es_retiro[node] else "entrega",
                        "location_id": loc_id,
                        "identificador": ext.get("identificador"),
                        "node_index": node,
                        "group": node_group[node],
                        "zona": ext.get("zona"),
                        "requires_refrigeration": bool(extended_refrigerate[node]),
                        "products": demanda,
                        "products_detail": products_detail,
                        "totals": {
                            "kg": round(stop_kg, 2),
                            "units": (round(stop_units, 2) if stop_units > 0 else None),
                            "palets": round(extended_palets[node], 2)
                        },
                        "timing": {
                            "eta_clock":  eta_clock,   
                            "etd_clock":  etd_clock,   
                            "wait_minutes": int(wait_here),
                            "waiting_at_node_minutes": int(waiting_at_node_minutes),
                            "open_clock":       open_clock,       
                            "close_clock":      close_clock,      
                            "open_eff_clock":   open_eff_clock,   
                            "close_eff_clock":  close_eff_clock,  
                            "opening_gap_minutes": int(op_gap),
                            "closing_gap_minutes": int(cl_gap),
                            # La descarga dura más que el horario: llega antes de que abra
                            # y termina después del cierre.
                            "llega_antes_de_abrir": llega_antes_de_abrir,
                            "arrival_minutes_from_departure":   int(arrival_from_departure),
                            "departure_minutes_from_departure": int(departure_from_departure),
                            "opening_minutes_from_departure": (
                                int(opening_from_departure) if opening_from_departure is not None else None
                            ),
                            "closing_minutes_from_departure": (
                                int(closing_from_departure) if closing_from_departure is not None else None
                            ),
                            "margin_open_minutes": (
                                int(margin_open) if margin_open is not None else None
                            ),
                            "deadline_slack_minutes": (
                                int(deadline_slack) if deadline_slack is not None else None
                            ),
                            "deadline_minutes_from_departure": (
                                int(deadline_from_departure) if deadline_from_departure is not None else None
                            ),
                            "latest_arrival_allowed_minutes_from_departure": (
                                int(latest_arrival_from_departure)
                                if latest_arrival_from_departure is not None else None
                            ),
                        },
                        "cumul": {
                            "time_cumul_minutes":    int(time_cumul),
                            "time_from_departure":   int(arrival_from_departure),
                            "drive_cumul_minutes":   int(drive_cumul),
                            "stops_cumul":           int(stops_cumul)
                        }
                    })
                    if es_retiro[node]:
                        deliveries[-1]["retiro"] = dict(retiro_info_nodo[node])

                prev = index
                index = solution.Value(routing.NextVar(index))
                d = extended_distance_matrix[manager.IndexToNode(prev)][manager.IndexToNode(index)]
                dist_v += d
                total_distance += d

            time_total  = (horario["regreso"] if horario is not None
                           else solution.Value(time_dimension.CumulVar(routing.End(v))))
            time_drive  = solution.Value(drive_dimension.CumulVar(routing.End(v))) 
            stops_count = solution.Value(stops_dimension.CumulVar(routing.End(v)))

            duration_end = int(time_total) - start_offset
            if duration_end < 0:
                duration_end = 0

            total_time_minutes_total += duration_end   
            total_time_minutes_drive += int(time_drive)
            total_stops_global += int(stops_count)

            fuel = dist_v / max(vehicle_consume[v], 1e-9)
            total_fuel_liters += fuel

            # Lo que hace falta para explicar un retiro que quedó fuera: dónde y
            # a qué hora termina este camión sus entregas, y lo que le queda.
            if nodos_retiro:
                # Con el horario del camión (el que ve la pre-ruta) si lo hay;
                # si no, con los tiempos del solver, saliendo lo antes posible.
                _k_entregas = [k for k, n in enumerate(_nodos_viaje) if not es_retiro[n]]
                if horario is not None:
                    _ultima_entrega = _nodos_viaje[_k_entregas[-1]] if _k_entregas else depot
                    _sale_de_ultima = horario["salidas"][_k_entregas[-1]] if _k_entregas else horario["salida"]
                else:
                    _ultima_entrega, _sale_de_ultima = depot, solution.Value(time_dimension.CumulVar(start))
                    _previo_r = depot
                    for _n_r in _nodos_viaje:
                        if not es_retiro[_n_r]:
                            _llega = solution.Value(time_dimension.CumulVar(manager.NodeToIndex(_n_r)))
                            _abre = extended_opening[_n_r]
                            _inicio = max(_llega, int(_abre)) if _abre is not None else _llega
                            _servicio = (0 if is_shared_warehouse_pair(_previo_r, _n_r)
                                         else int(round(extended_wait[_n_r])))
                            _ultima_entrega, _sale_de_ultima = _n_r, _inicio + _servicio
                        _previo_r = _n_r
                _previo_r = _nodos_viaje[-1] if _nodos_viaje else depot
                rutas_resueltas.append({
                    "base": main_vehicle,
                    "zona": vehicle_zona.get(v),
                    "ultima_entrega": _ultima_entrega,
                    "sale_de_ultima_entrega": _sale_de_ultima,
                    "ultimo": _previo_r,
                    "kg_libre": vehicle_capacities[v] - sum(retiro_kg[n] for n in _nodos_viaje if es_retiro[n]),
                    "palets_libre": (None if vehicle_palets[v] >= PALLET_INF
                                     else vehicle_palets[v] - sum(retiro_palets[n] for n in _nodos_viaje
                                                                  if es_retiro[n])),
                    "paradas_libres": maximo_de_paradas - int(stops_count),
                    "conduccion": int(time_drive),
                })

            if not deliveries:
                continue
            # Las partes seguidas de un local son una sola entrega (02-12-2026).
            if local_de_la_parte:
                deliveries = _juntar_partes_del_local(deliveries, local_de_la_parte, extended_palets)
            trip_kg = sum((d["totals"]["kg"] for d in deliveries if d.get("totals")), 0.0)
            trip_units_vals = [d["totals"].get("units") for d in deliveries if d.get("totals")]
            trip_units_sum = sum((u for u in trip_units_vals if u is not None), 0.0)
            trip_palets_sum = sum(d["totals"].get("palets", 0.0) for d in deliveries if d.get("totals"))
            # Lo que el camión trae de vuelta: aparte, nunca sumado a la carga.
            retiros_del_viaje = [d for d in deliveries if d.get("tipo") == "retiro"]
            trip_kg_retiro = sum(d["retiro"]["kg"] for d in retiros_del_viaje)
            trip_palets_retiro = sum(d["retiro"]["palets"] for d in retiros_del_viaje)

            raw_route = [0]
            _previo_en_ruta = None
            for n in route_nodes:
                # Dos partes seguidas del mismo local (02-12-2026) son una parada.
                if n and local_de_la_parte.get(n) is not None and local_de_la_parte.get(n) == local_de_la_parte.get(_previo_en_ruta):
                    _previo_en_ruta = n
                    continue
                raw_route.append(extended_locations[n].get("id") if n else 0)
                _previo_en_ruta = n
            raw_route.append(0)
            cleaned_route = [raw_route[0]]
            for n in raw_route[1:]:
                if not (n == 0 and cleaned_route[-1] == 0):
                    cleaned_route.append(n)

            dep_abs_v = (
                (reference_departure_minutes + start_offset)
                if reference_departure_minutes is not None else None
            )
            departure_clock_v = _fmt_hhmm(dep_abs_v) if dep_abs_v is not None else None

            return_minutes_from_departure = int(time_total) - start_offset
            if return_minutes_from_departure < 0:
                return_minutes_from_departure = 0
            return_clock_v = (
                _fmt_hhmm(dep_abs_v + return_minutes_from_departure)
                if dep_abs_v is not None else None
            )
            trip_duration_minutes = return_minutes_from_departure

            # Hora de salida pedida para ESTE camión y cuánto se atrasó (nunca
            # más que `max_departure_slack`; ver horario_del_viaje).
            _salida_pedida_rel = vehicle_start_offsets_base[main_vehicle] if reference_departure_minutes is not None else 0
            _salida_pedida_clock = (_fmt_hhmm(reference_departure_minutes + _salida_pedida_rel)
                                    if reference_departure_minutes is not None else None)
            _retraso = max(0, int(start_offset) - int(_salida_pedida_rel))
            _motivo_retraso = (f"el cálculo atrasó la salida {_retraso} min para calzar con los "
                               f"horarios de atención de los locales" if _retraso > 0 else None)
            # Si el margen no alcanzó para no esperar, cuánto haría falta: la
            # app lo avisa en la pre-ruta con la patente del camión.
            _espera_por_margen = None
            if horario is not None:
                def _donde(esperas):
                    """El local donde más espera el camión."""
                    k = esperas.index(max(esperas))
                    return _nombre_local(extended_locations[_nodos_viaje[k]], _nodos_viaje[k])

                if _retraso > 0:
                    _local = _donde(horario["esperas_sin_atraso"])
                    if horario["espera"] == 0:
                        _motivo_retraso = f"se atrasó la salida {_retraso} min para no esperar a que abra {_local}"
                    elif _retraso >= max_departure_slack:
                        _motivo_retraso = (f"se atrasó la salida {_retraso} min, todo el margen permitido, "
                                           f"para esperar menos a que abra {_local}")
                    else:
                        _motivo_retraso = (f"se atrasó la salida {_retraso} min para esperar menos a que abra "
                                           f"{_local}: más atraso dejaría otra parada con menos de "
                                           f"{SEGURIDAD_LLEGADA_MINUTOS} min de margen")
                if (horario["atraso"] < horario["atraso_sin_tope"]
                        and horario["espera"] >= SEGURIDAD_LLEGADA_MINUTOS):
                    _k = horario["esperas"].index(max(horario["esperas"]))
                    _espera_por_margen = {
                        # Toda la espera del viaje, también la de antes de poder
                        # entrar al andén, y dónde y desde qué hora descarga.
                        "minutos": int(horario["espera"]),
                        "local": _donde(horario["esperas"]),
                        "descarga_desde": _fmt_hhmm(reference_departure_minutes + horario["inicios"][_k]),
                        "salida": _fmt_hhmm(reference_departure_minutes + horario["salida"]),
                        "margen": int(max_departure_slack),
                        "margen_necesario": int(horario["atraso_sin_tope"]),
                        "salida_sin_espera": _fmt_hhmm(reference_departure_minutes + _salida_pedida_rel
                                                       + horario["atraso_sin_tope"]),
                        "espera_con_margen_necesario": int(horario["espera_sin_tope"]),
                    }

            agg = vehicle_trips.setdefault(main_vehicle, {
                "vehicle": main_vehicle,
                # «Región Metropolitana», «Quinta Región» o None (24-11-2026).
                "zona_prioridad": PRIORIDAD_ETIQUETAS.get(vehicle_prioridad_base[main_vehicle]),
                "departure_clock": departure_clock_v,
                "departure_clock_solicitado": _salida_pedida_clock,
                "departure_delay_minutes": _retraso,
                "departure_delay_motivo": _motivo_retraso,
                "espera_por_margen": _espera_por_margen,
                "max_departure_slack_minutes": max_departure_slack,
                "trips": [],
                "total_distance": 0.0,
                "total_fuel_liters": 0.0,
                "total_kg": 0.0,
                "total_units": 0.0,
                "total_palets": 0.0,
                "total_kg_retiro": 0.0,
                "total_palets_retiro": 0.0,
                "total_time_minutes_total": 0,
                "total_time_minutes_drive": 0,
                "total_stops": 0,
                "capacity_kg": float(vehicle_capacities_base[main_vehicle]),
                "capacity_palets": (
                    int(vehicle_palets_base[main_vehicle])
                    if vehicle_palets_base[main_vehicle] < PALLET_INF else None
                ),
                "modes_used": set()
            })

            agg["trips"].append({
                "trip_no": trip_no,
                "mode": mode,  
                # METRO / OTRA si no se mezclan zonas; None si se pueden mezclar.
                "zona_clase": vehicle_zona.get(v),
                "route": cleaned_route,
                "deliveries": deliveries,
                "num_stops": int(stops_count),
                "departure_clock": departure_clock_v,      
                "return_clock": return_clock_v,            
                "duration_minutes": trip_duration_minutes, 
                "time_minutes_total": duration_end,        
                "time_minutes_drive": int(time_drive),     
                "distance": float(dist_v),
                "fuel_liters": float(fuel),
                "total_kg": round(trip_kg, 2),
                "total_units": (round(trip_units_sum, 2) if trip_units_sum > 0 else None),
                "total_palets": round(trip_palets_sum, 2),
                "num_retiros": len(retiros_del_viaje),
                "total_kg_retiro": round(trip_kg_retiro, 2),
                "total_palets_retiro": round(trip_palets_retiro, 2),
            })

            agg["total_distance"] += float(dist_v)
            agg["total_fuel_liters"] += float(fuel)
            agg["total_kg"] += float(trip_kg)
            agg["total_units"] += float(trip_units_sum)
            agg["total_palets"] += float(trip_palets_sum)
            agg["total_kg_retiro"] += float(trip_kg_retiro)
            agg["total_palets_retiro"] += float(trip_palets_retiro)

            agg["total_time_minutes_total"] += duration_end
            agg["total_time_minutes_drive"] += int(time_drive)
            agg["total_stops"] += int(stops_count)
            agg["modes_used"].add(int(mode))

            total_kg += float(trip_kg)
            total_units += float(trip_units_sum)
            total_palets_sum += float(trip_palets_sum)
            total_kg_retiro += float(trip_kg_retiro)
            total_palets_retiro += float(trip_palets_retiro)

        # ─────────────────────────────────────────────────────────────────────
        # POST-PROCESAMIENTO: MODOS
        # ─────────────────────────────────────────────────────────────────────
        # La hora de salida ya no se ajusta aquí: la calcula horario_del_viaje
        # para cada camión en la extracción. El ajuste de antes atrasaba hasta
        # dejar 30 min de holgura en la parada más justa aunque no hubiera
        # espera que ahorrar, y con el mismo margen para todos.
        for vdata in vehicle_trips.values():
            modes_set = vdata.get("modes_used", set())
            mode_labels = {0: "OTHER", 1: "WALMART", 2: "CENCOSUD"}
            vdata["modes_used"] = {
                "ids": sorted(modes_set),
                "labels": [mode_labels[m] for m in sorted(modes_set) if m in mode_labels]
            }

        # Max/avg de las jornadas
        max_vehicle_time_total = 0
        max_vehicle_time_drive = 0
        for vdata in vehicle_trips.values():
            max_vehicle_time_total = max(max_vehicle_time_total, vdata["total_time_minutes_total"])
            max_vehicle_time_drive = max(max_vehicle_time_drive, vdata["total_time_minutes_drive"])
        vehicles_used = len(vehicle_trips)
        avg_vehicle_time_total = (total_time_minutes_total / vehicles_used) if vehicles_used > 0 else 0.0
        avg_vehicle_time_drive = (total_time_minutes_drive / vehicles_used) if vehicles_used > 0 else 0.0

        reference_departure_time_str = (
            _fmt_hhmm(reference_departure_minutes)
            if reference_departure_minutes is not None else None
        )

        # Locales que quedaron sin ninguna entrega: con todos los nodos
        # obligatorios no debería pasar, pero si pasa hay que decirlo en vez de
        # devolver una ruta a la que le faltan paradas.
        # Sólo las entregas: un retiro que quedó fuera no es un local sin visita,
        # va en `retiros_sin_planificar` (abajo).
        _paradas_resueltas = [d for vd in vehicle_trips.values()
                              for t in vd.get("trips", [])
                              for d in t.get("deliveries", [])]
        _servidos = {d.get("location_id") for d in _paradas_resueltas if d.get("tipo") != "retiro"}
        _sin_servir = sorted({_nombre_local(l, i) for i, l in enumerate(extended_locations)
                              if i > 0 and not es_retiro[i] and l.get("id") not in _servidos})
        if _sin_servir:
            diag.aviso("LOCAL_SIN_VISITA",
                       f"Quedaron sin visita: {', '.join(_sin_servir[:10])}")

        # ── Retiros que quedaron fuera (D7), con el motivo ─────────────────
        retiros_sin_planificar = []
        if nodos_retiro:
            _retirados = {d.get("node_index") for d in _paradas_resueltas if d.get("tipo") == "retiro"}
            _usados = {r["base"] for r in rutas_resueltas}
            _libres = [(b, vehicle_start_offsets_base[b]) for b in range(base_num_vehicles) if b not in _usados]
            for i in nodos_retiro:
                if i in _retirados:
                    continue
                _loc = extended_locations[i]
                _motivo = _motivo_del_retiro_sin_planificar(i, ctx, rutas_resueltas, _libres)
                retiros_sin_planificar.append({
                    "location_id": _loc.get("id"),
                    "identificador": _loc.get("identificador"),
                    "local": _nombre_local(_loc, i),
                    "zona": _loc.get("zona"),
                    "retiro": dict(retiro_info_nodo[i]),
                    "motivo": _motivo,
                })
                diag.aviso("RETIRO_SIN_PLANIFICAR",
                           f"{_nombre_local(_loc, i)}: el retiro quedó fuera de la ruta: {_motivo}.")

        diag.info("RESULTADO",
                  f"Ruta lista: {len(vehicle_trips)} camión(es), {total_stops_global} paradas, "
                  f"{_num(total_distance, 1)} km, {_num(total_kg)} kg"
                  + (f"; {len(nodos_retiro) - len(retiros_sin_planificar)} de {len(nodos_retiro)} retiro(s), "
                     f"{_num_justo(total_kg_retiro)} kg de vuelta" if nodos_retiro else "") + ".")
        update_job_status(job_id, "completado", "Optimización finalizada exitosamente.", 100)

        # Los locales que quedaron en dos camiones (02-12-2026): cada entrega
        # dice con cuántos va y lo que lleva el local entre todos.
        locales_en_dos_camiones = _marcar_repartos(list(vehicle_trips.values()))
        if locales_en_dos_camiones:
            diag.info("LOCALES_EN_DOS_CAMIONES",
                      "Van en dos camiones: " + ", ".join(
                          f"{x['identificador'] or x['location_id']} (ID {x['location_id']})" for x in locales_en_dos_camiones) + ".")

        return jsonify({
            "status": "success",
            "avisos": diag.mensajes("aviso"),
            "log": diag.resumen(),
            "locales_sin_visita": _sin_servir,
            # Siempre presente (también vacía): la app sabe así que este servicio
            # conoce los retiros (la guardia del §4.6 del plan).
            "retiros_sin_planificar": retiros_sin_planificar,
            "meta": {
                "max_vehicles": base_num_vehicles,
                "max_trips_per_vehicle": max_trips_per_vehicle,
                "time_horizon_drive_minutes": HORIZON,
                "max_stops_per_vehicle": maximo_de_paradas,
                "time_multiplier": multiplicador_tiempo,
                "reload_service_time_minutes": reload_service_time,
                "max_departure_slack_minutes": max_departure_slack,
                "limitar_espera": bool(limitar_espera),
                "max_wait_minutes": (max_wait_minutes_cfg if limitar_espera else None),
                "mezclar_zonas": bool(mezclar_zonas),
                "esperas_recortadas": len(esperas_recortadas),
                "vehicle_departure_times": vehicle_departure_times_raw,
                "departure_times_by_truck": departure_times_by_truck_raw,
                "reference_departure_time": reference_departure_time_str,
                "departure_time_global": departure_time_global_str or reference_departure_time_str,
                "departure_time":        departure_time_global_str or reference_departure_time_str,
                "workers": (req_workers if workers_aplicado else 1),
                "vehicles_used": len(vehicle_trips),
                "max_vehicle_time_minutes_total": int(max_vehicle_time_total),
                "max_vehicle_time_minutes_drive": int(max_vehicle_time_drive),
                "avg_vehicle_time_minutes_total": int(round(avg_vehicle_time_total)),
                "avg_vehicle_time_minutes_drive": int(round(avg_vehicle_time_drive)),
                "retiros": {"pedidos": len(nodos_retiro),
                            "planificados": len(nodos_retiro) - len(retiros_sin_planificar)},
                # Los locales que pueden recibir dos camiones (02-12-2026) y los que quedaron en dos.
                "varios_camiones": {"marcados": sum(1 for v in varios_camiones_local.values() if v),
                                    "en_dos_camiones": locales_en_dos_camiones},
            },
            "totals": {
                "total_distance": round(total_distance, 2),
                "total_fuel_liters": round(total_fuel_liters, 2),
                "total_kg": round(total_kg, 2),
                "total_units": (round(total_units, 2) if total_units > 0 else None),
                "total_palets": round(total_palets_sum, 2),
                "total_time_minutes_total": int(total_time_minutes_total),
                "total_time_minutes_drive": int(total_time_minutes_drive),
                "total_stops": int(total_stops_global),
                # Lo que vuelve en los retiros: aparte, nunca sumado a total_kg.
                "total_kg_retiro": round(total_kg_retiro, 2),
                "total_palets_retiro": round(total_palets_retiro, 2),
            },
            "vehicles_used": len(vehicle_trips),
            "assignments": list(vehicle_trips.values())
        })

    except ErrorOptimizacion as err:
        # Fallo CON causa identificada: es lo que ve el usuario en la app.
        _diag = locals().get("diag") or Diagnostico(job_id)
        _diag.error(err.codigo, err.mensaje)
        print(f"❌ [{err.codigo}] {err.mensaje}", flush=True)
        for linea in err.detalle:
            print(f"   · {linea}", flush=True)
        update_job_status(job_id, "fallo", err.mensaje, 100,
                          detalle=err.detalle, codigo=err.codigo, sugerencias=err.sugerencias)
        return jsonify({
            "status": "error",
            "error": err.mensaje,
            "error_code": err.codigo,
            "detalle": err.detalle,
            "sugerencias": err.sugerencias,
            "diagnostico": err.datos,
            "log": _diag.resumen(),
        }), err.http

    except Exception as e:
        import traceback
        traceback.print_exc()
        _diag = locals().get("diag")
        mensaje = f"Error interno del optimizador: {type(e).__name__}: {e}"
        if job_id:
            update_job_status(job_id, "fallo", mensaje, 100,
                              codigo="ERROR_INTERNO",
                              detalle=["Es un fallo del optimizador, no de los datos que cargaste.",
                                       "El detalle técnico quedó en el registro del servidor."])
        return jsonify({
            "status": "error",
            "error": mensaje,
            "error_code": "ERROR_INTERNO",
            "detalle": ["Es un fallo del optimizador, no de los datos que cargaste."],
            "sugerencias": ["Reintenta; si vuelve a pasar, reporta el problema con la hora exacta."],
            "log": _diag.resumen() if _diag else {},
            "traceback": traceback.format_exc(),
        }), 500

# ---------------------------------------------------------------------
# Progreso en vivo por la misma conexión
# ---------------------------------------------------------------------
#
# Mismo cálculo que /optimize, pero la respuesta es NDJSON (una línea JSON por
# evento) y va llegando mientras se calcula:
#   {"tipo": "inicio",    "job_id": ...}
#   {"tipo": "progreso",  "etapa", "mensaje", "porcentaje", + cifras de la búsqueda}
#   {"tipo": "latido",    "t": segundos}            ← cada 5 s sin novedades
#   {"tipo": "resultado", "http": 200|400|500, "cuerpo": <lo que devuelve /optimize>}
# El latido mantiene viva la conexión a través de los proxies durante los
# minutos de cálculo en que el solver no informa nada.

LATIDO_SEGUNDOS = 5


def _linea(evento):
    return json.dumps(evento, ensure_ascii=False) + "\n"


@app.route("/optimize/stream", methods=["POST"])
def optimize_stream():
    payload = request.get_json(silent=True)
    if payload is None:
        return jsonify(error="No se recibió JSON válido"), 400

    datos = payload[0] if isinstance(payload, list) and payload else payload
    if not isinstance(datos, dict):
        return jsonify(error="Se esperaba [data, truck_ids, user_id]"), 400
    job_id = str(datos.get("job_id") or uuid.uuid4().hex)
    datos["job_id"] = job_id

    cola = queue.Queue()
    _registrar_oyente(job_id, lambda estado: cola.put(("progreso", estado)))

    def calcular():
        # optimize() lee `request`: se le da un contexto propio con el mismo JSON.
        try:
            with app.test_request_context("/optimize", method="POST", json=payload):
                respuesta = optimize()
                if isinstance(respuesta, tuple):
                    cuerpo, codigo = respuesta[0], respuesta[1]
                else:
                    cuerpo, codigo = respuesta, 200
                cola.put(("fin", cuerpo.get_json(silent=True) or {}, int(codigo)))
        except Exception as e:
            cola.put(("fin", {"status": "error", "error": f"Error interno del optimizador: {e}",
                              "error_code": "ERROR_INTERNO"}, 500))

    threading.Thread(target=calcular, name=f"optimizar-{job_id}", daemon=True).start()

    def eventos():
        inicio = time.monotonic()
        try:
            yield _linea({"tipo": "inicio", "job_id": job_id})
            while True:
                try:
                    tipo, *resto = cola.get(timeout=LATIDO_SEGUNDOS)
                except queue.Empty:
                    yield _linea({"tipo": "latido", "t": round(time.monotonic() - inicio, 1)})
                    continue
                if tipo == "fin":
                    cuerpo, codigo = resto
                    yield _linea({"tipo": "resultado", "http": codigo, "cuerpo": cuerpo})
                    return
                estado = resto[0]
                evento = {"tipo": "progreso", "etapa": estado.pop("status", None),
                          "mensaje": estado.pop("message", None),
                          "porcentaje": estado.pop("progress", None)}
                estado.pop("updated_at", None)
                evento.update(estado)
                yield _linea(evento)
        finally:
            _quitar_oyente(job_id)

    return Response(eventos(), mimetype="application/x-ndjson",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=3000, debug=False)