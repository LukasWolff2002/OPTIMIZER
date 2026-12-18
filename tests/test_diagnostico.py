"""Cómo se explica un fallo: qué regla deja fuera a un local (17-12-2026).

Reclamo del 15-12: la reoptimización de un camión con Cencosud CD y Punto Azul
decía que la descarga del CD (30 min) no cabía en su horario, aunque se bajara
a 25. Las causas eran otras dos:
- la regla de que Punto Azul y La Vega van ANTES del CD cuando comparten camión,
  con Punto Azul abriendo a la 01:00 y el CD cerrando a las 02:00;
- la «Holgura de cierre» del CD, subida de 35 a 200 min: es el margen ANTES del
  cierre en que la descarga ya tiene que haber terminado, así que se comía su
  horario entero.

El caso de abajo es el de producción: horarios, holguras, descargas, kilos y
palets de la ruta 16914; los viajes son aproximados.
"""
import os
import sys

import pytest

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)

import optimizer  # noqa: E402

CD, PUNTO_AZUL, LA_VEGA = 69, 2, 562


def local(id_, ident, abre, cierra, holgura_de_cierre, kg, palets, holgura_de_apertura=300, espera=30):
    return {"id": id_, "identificador": ident, "lat": -33.4, "lng": -70.7, "zona": "REGION METROPOLITANA",
            "demanda": {"253": kg}, "precios": {"253": 1000.0}, "pesos": {"253": 10.0}, "unidades": {"253": 1},
            "wait_minutes": espera, "palets_en_suelo": palets, "open_time": abre, "close_time": cierra,
            "opening_gap": holgura_de_apertura, "closing_gap": holgura_de_cierre}


def ruta(*locales, salida="22:13", tiempos=None):
    """Un camión, el packing y los locales; `tiempos` en minutos (por omisión, 90 al
    CD, 80 a los demás y 30 entre locales)."""
    deposito = {"id": 1, "identificador": "PACKING", "lat": -33.6, "lng": -70.7, "demanda": {},
                "wait_minutes": 0, "palets_en_suelo": 0}
    locs = [deposito, *locales]
    n = len(locs)
    if tiempos is None:
        desde_el_packing = [0] + [90 if loc["id"] == CD else 80 for loc in locales]
        tiempos = [[desde_el_packing[j] if i == 0 else (desde_el_packing[i] if j == 0 else (0 if i == j else 30))
                    for j in range(n)] for i in range(n)]
    return [{"locations": locs, "time_matrix": tiempos,
             "distance_matrix": [[t * 1.0 for t in fila] for fila in tiempos],
             "max_vehicles": 1, "vehicle_capacities": [12000], "vehicle_palets": [14], "vehicle_interno": [1],
             "vehicle_consume": [4.0], "vehicle_free": [1], "vehicle_departure_times": [salida],
             "tiempo_calculo": 0.02, "maximas_paradas_camion": 5, "multiplicador_tiempo": 1.0,
             "limitar_espera": True, "max_wait_minutes": 30, "max_departure_slack_minutes": 120,
             "mezclar_zonas": True, "fecha": "2026-12-15"}, [463], 1]


def cencosud_cd(holgura_de_cierre=200):
    return local(CD, "CENCOSUD CD", "00:00", "02:00", holgura_de_cierre, 3276, 6)


def punto_azul(abre="01:00"):
    return local(PUNTO_AZUL, "PUNTO AZUL", abre, "08:00", 35, 1648, 4)


def optimizar(payload):
    with optimizer.app.test_client() as cliente:
        respuesta = cliente.post("/optimize", json=payload)
        return respuesta.status_code, respuesta.get_json()


def orden(r):
    return [d["location_id"] for a in r["assignments"] for t in a["trips"] for d in t["deliveries"]]


# ── El caso del 15-12 ────────────────────────────────────────────────────────

def test_cd_y_punto_azul_el_aviso_nombra_la_regla_del_orden_y_la_holgura():
    http, r = optimizar(ruta(cencosud_cd(200), punto_azul()))
    assert http == 400 and r["error_code"] == "LOCALES_IMPOSIBLES"
    assert r["error"] == ("No se puede armar la ruta porque 1 local queda fuera de alcance: lo impide la regla "
                          "de que Punto Azul y La Vega vayan antes que Cencosud CD.")
    motivo, causa = r["detalle"]
    assert motivo.startswith("CENCOSUD CD (ID 69): su holgura de cierre (200 min) es igual o más larga que su "
                             "horario (de 00:00 a 02:00) y no deja tiempo para la descarga")
    assert "la descarga (30 min) dura más" not in motivo, "ya no culpa a la descarga"
    assert causa == ("Se probó armar la ruta sin la regla de que Punto Azul y La Vega vayan antes que Cencosud CD, "
                     "con todo lo demás igual, y ahí sí sale.")
    assert r["sugerencias"][0] == "Lleva Punto Azul en otro camión: así no tiene que ir antes del CD."
    assert any(s.startswith("Revisa la «Holgura de cierre» de CENCOSUD CD (ID 69) en Ubicaciones")
               for s in r["sugerencias"])
    assert r["sugerencias"][-1] == "O saca ese local de la ruta y vuelve a optimizar."


def test_con_la_holgura_en_35_sigue_bloqueando_el_orden():
    http, r = optimizar(ruta(cencosud_cd(35), punto_azul()))
    assert http == 400 and r["error_code"] == "LOCALES_IMPOSIBLES"
    assert r["diagnostico"]["restriccion_que_bloquea"] == "orden_cencosud"
    assert r["diagnostico"]["codigo_de_la_causa"] == "ORDEN_CENCOSUD"
    assert r["diagnostico"]["causa"] == "la regla de que Punto Azul y La Vega vayan antes que Cencosud CD"
    assert not any("holgura" in linea.lower() for linea in r["detalle"] + r["sugerencias"])


def test_el_diagnostico_trae_la_ruta_como_la_vio_el_optimizador():
    """Lo lee TomatAI en la pantalla del cálculo: horarios, holguras, descargas y viajes."""
    _, r = optimizar(ruta(cencosud_cd(200), punto_azul()))
    d = r["diagnostico"]
    assert d["ruta"]["salida"] == "22:13" and d["ruta"]["camiones"] == 1
    cd = next(p for p in d["ruta"]["paradas"] if p["local"] == "CENCOSUD CD (ID 69)")
    assert cd == {"local": "CENCOSUD CD (ID 69)", "tipo": "entrega", "abre": "00:00", "cierra": "02:00",
                  "holgura_de_apertura_min": 300, "holgura_de_cierre_min": 200, "descarga_min": 30,
                  "llega_antes_de_abrir": True, "viaje_desde_el_packing_min": 90, "kg": 3276}
    pa = next(p for p in d["ruta"]["paradas"] if p["local"] == "PUNTO AZUL (ID 2)")
    assert (pa["abre"], pa["cierra"], pa["llega_antes_de_abrir"]) == ("01:00", "08:00", False)
    assert {"desde": "PUNTO AZUL (ID 2)", "hasta": "CENCOSUD CD (ID 69)", "min": 30} in d["viajes"]


def test_solo_el_cd_sale_llegando_antes_de_que_abra_y_el_aviso_nombra_la_holgura():
    http, r = optimizar(ruta(cencosud_cd(200)))
    assert http == 200 and r["status"] == "success"
    (aviso,) = [e["mensaje"] for e in r["log"]["eventos"] if e["codigo"] == "LLEGAR_ANTES_DE_ABRIR"]
    assert aviso == ("CENCOSUD CD (ID 69): su holgura de cierre (200 min) es igual o más larga que su horario "
                     "(de 00:00 a 02:00) y no deja tiempo para la descarga, así que el camión tiene que llegar "
                     "antes de que abra (00:00).")


def test_si_punto_azul_alcanza_a_ir_antes_la_regla_se_sigue_cumpliendo():
    http, r = optimizar(ruta(cencosud_cd(35), punto_azul(abre="23:00")))
    assert http == 200 and orden(r) == [PUNTO_AZUL, CD]


def test_con_punto_azul_y_la_vega_la_sugerencia_nombra_a_los_dos():
    la_vega = local(LA_VEGA, "LA VEGA", "01:00", "08:00", 35, 800, 2)
    http, r = optimizar(ruta(cencosud_cd(35), punto_azul(), la_vega))
    assert http == 400 and r["diagnostico"]["restriccion_que_bloquea"] == "orden_cencosud"
    assert r["sugerencias"][0] == "Lleva Punto Azul o La Vega en otro camión: así no tienen que ir antes del CD."


# ── Piezas ───────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("holgura, descarga, esperado", [
    (200, 30, "su holgura de cierre (200 min) es igual o más larga que su horario (de 00:00 a 02:00) "
              "y no deja tiempo para la descarga"),
    (120, 30, "su holgura de cierre (120 min) es igual o más larga que su horario (de 00:00 a 02:00) "
              "y no deja tiempo para la descarga"),
    (100, 30, "la descarga (30 min) más la holgura de cierre (100 min) no caben en su horario (de 00:00 a 02:00)"),
    (0, 150, "la descarga (150 min) dura más que su horario (de 00:00 a 02:00)"),
])
def test_por_que_llegar_antes_de_abrir(holgura, descarga, esperado):
    # Apertura y cierre relativos a la salida de las 22:00 (ref = 1320 min).
    assert optimizer._por_que_llegar_antes_de_abrir(1320, 120, 240, holgura, descarga) == esperado


def test_sin_cencosud_no_se_prueba_el_orden():
    ctx = {"node_group": ["OTHER", "OTHER", "WALMART"],
           "extended_locations": [{}, {"identificador": "PUNTO AZUL"}, {"identificador": "WALMART CD"}]}
    assert "orden_cencosud" not in [r[0] for r in optimizer._relajaciones_aplicables(ctx)]
    ctx["node_group"][2] = "CENCOSUD"
    claves = [r[0] for r in optimizer._relajaciones_aplicables(ctx)]
    assert claves.index("orden_cencosud") < claves.index("ventanas"), "antes que los horarios, que lo taparían"


def test_un_retiro_en_punto_azul_no_activa_el_orden():
    ctx = {"node_group": ["OTHER", optimizer.GRUPO_RETIRO, "CENCOSUD"],
           "extended_locations": [{}, {"identificador": "PUNTO AZUL"}, {"identificador": "CENCOSUD CD"}]}
    assert not optimizer._hay_orden_de_cencosud(ctx)
