"""Camiones grandes y locales que sólo los aceptan (04-12-2026).

Pedido del usuario: «hay camiones que se consideran grandes y otros no, segun
una variable true false que va en la tabla de camiones y locales que solo
aceptan camiones grandes. Implementa esa restriccion». Llegan en
`vehicle_grande` (bd_teruel: trucks.grande) y `locations[].solo_camiones_grandes`
(locations.solo_camiones_grandes). Decisiones del usuario: el retiro en un local
así también va en un camión grande; sin `vehicle_grande` la regla no se aplica.

Parte del payload real de data_input.json (4 locales, 2 camiones refrigerados).
Tottus CD (70) exige frío, pide 392 kg en 2,5 palets, abre de 06:00 a 09:00 y
queda a 100 min del packing; con la descarga recortada a 30 min, hay que llegar
antes de las 08:00.
"""
import os
import sys

import pytest

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import optimizer  # noqa: E402
from test_retiros import agregar_local, con_camiones, optimizar, payload_de_ejemplo, wenco  # noqa: E402
from test_varios_camiones import entregas_de, flota, local, marcar, walmart_cd  # noqa: E402

TOTTUS, JUMBO = 70, 106


@pytest.fixture
def payload():
    return flota(payload_de_ejemplo(), 1000, 4)


def solo_grandes(payload, *ids):
    for id_ in ids:
        local(payload, id_)["solo_camiones_grandes"] = True
    return payload


def grandes(payload, *valores):
    payload[0]["vehicle_grande"] = list(valores)
    return payload


def camiones_de(r, location_id):
    return {c for c, _ in entregas_de(r, location_id)}


# ── Sin el dato, o mal formado ──────────────────────────────────────────────

def test_sin_vehicle_grande_la_regla_no_se_aplica(payload):
    http, r = optimizar(solo_grandes(payload, TOTTUS))
    assert http == 200 and r["status"] == "success"
    assert "CAMIONES_GRANDES" not in {e["codigo"] for e in r["log"]["eventos"]}


def test_vehicle_grande_que_no_calza_con_la_flota_es_un_error_de_la_aplicacion(payload):
    http, r = optimizar(grandes(payload, True))
    assert http == 400 and r["error"] == "vehicle_grande no coincide con max_vehicles"


# ── La regla ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("flota_grande, camion", [((False, True), 1), ((True, False), 0)])
def test_un_local_que_solo_acepta_grandes_va_en_el_camion_grande(payload, flota_grande, camion):
    http, r = optimizar(grandes(solo_grandes(payload, TOTTUS), *flota_grande))
    assert http == 200 and r["status"] == "success"
    assert camiones_de(r, TOTTUS) == {camion}
    eventos = {e["codigo"]: e["mensaje"] for e in r["log"]["eventos"]}
    assert eventos["CAMIONES_GRANDES"] == "1 camión grande(s) de 2. Sólo aceptan camiones grandes: TOTTUS CD (ID 70)."


def test_sin_camion_grande_se_avisa_antes_de_calcular(payload):
    http, r = optimizar(grandes(solo_grandes(payload, TOTTUS), False, False))
    assert http == 400 and r["error_code"] == "SIN_CAMION_GRANDE"
    assert r["detalle"] == ["TOTTUS CD (ID 70): sólo acepta camiones grandes.", "Camiones grandes elegidos: 0 de 2."]
    assert r["sugerencias"][0] == "Elige un camión grande (si lo es, márcalo como grande en su ficha, en Camiones)."


def test_con_frio_hace_falta_un_camion_grande_y_refrigerado(payload):
    # El grande no es refrigerado y Tottus exige frío.
    payload[0]["vehicle_capacities"] = [2000, 2000]
    payload[0]["vehicle_free"] = [1, 0]
    http, r = optimizar(grandes(solo_grandes(payload, TOTTUS), False, True))
    assert http == 400 and r["error_code"] == "SIN_CAMION_GRANDE"
    assert r["detalle"][0] == ("TOTTUS CD (ID 70): sólo acepta camiones grandes y exige frío; "
                               "ningún camión elegido es grande y refrigerado.")


def test_la_carga_de_los_locales_de_grandes_no_cabe_en_los_grandes(payload):
    # Tottus (2,5 palets) y Jumbo 106 (1,5) en un solo camión grande de 3 palets.
    flota(payload, 1000, 3)
    http, r = optimizar(grandes(solo_grandes(payload, TOTTUS, JUMBO), True, False))
    assert http == 400 and r["error_code"] == "CAPACIDAD_GRANDES_INSUFICIENTE"
    assert r["detalle"] == ["Carga de esos locales: 820 kg y 4 palets.",
                            "Camiones grandes elegidos: 1, que llevan 1.000 kg y 3 palets."]


def test_cada_grupo_necesita_su_camion_grande(payload):
    # Walmart CD va solo: Tottus y Walmart, los dos sólo de grandes, con un grande de tres.
    agregar_local(payload, walmart_cd(), como=1)
    con_camiones(payload, 3)
    flota(payload, 1000, 5, ("04:00",) * 3)
    solo_grandes(payload, TOTTUS, 71)
    http, r = optimizar(grandes(payload, True, False, False))
    assert http == 400 and r["error_code"] == "GRANDES_INSUFICIENTES_POR_GRUPO"
    assert "El resto de los clientes: TOTTUS CD (ID 70)." in r["detalle"]
    assert "Walmart CD: WALMART CD (ID 71)." in r["detalle"]
    assert r["detalle"][-1] == "Hacen falta 2 camiones grandes. Camiones grandes elegidos: 1 de 3."
    assert r["sugerencias"][0] == "Selecciona 1 camión(es) grande(s) más."

    # Con dos grandes, cada grupo va en el suyo.
    http, r = optimizar(grandes(payload, True, True, False))
    assert http == 200 and r["status"] == "success"
    assert camiones_de(r, TOTTUS) | camiones_de(r, 71) <= {0, 1}
    assert camiones_de(r, TOTTUS).isdisjoint(camiones_de(r, 71))


def test_un_local_en_dos_camiones_los_usa_grandes(payload):
    # Tottus en 5 palets con camiones de 4: va en dos, y los dos tienen que ser grandes.
    con_camiones(payload, 3)
    flota(payload, 1000, 4, ("04:00",) * 3)
    local(payload, TOTTUS)["palets_en_suelo"] = 5
    marcar(solo_grandes(payload, TOTTUS), TOTTUS)
    http, r = optimizar(grandes(payload, True, True, False))
    assert http == 200 and r["status"] == "success"
    assert camiones_de(r, TOTTUS) == {0, 1}

    http, r = optimizar(grandes(payload, True, False, False))
    assert http == 400 and r["error_code"] == "NO_CABE_EN_DOS_CAMIONES"
    assert r["detalle"][0] == "TOTTUS CD (ID 70): 392 kg y 5 palets; el único camión grande elegido lleva 1.000 kg y 4 palets."


def test_el_retiro_en_un_local_de_grandes_va_en_un_camion_grande(payload):
    n = agregar_local(payload, dict(wenco(), solo_camiones_grandes=True), como=1)
    assert n == 5
    http, r = optimizar(grandes(payload, False, False))
    assert http == 200, "un retiro nunca impide la ruta"
    (fuera,) = r["retiros_sin_planificar"]
    assert fuera["motivo"] == ("sólo acepta camiones grandes y ningún camión grande pasa por ahí "
                               "ni queda libre para ir a retirar")

    http, r = optimizar(grandes(payload, False, True))
    assert http == 200 and r["retiros_sin_planificar"] == []
    (camion,) = {a["vehicle"] for a in r["assignments"] for t in a["trips"] for d in t["deliveries"]
                 if d["tipo"] == "retiro"}
    assert camion == 1


def test_si_el_grande_no_alcanza_a_llegar_el_motivo_lo_dice(payload):
    # El único grande sale 06:40 y llega a Tottus 08:20: hay que llegar antes de las 08:00.
    flota(payload, 1000, 4, ("04:00", "06:40"))
    http, r = optimizar(grandes(solo_grandes(payload, TOTTUS), False, True))
    assert http == 400 and r["error_code"] == "LOCALES_IMPOSIBLES"
    assert r["detalle"] == ["TOTTUS CD (ID 70): sólo acepta camiones grandes y solo 1 de los 2 camiones lo son: "
                            "no encaja dentro de sus tiempos."]
