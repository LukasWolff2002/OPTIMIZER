"""Camiones grandes y locales que sólo aceptan camiones chicos.

Pedido del usuario (04-12-2026): «hay camiones que se consideran grandes y otros
no, segun una variable true false que va en la tabla de camiones». El 07-12-2026
corrigió la regla del local: «Un local que permite camiones grandes tambien
debe permitir camiones chicos, pero un local que no permite camiones grandes,
solo permite camiones chicos». Llegan en `vehicle_grande` (bd_teruel:
trucks.grande) y `locations[].solo_camiones_chicos`
(locations.solo_camiones_chicos). Decisiones del usuario: un camión chico va a
cualquier local; el retiro en un local que sólo acepta chicos también va en uno
chico; sin `vehicle_grande` la regla no se aplica.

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


def solo_chicos(payload, *ids):
    for id_ in ids:
        local(payload, id_)["solo_camiones_chicos"] = True
    return payload


def grandes(payload, *valores):
    payload[0]["vehicle_grande"] = list(valores)
    return payload


def camiones_de(r, location_id):
    return {c for c, _ in entregas_de(r, location_id)}


def codigos(r):
    return {e["codigo"] for e in r["log"]["eventos"]}


# ── Sin el dato, o mal formado ──────────────────────────────────────────────

def test_sin_vehicle_grande_la_regla_no_se_aplica(payload):
    http, r = optimizar(solo_chicos(payload, TOTTUS))
    assert http == 200 and r["status"] == "success"
    assert "CAMIONES_CHICOS" not in codigos(r)


def test_vehicle_grande_que_no_calza_con_la_flota_es_un_error_de_la_aplicacion(payload):
    http, r = optimizar(grandes(payload, True))
    assert http == 400 and r["error"] == "vehicle_grande no coincide con max_vehicles"


def test_la_marca_del_04_12_ya_no_se_lee(payload):
    # «Sólo acepta camiones grandes» fue un malentendido: con todos chicos, la ruta sale igual.
    local(payload, TOTTUS)["solo_camiones_grandes"] = True
    http, r = optimizar(grandes(payload, False, False))
    assert http == 200 and r["status"] == "success"
    assert camiones_de(r, TOTTUS)


# ── La regla ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("flota_grande", [(True, True), (False, False), (True, False)])
def test_un_local_sin_marca_acepta_camiones_grandes_y_chicos(payload, flota_grande):
    http, r = optimizar(grandes(payload, *flota_grande))
    assert http == 200 and r["status"] == "success"
    assert camiones_de(r, TOTTUS) and camiones_de(r, JUMBO)
    assert "CAMIONES_CHICOS" not in codigos(r)


@pytest.mark.parametrize("flota_grande, camion", [((True, False), 1), ((False, True), 0)])
def test_un_local_que_solo_acepta_chicos_va_en_el_camion_chico(payload, flota_grande, camion):
    http, r = optimizar(grandes(solo_chicos(payload, TOTTUS), *flota_grande))
    assert http == 200 and r["status"] == "success"
    assert camiones_de(r, TOTTUS) == {camion}
    eventos = {e["codigo"]: e["mensaje"] for e in r["log"]["eventos"]}
    assert eventos["CAMIONES_CHICOS"] == "1 camión chico(s) de 2. Sólo aceptan camiones chicos: TOTTUS CD (ID 70)."


def test_un_local_de_chicos_con_todos_los_camiones_chicos(payload):
    http, r = optimizar(grandes(solo_chicos(payload, TOTTUS), False, False))
    assert http == 200 and r["status"] == "success"
    assert camiones_de(r, TOTTUS)


def test_sin_camion_chico_se_avisa_antes_de_calcular(payload):
    http, r = optimizar(grandes(solo_chicos(payload, TOTTUS), True, True))
    assert http == 400 and r["error_code"] == "SIN_CAMION_CHICO"
    assert r["detalle"] == ["TOTTUS CD (ID 70): sólo acepta camiones chicos.", "Camiones chicos elegidos: 0 de 2."]
    assert r["sugerencias"][0] == "Elige un camión chico (uno que no esté marcado como grande en Camiones)."


def test_con_frio_hace_falta_un_camion_chico_y_refrigerado(payload):
    # El chico no es refrigerado y Tottus exige frío.
    payload[0]["vehicle_capacities"] = [2000, 2000]
    payload[0]["vehicle_free"] = [1, 0]
    http, r = optimizar(grandes(solo_chicos(payload, TOTTUS), True, False))
    assert http == 400 and r["error_code"] == "SIN_CAMION_CHICO"
    assert r["detalle"][0] == ("TOTTUS CD (ID 70): sólo acepta camiones chicos y exige frío; "
                               "ningún camión elegido es chico y refrigerado.")


def test_la_carga_de_los_locales_de_chicos_no_cabe_en_los_chicos(payload):
    # Tottus (2,5 palets) y Jumbo 106 (1,5) en un solo camión chico de 3 palets.
    flota(payload, 1000, 3)
    http, r = optimizar(grandes(solo_chicos(payload, TOTTUS, JUMBO), False, True))
    assert http == 400 and r["error_code"] == "CAPACIDAD_CHICOS_INSUFICIENTE"
    assert r["detalle"] == ["Carga de esos locales: 820 kg y 4 palets.",
                            "Camiones chicos elegidos: 1, que llevan 1.000 kg y 3 palets."]


def test_cada_grupo_necesita_su_camion_chico(payload):
    # Walmart CD va solo: Tottus y Walmart, los dos sólo de chicos, con un chico de tres.
    agregar_local(payload, walmart_cd(), como=1)
    con_camiones(payload, 3)
    flota(payload, 1000, 5, ("04:00",) * 3)
    solo_chicos(payload, TOTTUS, 71)
    http, r = optimizar(grandes(payload, False, True, True))
    assert http == 400 and r["error_code"] == "CHICOS_INSUFICIENTES_POR_GRUPO"
    assert "El resto de los clientes: TOTTUS CD (ID 70)." in r["detalle"]
    assert "Walmart CD: WALMART CD (ID 71)." in r["detalle"]
    assert r["detalle"][-1] == "Hacen falta 2 camiones chicos. Camiones chicos elegidos: 1 de 3."
    assert r["sugerencias"][0] == "Selecciona 1 camión(es) chico(s) más."

    # Con dos chicos, cada grupo va en el suyo.
    http, r = optimizar(grandes(payload, False, False, True))
    assert http == 200 and r["status"] == "success"
    assert camiones_de(r, TOTTUS) | camiones_de(r, 71) <= {0, 1}
    assert camiones_de(r, TOTTUS).isdisjoint(camiones_de(r, 71))


def test_un_local_en_dos_camiones_los_usa_chicos(payload):
    # Tottus en 5 palets con camiones de 4: va en dos, y los dos tienen que ser chicos.
    con_camiones(payload, 3)
    flota(payload, 1000, 4, ("04:00",) * 3)
    local(payload, TOTTUS)["palets_en_suelo"] = 5
    marcar(solo_chicos(payload, TOTTUS), TOTTUS)
    http, r = optimizar(grandes(payload, False, False, True))
    assert http == 200 and r["status"] == "success"
    assert camiones_de(r, TOTTUS) == {0, 1}

    http, r = optimizar(grandes(payload, False, True, True))
    assert http == 400 and r["error_code"] == "NO_CABE_EN_DOS_CAMIONES"
    assert r["detalle"][0] == "TOTTUS CD (ID 70): 392 kg y 5 palets; el único camión chico elegido lleva 1.000 kg y 4 palets."
    assert ("Un local que sólo acepta camiones chicos no puede ir en uno grande: "
            "elige un camión chico de más capacidad.") in r["sugerencias"]


def test_no_cabe_en_el_chico_de_mas_capacidad(payload):
    # Tottus en 5 palets, sin poder repartirse: el chico lleva 4 y el grande 6, que no le sirve.
    payload[0]["vehicle_palets"] = [4, 6]
    local(payload, TOTTUS)["palets_en_suelo"] = 5
    http, r = optimizar(grandes(solo_chicos(payload, TOTTUS), False, True))
    assert http == 400 and r["error_code"] == "NO_CABE_EN_UN_CAMION"
    assert r["detalle"][0] == "TOTTUS CD (ID 70): 392 kg y 5 palets; el único camión chico elegido lleva 1.000 kg y 4 palets."
    assert any(s.startswith("Un local que sólo acepta camiones chicos no puede ir en uno grande")
               for s in r["sugerencias"])

    # Sin la marca, el grande le sirve.
    local(payload, TOTTUS)["solo_camiones_chicos"] = False
    http, r = optimizar(payload)
    assert http == 200 and camiones_de(r, TOTTUS) == {1}


def test_el_retiro_en_un_local_de_chicos_va_en_un_camion_chico(payload):
    n = agregar_local(payload, dict(wenco(), solo_camiones_chicos=True), como=1)
    assert n == 5
    http, r = optimizar(grandes(payload, True, True))
    assert http == 200, "un retiro nunca impide la ruta"
    (fuera,) = r["retiros_sin_planificar"]
    assert fuera["motivo"] == ("sólo acepta camiones chicos y ningún camión chico pasa por ahí "
                               "ni queda libre para ir a retirar")

    http, r = optimizar(grandes(payload, True, False))
    assert http == 200 and r["retiros_sin_planificar"] == []
    (camion,) = {a["vehicle"] for a in r["assignments"] for t in a["trips"] for d in t["deliveries"]
                 if d["tipo"] == "retiro"}
    assert camion == 1


def test_si_el_chico_no_alcanza_a_llegar_el_motivo_lo_dice(payload):
    # El único chico sale 06:40 y llega a Tottus 08:20: hay que llegar antes de las 08:00.
    flota(payload, 1000, 4, ("04:00", "06:40"))
    http, r = optimizar(grandes(solo_chicos(payload, TOTTUS), True, False))
    assert http == 400 and r["error_code"] == "LOCALES_IMPOSIBLES"
    # Desde el 17-12-2026 además se prueba qué regla lo deja fuera (test_diagnostico.py).
    assert r["error"] == ("No se puede armar la ruta porque 1 local queda fuera de alcance: lo impide la regla "
                          "de que algunos locales sólo aceptan camiones chicos.")
    assert r["detalle"] == ["TOTTUS CD (ID 70): sólo acepta camiones chicos y solo 1 de los 2 camiones lo son: "
                            "no encaja dentro de sus tiempos.",
                            "Se probó armar la ruta sin la regla de que algunos locales sólo aceptan camiones "
                            "chicos, con todo lo demás igual, y ahí sí sale."]
    assert r["diagnostico"]["restriccion_que_bloquea"] == "camion_chico"
