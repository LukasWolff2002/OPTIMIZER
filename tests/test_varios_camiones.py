"""Locales que pueden recibir más de un camión (02-12-2026).

Pedido del usuario: «Un local puede ser repartido por dos camiones. En ese caso
hay que indicar cual local se puede repartir por uno o mas camiones». Cada local
trae `varios_camiones` (bd_teruel: locations.varios_camiones). Decisiones del
usuario:
  · marcado, su carga se puede repartir cuando eso arma mejores rutas, aunque
    quepa en un camión, y en DOS camiones a lo más;
  · sin marcar, va entera en un camión; si no cabe en ninguno de los elegidos,
    se avisa antes de calcular (antes se partía sola, sin avisar).

Parte del payload real de data_input.json (4 locales, 2 camiones). Tottus CD
(70) pide 50 cajas de 3,92 kg de cada uno de sus dos productos: 392 kg.
"""
import os
import sys

import pytest

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import optimizer  # noqa: E402
from test_retiros import agregar_local, con_camiones, optimizar, payload_de_ejemplo  # noqa: E402

TOTTUS = 70


@pytest.fixture
def payload():
    return payload_de_ejemplo()


def local(payload, id_):
    return next(l for l in payload[0]["locations"] if l["id"] == id_)


def marcar(payload, *ids):
    for id_ in ids:
        local(payload, id_)["varios_camiones"] = True
    return payload


def flota(payload, kg, palets, salidas=("04:00", "04:00")):
    datos = payload[0]
    datos["vehicle_capacities"] = [kg] * datos["max_vehicles"]
    datos["vehicle_palets"] = [palets] * datos["max_vehicles"]
    datos["vehicle_departure_times"] = list(salidas)[: datos["max_vehicles"]]
    return payload


def entregas_de(r, location_id):
    """[(camión, entrega)] de un local, en todos los viajes."""
    return [(a["vehicle"], d) for a in r["assignments"] for t in a["trips"] for d in t["deliveries"]
            if d["location_id"] == location_id and d["tipo"] == "entrega"]


def cajas(entrega):
    return {str(x["product_id"]): x["units"] for x in entrega["products_detail"]}


# ── Las ayudas ──────────────────────────────────────────────────────────────

def test_en_cuantas_partes_va_un_local_que_puede_recibir_dos_camiones():
    assert optimizer._cuantas_partes(5, 392, 700) == 5, "una por palet"
    assert optimizer._cuantas_partes(2.5, 392, 700) == 3, "medio palet ocupa un lugar"
    assert optimizer._cuantas_partes(1, 392, 700) == 1, "un palet no se parte"
    assert optimizer._cuantas_partes(1, 900, 700) == 2, "salvo que pase de los kilos del camión más grande"
    assert optimizer._cuantas_partes(0, 392, 700) == 2, "sin palets, en dos mitades"
    assert optimizer._cuantas_partes(40, 392, 700) == optimizer.MAXIMO_DE_PARTES


def test_las_cajas_se_reparten_enteras_y_parejas():
    demanda, pesos = {"253": 196.0, "240": 196.0}, {"253": 3.92, "240": 3.92}
    partes = optimizer._repartir_en_partes(demanda, pesos, 3)
    cajas_por_parte = [{p: round(kg / 3.92) for p, kg in parte.items()} for parte in partes]
    assert [c["240"] for c in cajas_por_parte] == [17, 17, 16]
    assert [c["253"] for c in cajas_por_parte] == [16, 17, 17], "el sobrante de cada producto cae en otra parte"
    assert [sum(c.values()) for c in cajas_por_parte] == [33, 34, 33]
    assert sum(kg for parte in partes for kg in parte.values()) == pytest.approx(392.0)
    sin_peso = optimizer._repartir_en_partes({"9": 10.0}, {}, 4)
    assert [p["9"] for p in sin_peso] == [2.5] * 4, "sin peso por caja, en kilos iguales"
    extra = optimizer._repartir_en_partes({"extra": 12.5, "9": 10.0}, {}, 2)
    assert [p.get("extra") for p in extra] == [12.5, None], "la carga extra va entera en la primera parte"


# ── Sin marcar: como siempre, y si no cabe, se avisa ────────────────────────

def test_sin_marcar_cada_local_va_entero_en_un_camion(payload):
    http, r = optimizar(payload)
    assert http == 200 and r["status"] == "success"
    (camion, tottus), = entregas_de(r, TOTTUS)
    assert "partes" not in tottus and "reparto" not in tottus
    assert r["meta"]["varios_camiones"] == {"marcados": 0, "en_dos_camiones": []}


def test_sin_marcar_si_no_cabe_en_ningun_camion_se_avisa_antes_de_calcular(payload):
    local(payload, TOTTUS)["palets_en_suelo"] = 5
    http, r = optimizar(flota(payload, 1000, 4))
    assert http == 400 and r["error_code"] == "NO_CABE_EN_UN_CAMION"
    assert r["detalle"] == ["TOTTUS CD (ID 70): 392 kg y 5 palets; el camión más grande lleva 1.000 kg y 4 palets."]
    assert r["sugerencias"][0].startswith("Si el local puede recibir dos camiones, activa «Hasta 2 camiones» en ese local")


def test_sin_marcar_tampoco_se_parte_por_kilos_como_antes(payload):
    # Tres camiones de 400 kg: la flota alcanza (1.200 kg), pero Jumbo 106 pide 428 kg.
    con_camiones(payload, 3)
    http, r = optimizar(flota(payload, 400, 9, ("04:00",) * 3))
    assert http == 400 and r["error_code"] == "NO_CABE_EN_UN_CAMION"
    assert r["detalle"] == ["JUMBO LOCAL (ID 106): 428 kg y 1,5 palets; el camión más grande lleva 400 kg y 9 palets."]


# ── Marcado ─────────────────────────────────────────────────────────────────

def test_marcado_y_cabe_en_uno_queda_en_un_camion_como_una_sola_entrega(payload):
    http, r = optimizar(marcar(payload, TOTTUS))
    assert http == 200 and r["status"] == "success"
    (camion, tottus), = entregas_de(r, TOTTUS)
    assert tottus["partes"] == 3, "2,5 palets van en 3 partes, juntas otra vez en la respuesta"
    assert "reparto" not in tottus
    assert (tottus["totals"]["kg"], tottus["totals"]["palets"]) == (392.0, 2.5)
    assert cajas(tottus) == {"253": 50.0, "240": 50.0}
    assert sum(1 for t in r["assignments"] for v in t["trips"] for n in v["route"] if n == TOTTUS) == 1
    assert r["totals"]["total_stops"] == 4, "las partes en el mismo camión son una parada"
    assert r["meta"]["varios_camiones"] == {"marcados": 1, "en_dos_camiones": []}


def test_marcado_y_no_cabe_en_uno_va_en_dos_camiones_con_las_cajas_enteras(payload):
    local(payload, TOTTUS)["palets_en_suelo"] = 5
    http, r = optimizar(marcar(flota(payload, 1000, 4), TOTTUS))
    assert http == 200 and r["status"] == "success"
    entregas = entregas_de(r, TOTTUS)
    assert len(entregas) == 2 and len({c for c, _ in entregas}) == 2, "una entrega en cada camión"
    assert sum(d["totals"]["palets"] for _, d in entregas) == 5
    assert sum(d["totals"]["kg"] for _, d in entregas) == pytest.approx(392.0)
    for producto in ("253", "240"):
        unidades = [cajas(d)[producto] for _, d in entregas]
        assert all(float(u).is_integer() for u in unidades) and sum(unidades) == 50
    for camion, d in entregas:
        assert d["reparto"]["camiones"] == 2
        assert d["reparto"]["otros_vehiculos"] == [c for c, _ in entregas if c != camion]
        assert (d["reparto"]["kg_total"], d["reparto"]["palets_total"]) == (392.0, 5.0)
    (repartido,) = r["meta"]["varios_camiones"]["en_dos_camiones"]
    assert (repartido["location_id"], repartido["camiones"]) == (TOTTUS, 2)
    assert r["totals"]["total_kg"] == pytest.approx(1088.34), "lo repartido no cambia lo entregado"
    eventos = {e["codigo"]: e["mensaje"] for e in r["log"]["eventos"]}
    assert eventos["LOCALES_EN_DOS_CAMIONES"] == "Van en dos camiones: TOTTUS CD (ID 70)."


def test_marcado_a_lo_mas_en_dos_camiones(payload):
    # Tres camiones de 2 palets: Tottus (5 palets) necesitaría tres.
    con_camiones(payload, 3)
    local(payload, TOTTUS)["palets_en_suelo"] = 5
    http, r = optimizar(marcar(flota(payload, 1000, 2, ("04:00",) * 3), TOTTUS))
    assert http == 400 and r["error_code"] == "NO_CABE_EN_DOS_CAMIONES"
    assert r["detalle"][0] == "TOTTUS CD (ID 70): 392 kg y 5 palets; los dos camiones más grandes llevan 2.000 kg y 4 palets."

    # Con tres camiones de 3 palets cabe en dos, y no usa el tercero para Tottus.
    payload = payload_de_ejemplo()
    con_camiones(payload, 3)
    local(payload, TOTTUS)["palets_en_suelo"] = 5
    http, r = optimizar(marcar(flota(payload, 1000, 3, ("04:00",) * 3), TOTTUS))
    assert http == 200 and r["status"] == "success"
    assert len({c for c, _ in entregas_de(r, TOTTUS)}) == 2


def walmart_cd():
    """Walmart CD: exige frío y va solo en su camión (grupo exclusivo)."""
    return {"id": 71, "lat": -33.45, "lng": -70.8, "identificador": "WALMART CD",
            "demanda": {"253": 39.2}, "precios": {"253": 10000.0}, "pesos": {"253": 3.92}, "unidades": {"253": 10},
            "wait_minutes": 30.0, "palets_en_suelo": 1, "open_time": "06:00", "close_time": "12:00",
            "opening_gap": 20, "closing_gap": 30}


def test_el_local_en_dos_camiones_ocupa_dos_camiones_de_su_grupo(payload):
    # Walmart CD va solo en su camión (grupo exclusivo) y cada camión hace un
    # viaje: Tottus en dos camiones + Walmart son tres. Con dos, se avisa antes
    # de calcular (antes: «no encaja junto con el resto de las paradas»).
    agregar_local(payload, walmart_cd(), como=1)
    local(payload, TOTTUS)["palets_en_suelo"] = 6
    http, r = optimizar(marcar(flota(payload, 1000, 5), TOTTUS))
    assert http == 400 and r["error_code"] == "GRUPOS_EXCEDEN_CAMIONES"
    assert r["diagnostico"]["problemas"] == ["GRUPOS_EXCEDEN_CAMIONES"], "los dos son refrigerados: el frío no lo repite"
    assert r["detalle"][0] == ("TOTTUS CD (ID 70) no cabe en un camión (392 kg y 6 palets; el camión más grande lleva "
                               "1.000 kg y 5 palets): va en dos.")
    assert "El resto de los locales: 2 camión(es)." in r["detalle"]
    assert "Walmart CD: 1 camión(es)." in r["detalle"]
    assert r["detalle"][-1] == "Hacen falta 3 camiones. Camiones seleccionados: 2."
    assert r["sugerencias"][0] == "Selecciona al menos 3 camiones."

    # Con tres: Tottus en dos y Walmart solo en el tercero.
    con_camiones(payload, 3)
    http, r = optimizar(flota(payload, 1000, 5, ("04:00",) * 3))
    assert http == 200 and r["status"] == "success"
    camiones_tottus = {c for c, _ in entregas_de(r, TOTTUS)}
    (camion_walmart, _), = entregas_de(r, 71)
    assert len(camiones_tottus) == 2 and camion_walmart not in camiones_tottus


def test_un_local_que_exige_frio_cuenta_solo_los_refrigerados(payload):
    # Tottus CD exige frío: un camión sin frío no le sirve, aunque sea grande.
    local(payload, TOTTUS)["palets_en_suelo"] = 5
    flota(marcar(payload, TOTTUS), 1000, 4)
    payload[0]["vehicle_capacities"] = [2000, 1000]
    payload[0]["vehicle_free"] = [1, 0]
    http, r = optimizar(payload)
    assert http == 400 and r["error_code"] == "NO_CABE_EN_DOS_CAMIONES"
    assert r["detalle"][0] == "TOTTUS CD (ID 70): 392 kg y 5 palets; el único refrigerado elegido lleva 2.000 kg y 4 palets."

    # Dos refrigerados y uno sin frío: Tottus en dos refrigerados + Walmart CD
    # (frío, va solo) son tres refrigerados. Los camiones alcanzan; el frío no.
    payload = payload_de_ejemplo()
    agregar_local(payload, walmart_cd(), como=1)
    con_camiones(payload, 3)
    local(payload, TOTTUS)["palets_en_suelo"] = 6
    flota(marcar(payload, TOTTUS), 1000, 5, ("04:00",) * 3)
    payload[0]["vehicle_free"] = [1, 1, 0]
    http, r = optimizar(payload)
    assert http == 400 and r["error_code"] == "REFRIGERADOS_INSUFICIENTES_POR_GRUPO"
    assert r["detalle"][0] == ("TOTTUS CD (ID 70) no cabe en un camión (392 kg y 6 palets; el refrigerado más grande "
                               "lleva 1.000 kg y 5 palets): va en dos refrigerados.")
    assert "El resto de los clientes: 2 refrigerado(s)." in r["detalle"]
    assert r["detalle"][-1] == "Hacen falta 3 refrigerados. Refrigerados seleccionados: 2 de 3 camiones."
    assert r["sugerencias"][0] == "Selecciona 1 camión(es) refrigerado(s) más."
