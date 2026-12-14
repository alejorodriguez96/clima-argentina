from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from src.fechas import obtener_fecha_procesamiento

ZONA = ZoneInfo("America/Argentina/Buenos_Aires")


# ==========================================
# 1. FECHA MANUAL VALIDA
# ==========================================

def test_fecha_manual():
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        "2026-12-12",
        fin
    )

    assert resultado == "2026-12-12"


# ==========================================
# 2. FECHA AUTOMATICA
# ==========================================

def test_fecha_automatica():
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        None,
        fin
    )

    assert resultado == "2026-12-13"


# ==========================================
# 3. FECHA VACIA
# ==========================================

def test_fecha_vacia():
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        "",
        fin
    )

    assert resultado == "2026-12-13"


# ==========================================
# 4. FORMATO INVALIDO
# ==========================================

@pytest.mark.parametrize(
    "fecha",
    [
        "12/12/2026",
        "2026-2-3",
        "2026-02-30",
    ],
)
def test_fecha_invalida(fecha):
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        obtener_fecha_procesamiento(fecha, fin)


# ==========================================
# 5. CAMBIO DE ZONA HORARIA
# ==========================================

def test_fecha_automatica_desde_utc():
    fin = datetime(
        2026, 12, 14, 15, 0,
        tzinfo=ZoneInfo("UTC")
    )

    resultado = obtener_fecha_procesamiento(
        None,
        fin
    )

    assert resultado == "2026-12-13"

def test_fecha_tipo_invalido():
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    with pytest.raises(TypeError, match="YYYY-MM-DD"):
        obtener_fecha_procesamiento(20261212, fin)

# ==========================================
# RETRASO DE 1 DIA
# ==========================================

def test_retraso_un_dia():
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        None,
        fin,
        dias_retraso="1"
    )

    assert resultado == "2026-12-13"


# ==========================================
# RETRASO DE 2 DIAS
# ==========================================

def test_retraso_dos_dias():
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        None,
        fin,
        dias_retraso="2"
    )

    assert resultado == "2026-12-12"


# ==========================================
# FECHA MANUAL TIENE PRIORIDAD
# ==========================================

def test_fecha_manual_prioritaria():
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        "2026-12-10",
        fin,
        dias_retraso="2"
    )

    assert resultado == "2026-12-10"