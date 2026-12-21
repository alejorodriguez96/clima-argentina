"""Tests para validar el cálculo de fechas del pipeline."""

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from src.fechas import obtener_fecha_procesamiento

ZONA = ZoneInfo("America/Argentina/Buenos_Aires")


# ==========================================
# 1. FECHA MANUAL VALIDA
# ==========================================

def test_fecha_manual() -> None:
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        "2026-12-12",
        fin
    )

    assert resultado == "2026-12-12"


# ==========================================
# 2. FECHA AUTOMATICA
# ==========================================

def test_fecha_automatica() -> None:
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        None,
        fin
    )

    assert resultado == "2026-12-13"


# ==========================================
# 3. FECHA VACIA
# ==========================================

def test_fecha_vacia() -> None:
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
def test_fecha_invalida(fecha: str) -> None:
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        obtener_fecha_procesamiento(fecha, fin)


# ==========================================
# 5. CAMBIO DE ZONA HORARIA
# ==========================================

def test_fecha_automatica_desde_utc() -> None:
    fin = datetime(
        2026, 12, 14, 15, 0,
        tzinfo=ZoneInfo("UTC")
    )

    resultado = obtener_fecha_procesamiento(
        None,
        fin
    )

    assert resultado == "2026-12-13"


# ==========================================
# 6. TIPO DE FECHA INVALIDO
# ==========================================

def test_fecha_tipo_invalido() -> None:
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    with pytest.raises(TypeError, match="YYYY-MM-DD"):
        obtener_fecha_procesamiento(
            20261212,  # type: ignore[arg-type]
            fin
        )


# ==========================================
# 7. RETRASO DE 1 DIA
# ==========================================

def test_retraso_un_dia() -> None:
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        None,
        fin,
        dias_retraso="1"
    )

    assert resultado == "2026-12-13"


# ==========================================
# 8. RETRASO DE 2 DIAS
# ==========================================

def test_retraso_dos_dias() -> None:
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        None,
        fin,
        dias_retraso="2"
    )

    assert resultado == "2026-12-12"


# ==========================================
# 9. FECHA MANUAL TIENE PRIORIDAD
# ==========================================

def test_fecha_manual_prioritaria() -> None:
    fin = datetime(2026, 12, 14, 12, 0, tzinfo=ZONA)

    resultado = obtener_fecha_procesamiento(
        "2026-12-10",
        fin,
        dias_retraso="2"
    )

    assert resultado == "2026-12-10"