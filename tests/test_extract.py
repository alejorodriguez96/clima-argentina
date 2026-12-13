import pandas as pd
import pytest

from src.extract import validar_clima, CIUDADES


# ==========================================
# 1. VALIDAR DATOS DE LAS CINCO CIUDADES
# ==========================================

@pytest.mark.parametrize("ciudad", CIUDADES.keys())
def test_datos_validos(ciudad):

    df = pd.DataFrame({
        "ciudad": [ciudad],
        "time": ["2026-11-01 00:00"],
        "temperature_2m": [20.5],
        "relative_humidity_2m": [60]
    })

    assert validar_clima(df) is True


# ==========================================
# 2. VALIDAR HUMEDAD INVÁLIDA
# ==========================================

@pytest.mark.parametrize("ciudad", CIUDADES.keys())
def test_humedad_invalida(ciudad):

    df = pd.DataFrame({
        "ciudad": [ciudad],
        "time": ["2026-11-01 00:00"],
        "temperature_2m": [20.5],
        "relative_humidity_2m": [150]
    })

    with pytest.raises(ValueError, match="humedad"):
        validar_clima(df)


# ==========================================
# 3. VALIDAR REGISTROS DUPLICADOS
# ==========================================

def test_registros_duplicados():

    df = pd.DataFrame({
        "ciudad": ["Buenos Aires", "Buenos Aires"],
        "time": ["2026-11-01 00:00", "2026-11-01 00:00"],
        "temperature_2m": [20.5, 20.5],
        "relative_humidity_2m": [60, 60]
    })

    with pytest.raises(ValueError, match="duplicados"):
        validar_clima(df)


# ==========================================
# 4. VALIDAR DATAFRAME VACÍO
# ==========================================

def test_dataframe_vacio():

    df = pd.DataFrame({
        "ciudad": [],
        "time": [],
        "temperature_2m": [],
        "relative_humidity_2m": []
    })

    with pytest.raises(ValueError, match="vacío"):
        validar_clima(df)


# ==========================================
# 5. VALIDAR TEMPERATURA NO NUMÉRICA
# ==========================================

@pytest.mark.parametrize("ciudad", CIUDADES.keys())
def test_temperatura_no_numerica(ciudad):

    df = pd.DataFrame({
        "ciudad": [ciudad],
        "time": ["2026-11-01 00:00"],
        "temperature_2m": ["temperatura_invalida"],
        "relative_humidity_2m": [60]
    })

    with pytest.raises(ValueError, match="temperatura"):
        validar_clima(df)


# ==========================================
# 6. VALIDAR CIUDADES DIFERENTES
# ==========================================

def test_ciudades_diferentes_misma_hora():

    df = pd.DataFrame({
        "ciudad": list(CIUDADES.keys()),
        "time": ["2026-11-01 00:00"] * len(CIUDADES),
        "temperature_2m": [20.5, 22.0, 21.0, 18.5, 12.0],
        "relative_humidity_2m": [60, 55, 65, 40, 70]
    })

    assert validar_clima(df) is True