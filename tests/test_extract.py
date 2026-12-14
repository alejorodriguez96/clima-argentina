import pandas as pd
import pytest

from src.config import CIUDADES
from src.validators import validar_clima

# ==========================================
# DATOS DE PRUEBA
# ==========================================

@pytest.fixture
def df_valido():
    return pd.DataFrame({
        "ciudad": ["Buenos Aires"],
        "time": ["2026-11-01 00:00"],
        "temperature_2m": [20.5],
        "relative_humidity_2m": [60],
        "precipitation": [0.0],
        "wind_speed_10m": [10.0],
    })


# ==========================================
# 1. DATOS VALIDOS POR CIUDAD
# ==========================================

@pytest.mark.parametrize("ciudad", CIUDADES.keys())
def test_datos_validos(ciudad, df_valido):
    df_valido["ciudad"] = ciudad

    assert validar_clima(df_valido) is True


# ==========================================
# 2. HUMEDAD INVALIDA
# ==========================================

@pytest.mark.parametrize("ciudad", CIUDADES.keys())
def test_humedad_invalida(ciudad, df_valido):
    df_valido["ciudad"] = ciudad
    df_valido["relative_humidity_2m"] = 150

    with pytest.raises(ValueError, match="humedad"):
        validar_clima(df_valido)


# ==========================================
# 3. REGISTROS DUPLICADOS
# ==========================================

def test_registros_duplicados(df_valido):
    df = pd.concat([df_valido, df_valido], ignore_index=True)

    with pytest.raises(ValueError, match="duplicados"):
        validar_clima(df)


# ==========================================
# 4. DATAFRAME VACIO
# ==========================================

def test_dataframe_vacio(df_valido):
    df = df_valido.iloc[0:0]

    with pytest.raises(ValueError, match="vacio"):
        validar_clima(df)


# ==========================================
# 5. TEMPERATURA NO NUMERICA
# ==========================================

@pytest.mark.parametrize("ciudad", CIUDADES.keys())
def test_temperatura_no_numerica(ciudad, df_valido):
    df_valido["ciudad"] = ciudad
    df_valido["temperature_2m"] = "temperatura_invalida"

    with pytest.raises(ValueError, match="temperature_2m"):
        validar_clima(df_valido)


# ==========================================
# 6. CIUDADES DIFERENTES, MISMA HORA
# ==========================================

def test_ciudades_diferentes_misma_hora(df_valido):
    df = pd.concat(
        [df_valido.assign(ciudad=ciudad) for ciudad in CIUDADES],
        ignore_index=True,
    )

    assert validar_clima(df) is True


# ==========================================
# 7. TEMPERATURA FUERA DE RANGO
# ==========================================

@pytest.mark.parametrize("temperatura", [-60, 70])
def test_temperatura_fuera_de_rango(temperatura, df_valido):
    df_valido["temperature_2m"] = temperatura

    with pytest.raises(ValueError, match="temperaturas"):
        validar_clima(df_valido)


# ==========================================
# 8. PRECIPITACION NEGATIVA
# ==========================================

def test_precipitacion_negativa(df_valido):
    df_valido["precipitation"] = -1

    with pytest.raises(ValueError, match="precipitaciones"):
        validar_clima(df_valido)


# ==========================================
# 9. VIENTO NEGATIVO
# ==========================================

def test_viento_negativo(df_valido):
    df_valido["wind_speed_10m"] = -5

    with pytest.raises(ValueError, match="viento"):
        validar_clima(df_valido)


# ==========================================
# 10. FECHA INCORRECTA
# ==========================================

def test_fecha_incorrecta(df_valido):
    with pytest.raises(ValueError, match="otra fecha"):
        validar_clima(df_valido, fecha="2026-11-02")


# ==========================================
# 11. FECHA CORRECTA
# ==========================================

def test_fecha_correcta(df_valido):
    assert validar_clima(df_valido, fecha="2026-11-01") is True