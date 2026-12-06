import pandas as pd
import pytest

from src.extract import validar_clima


def test_datos_validos():

    df = pd.DataFrame({
        "ciudad": ["Buenos Aires"],
        "time": ["2026-11-01 00:00"],
        "temperature_2m": [20.5],
        "relative_humidity_2m": [60]
    })

    assert validar_clima(df) is True


def test_humedad_invalida():

    df = pd.DataFrame({
        "ciudad": ["Buenos Aires"],
        "time": ["2026-11-01 00:00"],
        "temperature_2m": [20.5],
        "relative_humidity_2m": [150]
    })

    with pytest.raises(ValueError):
        validar_clima(df)


def test_registros_duplicados():

    df = pd.DataFrame({
        "ciudad": ["Buenos Aires", "Buenos Aires"],
        "time": ["2026-11-01 00:00", "2026-11-01 00:00"],
        "temperature_2m": [20.5, 20.5],
        "relative_humidity_2m": [60, 60]
    })

    with pytest.raises(ValueError):
        validar_clima(df)

def test_dataframe_vacio():

    df = pd.DataFrame({
        "ciudad": [],
        "time": [],
        "temperature_2m": [],
        "relative_humidity_2m": []
    })

    with pytest.raises(ValueError, match="vacío"):
        validar_clima(df)