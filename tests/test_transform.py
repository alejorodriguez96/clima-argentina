import pandas as pd

from src.extract import transformar_clima

# ==========================================
# 1. VALIDAR TRANSFORMACION
# ==========================================

def test_transformar_clima():

    # Simular respuesta de Open-Meteo
    data = {
        "hourly": {
            "time": [
                "2026-11-01T00:00",
                "2026-11-01T01:00"
            ],
            "temperature_2m": [20.5, 21.0],
            "relative_humidity_2m": [60, 65],
            "precipitation": [0.0, 0.2],
            "wind_speed_10m": [10.0, 12.0]
        }
    }

    # Ejecutar transformacion
    df = transformar_clima(
        data,
        "Buenos Aires"
    )

    # Validar resultados
    assert len(df) == 2

    assert (df["ciudad"] == "Buenos Aires").all()

    assert pd.api.types.is_datetime64_any_dtype(
        df["time"]
    )

    assert df["temperature_2m"].tolist() == [20.5, 21.0]

    assert df["precipitation"].tolist() == [0.0, 0.2]


# ==========================================
# 2. VALIDAR CIUDAD DIFERENTE
# ==========================================

def test_transformar_clima_otra_ciudad():

    data = {
        "hourly": {
            "time": ["2026-11-01T00:00"],
            "temperature_2m": [15.0],
            "relative_humidity_2m": [70],
            "precipitation": [0.0],
            "wind_speed_10m": [8.0]
        }
    }

    df = transformar_clima(
        data,
        "Bariloche"
    )

    assert df["ciudad"].iloc[0] == "Bariloche"
    assert df["temperature_2m"].iloc[0] == 15.0