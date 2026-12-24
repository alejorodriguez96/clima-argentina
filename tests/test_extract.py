import pandas as pd
import pytest

from src.config import CIUDADES
from src.validators import validar_clima

# ==========================================
# DATOS DE PRUEBA
# ==========================================

@pytest.fixture
def df_valido():
    horas = pd.date_range(
        start="2026-11-01",
        periods=24,
        freq="h",
    )

    return pd.DataFrame({
        "ciudad": ["Buenos Aires"] * 24,
        "time": horas,
        "temperature_2m": [20.5] * 24,
        "relative_humidity_2m": [60.0] * 24,
        "precipitation": [0.0] * 24,
        "wind_speed_10m": [10.0] * 24,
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
    df = pd.concat(
        [df_valido, df_valido.iloc[[0]]],
        ignore_index=True,
    )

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
# 6. CIUDADES DIFERENTES, MISMAS HORAS
# ==========================================

def test_ciudades_diferentes_misma_hora(df_valido):
    df = pd.concat(
        [
            df_valido.assign(ciudad=ciudad)
            for ciudad in CIUDADES
        ],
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
    assert validar_clima(
        df_valido,
        fecha="2026-11-01",
    ) is True


# ==========================================
# 12. MEDICIONES NULAS
# ==========================================

@pytest.mark.parametrize(
    "columna",
    [
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
    ],
)
def test_mediciones_nulas(columna, df_valido):
    df_valido[columna] = float("nan")

    with pytest.raises(ValueError, match="valores nulos"):
        validar_clima(df_valido)


# ==========================================
# 13. DIA INCOMPLETO
# ==========================================

def test_dia_incompleto(df_valido):
    df = df_valido.iloc[:23]

    with pytest.raises(ValueError, match="24 mediciones"):
        validar_clima(df)


# ==========================================
# 14. DIA CON MEDICIONES EXTRA
# ==========================================

def test_dia_con_mediciones_extra(df_valido):
    extra = df_valido.iloc[[0]].copy()
    extra["time"] = pd.Timestamp("2026-11-02 00:00")

    df = pd.concat(
        [df_valido, extra],
        ignore_index=True,
    )

    with pytest.raises(ValueError, match="24 mediciones"):
        validar_clima(df)

# ==========================================
# 15. HORA CON MINUTOS INCORRECTOS
# ==========================================

def test_hora_con_minutos_incorrectos(df_valido):
    df_valido.loc[8, "time"] = pd.Timestamp(
        "2026-11-01 08:30"
    )

    with pytest.raises(ValueError, match="horas exactas"):
        validar_clima(df_valido)


# ==========================================
# 16. HORA FALTANTE
# ==========================================

def test_hora_faltante(df_valido):
    df_valido.loc[8, "time"] = pd.Timestamp(
        "2026-11-01 09:00"
    )

    with pytest.raises(ValueError, match="duplicados"):
        validar_clima(df_valido)

# ==========================================
# 17. FALLA DURANTE LA EXTRACCION
# ==========================================

def test_no_guardar_parquet_si_falla_extraccion(
    monkeypatch,
    df_valido
):
    """Verifica que una falla impida guardar archivos Parquet."""

    from unittest.mock import Mock

    import requests

    from src.extract import ejecutar_pipeline

    mock_extraer = Mock()

    # Primera ciudad: respuesta correcta.
    mock_extraer.return_value = None

    def simular_extraccion(latitud, longitud, fecha):
        if mock_extraer.call_count > 1:
            raise requests.Timeout("Error simulado de Open-Meteo")

        return {
            "hourly": {
                columna: (
                    df_valido[columna].dt.strftime(
                        "%Y-%m-%dT%H:%M"
                    ).tolist()
                    if columna == "time"
                    else df_valido[columna].tolist()
                )
                for columna in df_valido.columns
                if columna != "ciudad"
            }
        }

    def extraer_simulado(latitud, longitud, fecha):
        mock_extraer()
        return simular_extraccion(latitud, longitud, fecha)

    mock_guardar = Mock()

    monkeypatch.setattr(
        "src.extract.extraer_clima",
        extraer_simulado
    )

    monkeypatch.setattr(
        "src.extract.guardar_parquet",
        mock_guardar
    )

    with pytest.raises(requests.Timeout):
        ejecutar_pipeline("2026-11-01")

    # No debe guardar archivos si falla una ciudad.
    mock_guardar.assert_not_called()

    # Verificar que se intentaron dos extracciones.
    assert mock_extraer.call_count == 2