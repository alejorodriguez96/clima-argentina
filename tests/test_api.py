from unittest.mock import Mock, patch

import pytest
import requests

from src.extract import URL, extraer_clima

# ==========================================
# 1. EXTRACCION EXITOSA
# ==========================================

@patch("src.extract.requests.get")
def test_extraer_clima_exitoso(mock_get):

    respuesta_simulada = {
        "hourly": {
            "time": ["2026-11-01T00:00"],
            "temperature_2m": [20.5],
            "relative_humidity_2m": [60],
            "precipitation": [0.0],
            "wind_speed_10m": [10.0],
        }
    }

    mock_response = Mock()
    mock_response.json.return_value = respuesta_simulada
    mock_get.return_value = mock_response

    resultado = extraer_clima(
        -34.60,
        -58.38,
        "2026-11-01"
    )

    assert resultado == respuesta_simulada

    mock_get.assert_called_once()

    args, kwargs = mock_get.call_args

    assert args[0] == URL
    assert kwargs["params"]["latitude"] == -34.60
    assert kwargs["params"]["longitude"] == -58.38
    assert kwargs["params"]["start_date"] == "2026-11-01"
    assert kwargs["params"]["end_date"] == "2026-11-01"
    assert kwargs["params"]["timezone"] == (
        "America/Argentina/Buenos_Aires"
    )
    assert kwargs["timeout"] == 30

    mock_response.raise_for_status.assert_called_once()


# ==========================================
# 2. ERROR HTTP
# ==========================================

@patch("src.extract.requests.get")
def test_extraer_clima_error_http(mock_get):

    mock_response = Mock()
    mock_response.raise_for_status.side_effect = (
        requests.HTTPError("Error HTTP 500")
    )

    mock_get.return_value = mock_response

    with pytest.raises(requests.HTTPError):
        extraer_clima(
            -34.60,
            -58.38,
            "2026-11-01"
        )


# ==========================================
# 3. TIMEOUT
# ==========================================

@patch("src.extract.requests.get")
def test_extraer_clima_timeout(mock_get):

    mock_get.side_effect = requests.Timeout(
        "La API no respondio"
    )

    with pytest.raises(requests.Timeout):
        extraer_clima(
            -34.60,
            -58.38,
            "2026-11-01"
        )