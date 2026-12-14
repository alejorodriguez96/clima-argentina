"""Tests del manejo de respuestas HTTP del servicio dbt."""

from unittest.mock import Mock

import pytest

from src.dbt_utils import validar_respuesta_dbt


def test_dbt_exitoso():
    """Comprueba una ejecución exitosa de dbt."""
    respuesta = Mock()
    respuesta.status_code = 200
    respuesta.ok = True
    respuesta.json.return_value = {
        "success": True,
        "stdout": "Completed successfully",
    }

    resultado = validar_respuesta_dbt(respuesta)

    assert resultado["success"] is True


def test_dbt_error_http_500():
    """Comprueba que se informe el error real de dbt."""
    respuesta = Mock()
    respuesta.status_code = 500
    respuesta.ok = False
    respuesta.json.return_value = {
        "success": False,
        "stderr": "Error de compilacion SQL",
    }

    with pytest.raises(RuntimeError, match="Error de compilacion SQL"):
        validar_respuesta_dbt(respuesta)


def test_dbt_json_invalido():
    """Comprueba el manejo de respuestas JSON inválidas."""
    respuesta = Mock()
    respuesta.status_code = 500
    respuesta.json.side_effect = ValueError("JSON invalido")

    with pytest.raises(RuntimeError, match="respuesta no valida"):
        validar_respuesta_dbt(respuesta)


def test_dbt_estructura_incorrecta():
    """Comprueba el rechazo de respuestas con estructura incorrecta."""
    respuesta = Mock()
    respuesta.status_code = 200
    respuesta.json.return_value = ["resultado inesperado"]

    with pytest.raises(TypeError, match="JSON inesperado"):
        validar_respuesta_dbt(respuesta)