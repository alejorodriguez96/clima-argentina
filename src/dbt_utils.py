"""Utilidades para interpretar respuestas del servicio dbt.

Permite detectar errores HTTP y de ejecución de dbt
sin depender directamente de Apache Airflow.
"""

from typing import Any

from requests import Response


def validar_respuesta_dbt(
    respuesta: Response,
) -> dict[str, Any]:
    """Valida la respuesta HTTP del servicio dbt.

    Args:
        respuesta: Objeto Response de requests.

    Returns:
        Diccionario con el resultado de dbt.

    Raises:
        RuntimeError: Si la respuesta no contiene JSON válido,
            el servicio devuelve un error HTTP o dbt falla.
        TypeError: Si el JSON recibido no es un diccionario.
    """
    try:
        resultado = respuesta.json()

    except ValueError as exc:
        raise RuntimeError(
            "El servicio dbt devolvio una respuesta no valida. "
            f"HTTP {respuesta.status_code}"
        ) from exc

    if not isinstance(resultado, dict):
        raise TypeError(
            "El servicio dbt devolvio un JSON inesperado. "
            f"HTTP {respuesta.status_code}"
        )

    if not respuesta.ok or resultado.get("success") is not True:
        detalle = (
            resultado.get("stderr")
            or resultado.get("error")
            or resultado.get("stdout")
            or "Error desconocido"
        )

        raise RuntimeError(
            f"Fallo dbt (HTTP {respuesta.status_code}): {detalle}"
        )

    return resultado