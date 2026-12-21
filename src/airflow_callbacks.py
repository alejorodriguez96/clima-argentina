"""Funciones para registrar errores de tareas de Apache Airflow.

Este módulo centraliza el diagnóstico de fallos
sin depender de conexiones a Redshift ni de dbt.
"""

import logging
from typing import Any

logger = logging.getLogger(__name__)


def registrar_fallo(context: dict[str, Any]) -> None:
    """Registra información de una tarea fallida.

    Args:
        context: Diccionario con el contexto de ejecución
            proporcionado por Apache Airflow.
    """
    tarea = context.get("task_instance")
    dag = context.get("dag")
    error = context.get("exception")

    logger.error(
        "Fallo en tarea=%s | dag=%s | run_id=%s | error=%s",
        tarea.task_id if tarea else "desconocida",
        dag.dag_id if dag else "desconocido",
        context.get("run_id", "desconocido"),
        type(error).__name__ if error else "desconocido",
    )