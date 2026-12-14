"""Tests del callback de errores de Airflow."""

from unittest.mock import MagicMock

from src.airflow_callbacks import registrar_fallo


def test_registrar_fallo(caplog):
    """Verifica que el callback registre los datos del fallo."""

    tarea = MagicMock()
    tarea.task_id = "ejecutar_dbt"

    dag = MagicMock()
    dag.dag_id = "clima_argentina"

    context = {
        "task_instance": tarea,
        "dag": dag,
        "run_id": "manual_test",
        "exception": RuntimeError("Error simulado"),
    }

    registrar_fallo(context)

    assert "ejecutar_dbt" in caplog.text
    assert "clima_argentina" in caplog.text
    assert "manual_test" in caplog.text
    assert "RuntimeError" in caplog.text

    # No debe registrar el mensaje completo de la excepción
    assert "Error simulado" not in caplog.text