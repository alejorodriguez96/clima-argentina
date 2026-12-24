"""Orquestación del pipeline meteorológico mediante Apache Airflow.

Este DAG ejecuta la extracción, validación y carga de datos
meteorológicos en Redshift y las transformaciones con dbt.

Permite ejecuciones programadas y reprocesamientos manuales.
"""

import logging
import os
from datetime import datetime, timedelta
from typing import Any

import requests
from airflow.sdk import (
    Param,
    Variable,
    dag,
    get_current_context,
    task,
)

from src.airflow_callbacks import registrar_fallo
from src.dbt_utils import validar_respuesta_dbt
from src.fechas import ZONA_ARGENTINA, obtener_fecha_procesamiento

# ==========================================
# CONFIGURACION
# ==========================================

logger = logging.getLogger(__name__)


# ==========================================
# DAG
# ==========================================

@dag(
    dag_id="clima_argentina",
    schedule="0 12 * * *",
    start_date=datetime(
        2026, 11, 1,
        tzinfo=ZONA_ARGENTINA
    ),
    catchup=False,
    max_active_runs=1,
    tags=["clima", "argentina"],
    doc_md="""
    # Clima Argentina

    Pipeline de datos meteorológicos históricos.

    ## Etapas

    1. **procesar_clima:** extrae datos de Open-Meteo,
    valida las mediciones y genera archivos Parquet.

    2. **cargar_redshift:** carga los datos validados
    en Amazon Redshift mediante una transacción.

    3. **ejecutar_dbt:** construye los modelos analíticos
    y ejecuta los tests de calidad.

    ## Configuración

    - Ejecución automática diaria a las 12:00 (Argentina).
    - Fecha manual mediante el parámetro `fecha`.
    - Retraso configurable mediante `CLIMA_DIAS_RETRASO`.
    - Reprocesamiento idempotente por fecha.
    """,
    params={
        "fecha": Param(
            None,
            type=["null", "string"],
            description=(
                "Fecha meteorologica a procesar "
                "en formato YYYY-MM-DD. "
                "Dejar vacio para usar el calculo automatico."
            ),
        )
    },
)
def clima_argentina() -> None:
    """Define las tareas y dependencias del pipeline meteorológico.

    Organiza la extracción, la carga a Redshift y la ejecución
    de dbt mediante tareas secuenciales de Airflow.
    """
    # ==========================================
    # TAREA 1: EXTRAER Y PROCESAR CLIMA
    # ==========================================

    @task(
        retries=2,
        retry_delay=timedelta(minutes=5),
        on_failure_callback=registrar_fallo,
    )
    def procesar_clima() -> str:

        from src.extract import ejecutar_pipeline

        context: dict[str, Any] = get_current_context()

        # Obtener intervalo de Airflow
        inicio = context["data_interval_start"].astimezone(
            ZONA_ARGENTINA
        )

        fin = context["data_interval_end"].astimezone(
            ZONA_ARGENTINA
        )

        # Obtener fecha manual o calcular fecha automatica
        dias_retraso = Variable.get(
            "CLIMA_DIAS_RETRASO",
            default="1"
        )

        fecha: str = obtener_fecha_procesamiento(
            context["params"].get("fecha"),
            fin,
            dias_retraso=dias_retraso
        )

        logger.info(
            "Inicio del intervalo: %s",
            inicio
        )

        logger.info(
            "Fin del intervalo: %s",
            fin
        )

        logger.info(
            "Fecha seleccionada: %s",
            fecha
        )

        logger.info(
            "Procesando clima para %s",
            fecha
        )

        # Ejecutar extraccion
        ejecutar_pipeline(fecha)

        logger.info(
            "Extraccion finalizada para %s",
            fecha
        )

        # Pasar fecha a la siguiente tarea
        return fecha

    # ==========================================
    # TAREA 2: CARGAR DATOS EN REDSHIFT
    # ==========================================

    @task(
        retries=2,
        retry_delay=timedelta(minutes=5),
        on_failure_callback=registrar_fallo,
    )
    def cargar_redshift(fecha: str) -> None:

        from src.load_redshift import cargar_clima

        logger.info(
            "Iniciando carga a Redshift para %s",
            fecha
        )

        cargar_clima(fecha)

        logger.info(
            "Carga a Redshift finalizada para %s",
            fecha
        )

    # ==========================================
    # TAREA 3: EJECUTAR DBT
    # ==========================================

    @task(
        retries=2,
        retry_delay=timedelta(minutes=5),
        on_failure_callback=registrar_fallo,
    )
    def ejecutar_dbt() -> None:

        token: str = os.environ["DBT_SERVICE_TOKEN"]

        logger.info("Iniciando dbt build")

        respuesta = requests.post(
            "http://dbt:5000/run",
            headers={"X-API-Key": token},
            timeout=330
        )

        resultado: dict[str, Any] = validar_respuesta_dbt(
            respuesta
        )

        logger.info(
            "dbt build ejecutado correctamente"
        )

        logger.info(
            "%s",
            resultado.get("stdout", "")[-3000:]
        )

    # ==========================================
    # DEFINIR DEPENDENCIAS
    # ==========================================

    fecha_procesada = procesar_clima()

    carga = cargar_redshift(fecha_procesada)

    carga >> ejecutar_dbt()


# ==========================================
# REGISTRAR DAG
# ==========================================

clima_argentina()