import logging
import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests
from airflow.sdk import Param, dag, get_current_context, task

from src.fechas import obtener_fecha_procesamiento

# ==========================================
# CONFIGURACION
# ==========================================

logger = logging.getLogger(__name__)

ZONA_ARGENTINA = ZoneInfo(
    "America/Argentina/Buenos_Aires"
)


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

    # Permitir indicar una fecha manualmente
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
def clima_argentina():

    # ==========================================
    # TAREA 1: EXTRAER Y PROCESAR CLIMA
    # ==========================================

    @task(
        retries=2,
        retry_delay=timedelta(minutes=5)
    )
    def procesar_clima():

        from src.extract import ejecutar_pipeline

        context = get_current_context()

        # Obtener intervalo de Airflow
        inicio = context["data_interval_start"].astimezone(
            ZONA_ARGENTINA
        )

        fin = context["data_interval_end"].astimezone(
            ZONA_ARGENTINA
        )

        fecha = obtener_fecha_procesamiento(
            context["params"].get("fecha"),
            fin
        )

        logger.info("Fecha seleccionada: %s", fecha)

        # Fecha opcional desde la interfaz de Airflow
        fecha_manual = context["params"].get("fecha")

        if fecha_manual is None or fecha_manual == "":
            fecha = fecha_automatica

            logger.info(
                "Usando fecha automatica: %s",
                fecha
            )

        else:
            # Validar formato YYYY-MM-DD
            try:
                fecha_validada = date.fromisoformat(
                    fecha_manual
                )

                if fecha_validada.isoformat() != fecha_manual:
                    raise ValueError(
                        "Formato de fecha invalido"
                    )

            except (ValueError, TypeError) as exc:
                raise ValueError(
                    "La fecha manual debe tener "
                    "formato YYYY-MM-DD"
                ) from exc

            fecha = fecha_validada.isoformat()

            logger.info(
                "Usando fecha manual: %s",
                fecha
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
        retry_delay=timedelta(minutes=5)
    )
    def cargar_redshift(fecha):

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
        retry_delay=timedelta(minutes=5)
    )
    def ejecutar_dbt():

        token = os.environ["DBT_SERVICE_TOKEN"]

        logger.info("Iniciando dbt build")

        respuesta = requests.post(
            "http://dbt:5000/run",
            headers={"X-API-Key": token},
            timeout=330
        )

        respuesta.raise_for_status()

        resultado = respuesta.json()

        if not resultado.get("success"):
            raise RuntimeError(
                f"Fallo dbt: {resultado.get('stderr')}"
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