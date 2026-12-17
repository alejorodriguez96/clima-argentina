"""Extracción, transformación y almacenamiento de datos meteorológicos.

Este módulo consulta Open-Meteo, transforma las respuestas
en DataFrames, valida la calidad de los datos y genera
archivos Parquet particionados por fecha.
"""

import argparse
import logging
from datetime import date
from typing import Any

import pandas as pd
import requests

from src.config import CIUDADES, nombre_archivo, obtener_data_dir
from src.validators import validar_clima

# ==========================================
# CONFIGURACION
# ==========================================

URL = "https://archive-api.open-meteo.com/v1/archive"

logger = logging.getLogger(__name__)


# ==========================================
# 1. EXTRACCION
# ==========================================

def extraer_clima(
    latitud: float,
    longitud: float,
    fecha: str,
) -> dict[str, Any]:
    """Obtiene las mediciones meteorológicas horarias de Open-Meteo.

    Args:
        latitud: Latitud geográfica de la ciudad.
        longitud: Longitud geográfica de la ciudad.
        fecha: Fecha solicitada en formato YYYY-MM-DD.

    Returns:
        Diccionario JSON con la respuesta de Open-Meteo.

    Raises:
        requests.RequestException: Si falla la solicitud HTTP.
    """
    params: dict[str, str | float] = {
        "latitude": latitud,
        "longitude": longitud,
        "start_date": fecha,
        "end_date": fecha,
        "hourly": (
            "temperature_2m,"
            "relative_humidity_2m,"
            "precipitation,"
            "wind_speed_10m"
        ),
        "timezone": "America/Argentina/Buenos_Aires"
    }

    response = requests.get(
        URL,
        params=params,
        timeout=30
    )

    response.raise_for_status()

    return response.json()


# ==========================================
# 2. TRANSFORMACION
# ==========================================

def transformar_clima(
    data: dict[str, Any],
    ciudad: str,
) -> pd.DataFrame:
    """Transforma la respuesta de Open-Meteo en un DataFrame.

    Args:
        data: Diccionario con las mediciones horarias de la API.
        ciudad: Nombre de la ciudad correspondiente a los datos.

    Returns:
        DataFrame con las mediciones y la columna ciudad.
        La columna time se convierte a datetime.

    Raises:
        KeyError: Si la respuesta no contiene los datos horarios.
    """
    df = pd.DataFrame(data["hourly"])

    # Agregar ciudad
    df["ciudad"] = ciudad

    # Convertir fecha y hora
    df["time"] = pd.to_datetime(df["time"])

    return df


# ==========================================
# 3. ALMACENAMIENTO EN PARQUET
# ==========================================

def guardar_parquet(
    df: pd.DataFrame,
    ciudad: str,
    fecha: str,
) -> None:
    """Guarda las mediciones en un archivo Parquet particionado.

    Args:
        df: DataFrame con los datos meteorológicos.
        ciudad: Nombre de la ciudad utilizada para nombrar el archivo.
        fecha: Fecha de procesamiento en formato YYYY-MM-DD.

    Returns:
        None. El resultado se almacena en el sistema de archivos.

    Raises:
        OSError: Si ocurre un error al crear el directorio
            o escribir el archivo.
    """
    output_dir = (
        obtener_data_dir()
        / "staging"
        / f"fecha={fecha}"
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    ruta = output_dir / f"clima_{nombre_archivo(ciudad)}.parquet"

    df.to_parquet(
        ruta,
        index=False
    )

    logger.info(
        "Archivo guardado: %s",
        ruta
    )


# ==========================================
# 4. EJECUCION DEL PIPELINE
# ==========================================

def ejecutar_pipeline(fecha: str) -> None:
    """Ejecuta la extracción y preparación de los datos meteorológicos.

    Primero extrae, transforma y valida todas las ciudades.
    Solamente después de validar todos los datos comienza
    a guardar los archivos Parquet.

    Args:
        fecha: Fecha meteorológica a procesar en formato YYYY-MM-DD.

    Returns:
        None. Los datos válidos se guardan como archivos Parquet.

    Raises:
        ValueError: Si las mediciones no cumplen las reglas
            de calidad definidas en validators.py.
        requests.RequestException: Si falla la consulta a Open-Meteo.
    """
    logger.info(
        "Iniciando pipeline meteorologico para %s",
        fecha
    )

    datos_validados: dict[str, pd.DataFrame] = {}

    # ==========================================
    # 1. EXTRAER Y VALIDAR TODAS LAS CIUDADES
    # ==========================================

    for ciudad, (latitud, longitud) in CIUDADES.items():

        logger.info(
            "Procesando %s para %s...",
            ciudad,
            fecha
        )

        data = extraer_clima(
            latitud,
            longitud,
            fecha
        )

        df = transformar_clima(
            data,
            ciudad
        )

        validar_clima(df, fecha=fecha)

        datos_validados[ciudad] = df

        logger.info(
            "%s validada correctamente",
            ciudad
        )

    logger.info(
        "Todas las ciudades fueron validadas correctamente"
    )

    # ==========================================
    # 2. GUARDAR ARCHIVOS PARQUET
    # ==========================================

    for ciudad, df in datos_validados.items():

        guardar_parquet(
            df,
            ciudad,
            fecha
        )

        logger.info(
            "Parquet generado correctamente para %s",
            ciudad
        )

    logger.info(
        "Pipeline meteorologico finalizado para %s",
        fecha
    )


# ==========================================
# 5. PUNTO DE ENTRADA
# ==========================================

if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    parser = argparse.ArgumentParser(
        description="Pipeline de clima historico de Argentina"
    )

    parser.add_argument(
        "--fecha",
        required=True,
        type=date.fromisoformat,
        help="Fecha a procesar en formato YYYY-MM-DD"
    )

    args = parser.parse_args()

    ejecutar_pipeline(
        args.fecha.isoformat()
    )