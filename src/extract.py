import argparse
import logging
from datetime import date

import pandas as pd
import requests

# ==========================================
# IMPORTS DEL PROYECTO
# ==========================================

try:
    from src.config import CIUDADES, obtener_data_dir
    from src.validators import validar_clima
except ModuleNotFoundError as exc:
    if exc.name != "src":
        raise
    from config import CIUDADES, obtener_data_dir
    from validators import validar_clima


# ==========================================
# CONFIGURACION
# ==========================================

URL = "https://archive-api.open-meteo.com/v1/archive"

logger = logging.getLogger(__name__)


# ==========================================
# 1. EXTRACCION
# ==========================================

def extraer_clima(latitud, longitud, fecha):
    """
    Consulta la API de Open-Meteo para obtener
    datos meteorologicos horarios de una fecha.
    """

    params = {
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

def transformar_clima(data, ciudad):
    """
    Transforma la respuesta de Open-Meteo
    en un DataFrame de pandas.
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

def guardar_parquet(df, ciudad, fecha):
    """
    Guarda los datos meteorologicos en Parquet,
    dentro de una carpeta particionada por fecha.
    """

    # Obtener directorio configurado
    output_dir = (
        obtener_data_dir()
        / "staging"
        / f"fecha={fecha}"
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    # Normalizar nombre de ciudad
    nombre_archivo = (
        ciudad.lower()
        .replace(" ", "_")
        .replace("ó", "o")
    )

    ruta = output_dir / f"clima_{nombre_archivo}.parquet"

    # Guardar archivo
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

def ejecutar_pipeline(fecha):
    """
    Ejecuta la extraccion, transformacion,
    validacion y almacenamiento de datos
    para todas las ciudades configuradas.
    """

    logger.info(
        "Iniciando pipeline meteorologico para %s",
        fecha
    )

    for ciudad, (latitud, longitud) in CIUDADES.items():

        logger.info(
            "Procesando %s para %s...",
            ciudad,
            fecha
        )

        # Extraer datos
        data = extraer_clima(
            latitud,
            longitud,
            fecha
        )

        # Transformar datos
        df = transformar_clima(
            data,
            ciudad
        )

        # Validar calidad
        validar_clima(df, fecha=fecha)

        # Guardar Parquet
        guardar_parquet(
            df,
            ciudad,
            fecha
        )

        logger.info(
            "%s procesada correctamente",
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

    # Configurar logging para ejecucion directa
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