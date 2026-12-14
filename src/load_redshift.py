"""Carga de datos meteorológicos desde Parquet hacia Amazon Redshift.

Este módulo valida los archivos y registros meteorológicos antes
de cargarlos en la tabla clima_raw.

La carga utiliza una transacción para reemplazar los registros
correspondientes a la fecha solicitada.
"""

import argparse
import logging
import os
import re
from datetime import date

import pandas as pd

# ==========================================
# IMPORTS DEL PROYECTO
# ==========================================

try:
    from src.config import CIUDADES, nombre_archivo, obtener_data_dir
    from src.redshift_connection import conectar_redshift
    from src.validators import validar_clima
except ModuleNotFoundError as exc:
    if exc.name != "src":
        raise
    from config import CIUDADES, nombre_archivo, obtener_data_dir
    from redshift_connection import conectar_redshift
    from validators import validar_clima


# ==========================================
# CONFIGURACION
# ==========================================

logger = logging.getLogger(__name__)


# ==========================================
# 1. CARGA A REDSHIFT
# ==========================================

def cargar_clima(fecha):
    """Carga los datos meteorológicos de una fecha en Redshift.

    Lee los archivos Parquet correspondientes a las ciudades
    configuradas y valida su existencia y calidad.

    Posteriormente reemplaza los registros de la fecha indicada
    mediante una transacción DELETE, INSERT y COMMIT.

    Args:
        fecha: Fecha meteorológica que se desea cargar,
            en formato YYYY-MM-DD.

    Returns:
        None. Los registros se almacenan en Amazon Redshift.

    Raises:
        ValueError: Si faltan archivos Parquet, existen archivos
            inesperados, los datos no cumplen las validaciones
            o el nombre del schema es inválido.
        KeyError: Si falta la variable REDSHIFT_SCHEMA.
        Exception: Si ocurre un error durante la conexión
            o las operaciones de Redshift.
    """
    # Obtener directorio de datos
    carpeta = obtener_data_dir() / "staging" / f"fecha={fecha}"

    archivos = sorted(carpeta.glob("*.parquet"))

    # Generar nombres esperados segun ciudades configuradas
    esperados = {
        f"clima_{nombre_archivo(ciudad)}.parquet"
        for ciudad in CIUDADES
    }

    # Obtener archivos encontrados
    encontrados = {
        archivo.name
        for archivo in archivos
    }

    # Validar archivos
    if encontrados != esperados:
        raise ValueError(
            f"Archivos faltantes: {esperados - encontrados}. "
            f"Archivos inesperados: {encontrados - esperados}"
        )

    logger.info(
        "Archivos Parquet validados para %s: %s",
        fecha,
        len(archivos)
    )

    # Leer archivos Parquet
    df = pd.concat(
        [pd.read_parquet(archivo) for archivo in archivos],
        ignore_index=True
    )

    # Validar calidad y fecha
    validar_clima(df, fecha=fecha)

    # Normalizar fecha y hora
    df["time"] = pd.to_datetime(df["time"])

    # Preparar registros para Redshift
    columnas = [
        "ciudad",
        "time",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m"
    ]

    registros = [
        tuple(None if pd.isna(valor) else valor for valor in fila)
        for fila in df[columnas].itertuples(index=False, name=None)
    ]

    # Obtener schema configurado
    schema = os.environ["REDSHIFT_SCHEMA"]

    # Validar identificador SQL
    if not re.fullmatch(r"[A-Za-z0-9_]+", schema):
        raise ValueError("Nombre de schema invalido")

    tabla = f'"{schema}".clima_raw'

    logger.info(
        "Iniciando carga de %s registros para %s",
        len(registros),
        fecha
    )

    # Conectar a Redshift
    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            # Eliminar registros existentes de la fecha
            cursor.execute(
                f"DELETE FROM {tabla} WHERE CAST(fecha_hora AS DATE) = %s",
                (fecha,)
            )

            # Insertar registros actualizados
            cursor.executemany(
                f"""
                INSERT INTO {tabla} (
                    ciudad,
                    fecha_hora,
                    temperatura,
                    humedad,
                    precipitacion,
                    velocidad_viento
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                registros
            )

            # Confirmar transaccion
            conexion.commit()

            logger.info(
                "Carga exitosa para %s",
                fecha
            )

            logger.info(
                "Registros cargados: %s",
                len(registros)
            )

        finally:
            cursor.close()

    except Exception:
        conexion.rollback()

        logger.exception(
            "Error durante la carga a Redshift para %s",
            fecha
        )

        raise

    finally:
        conexion.close()


# ==========================================
# 2. PUNTO DE ENTRADA
# ==========================================

if __name__ == "__main__":

    # Configurar logging para ejecucion directa
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    parser = argparse.ArgumentParser(
        description="Carga de datos meteorologicos a Redshift"
    )

    parser.add_argument(
        "--fecha",
        required=True,
        type=date.fromisoformat,
        help="Fecha a procesar en formato YYYY-MM-DD"
    )

    args = parser.parse_args()

    cargar_clima(
        args.fecha.isoformat()
    )