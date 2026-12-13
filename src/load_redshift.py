import os
import argparse
from datetime import date
from pathlib import Path

import pandas as pd

from redshift_connection import conectar_redshift


def cargar_clima(fecha):

    carpeta = (
        Path("/opt/airflow/data/staging")
        if Path("/opt/airflow/data/staging").exists()
        else Path("data/staging")
    ) / f"fecha={fecha}"
    archivos = sorted(carpeta.glob("*.parquet"))

    if len(archivos) != 5:
        raise ValueError(
            f"Se esperaban 5 archivos Parquet y se encontraron {len(archivos)}"
        )

    # Leer los archivos
    df = pd.concat(
        [pd.read_parquet(archivo) for archivo in archivos],
        ignore_index=True
    )

    # Validar los datos
    if df.empty:
        raise ValueError("No hay datos para cargar")

    if df.duplicated(subset=["ciudad", "time"]).any():
        raise ValueError("Hay registros duplicados")

    df["time"] = pd.to_datetime(df["time"])

    if not df["time"].dt.date.eq(date.fromisoformat(fecha)).all():
        raise ValueError("Hay registros de otra fecha")

    # Preparar los registros para Redshift
    columnas = [
        "ciudad",
        "time",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m"
    ]

    registros = [
        tuple(None if pd.isna(v) else v for v in fila)
        for fila in df[columnas].itertuples(index=False, name=None)
    ]

    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            schema = os.environ["REDSHIFT_SCHEMA"]

            # Validar el nombre del schema
            if not schema.replace("_", "").isalnum():
                raise ValueError("Nombre de schema inválido")

            tabla = f'"{schema}".clima_raw'

            # Eliminar únicamente la fecha que vamos a recargar
            cursor.execute(
                f"DELETE FROM {tabla} WHERE CAST(fecha_hora AS DATE) = %s",
                (fecha,)
            )

            # Insertar los datos actualizados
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

            conexion.commit()

            print(f"Carga exitosa para {fecha}")
            print(f"Registros cargados: {len(registros)}")

        finally:
            cursor.close()

    except Exception:
        conexion.rollback()
        raise

    finally:
        conexion.close()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--fecha",
        required=True,
        type=date.fromisoformat
    )

    args = parser.parse_args()

    cargar_clima(args.fecha.isoformat())