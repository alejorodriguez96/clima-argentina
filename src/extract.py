import argparse
from datetime import date
from pathlib import Path

import pandas as pd
import requests


# ==========================================
# CONFIGURACIÓN
# ==========================================

URL = "https://archive-api.open-meteo.com/v1/archive"

CIUDADES = {
    "Buenos Aires": (-34.60, -58.38),
    "Córdoba": (-31.42, -64.18),
    "Rosario": (-32.95, -60.64),
    "Mendoza": (-32.89, -68.84),
    "Bariloche": (-41.13, -71.31)
}


# ==========================================
# 1. EXTRACCIÓN
# ==========================================

def extraer_clima(latitud, longitud, fecha):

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
# 2. TRANSFORMACIÓN
# ==========================================

def transformar_clima(data, ciudad):

    df = pd.DataFrame(data["hourly"])

    # Agregamos la ciudad
    df["ciudad"] = ciudad

    # Convertimos la fecha y hora
    df["time"] = pd.to_datetime(df["time"])

    return df


# ==========================================
# 3. VALIDACIONES DE CALIDAD
# ==========================================

def validar_clima(df):

    # Validar que existan registros
    if df.empty:
        raise ValueError("El DataFrame está vacío")

    # Validar registros duplicados
    if df.duplicated(subset=["ciudad", "time"]).any():
        raise ValueError("Existen registros duplicados")

    # Validar humedad entre 0 y 100
    if not df["relative_humidity_2m"].dropna().between(0, 100).all():
        raise ValueError("Existen valores de humedad inválidos")

    # Validar temperatura numérica
    if not pd.api.types.is_numeric_dtype(df["temperature_2m"]):
        raise ValueError("La temperatura debe ser numérica")

    return True


# ==========================================
# 4. ALMACENAMIENTO EN PARQUET
# ==========================================

def guardar_parquet(df, ciudad, fecha):

    # Carpeta particionada por fecha
    output_dir = Path("data/staging") / f"fecha={fecha}"

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    # Nombre del archivo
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

    print(f"Archivo guardado: {ruta}")


# ==========================================
# 5. EJECUCIÓN DEL PIPELINE
# ==========================================

def ejecutar_pipeline(fecha):

    for ciudad, (latitud, longitud) in CIUDADES.items():

        print(f"Procesando {ciudad} para {fecha}...")

        # Extraer
        data = extraer_clima(
            latitud,
            longitud,
            fecha
        )

        # Transformar
        df = transformar_clima(
            data,
            ciudad
        )

        # Validar
        validar_clima(df)

        # Guardar
        guardar_parquet(
            df,
            ciudad,
            fecha
        )

        print(f"{ciudad} procesada correctamente")


# ==========================================
# 6. PUNTO DE ENTRADA
# ==========================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Pipeline de clima histórico de Argentina"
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