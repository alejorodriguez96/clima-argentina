import requests
import pandas as pd
from pathlib import Path
import argparse
from datetime import date

# API histórica de Open-Meteo
URL = "https://archive-api.open-meteo.com/v1/archive"

# Ciudades argentinas
CIUDADES = {
    "Buenos Aires": (-34.60, -58.38),
    "Córdoba": (-31.42, -64.18),
    "Rosario": (-32.95, -60.64),
    "Mendoza": (-32.89, -68.84),
    "Bariloche": (-41.13, -71.31)
}


# 1. EXTRAER
def extraer_clima(latitud, longitud, fecha):
    params = {
        "latitude": latitud,
        "longitude": longitud,
        "start_date": fecha,
        "end_date": fecha,
        "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
        "timezone": "America/Argentina/Buenos_Aires"
    }

    response = requests.get(URL, params=params, timeout=30)
    response.raise_for_status()

    return response.json()


# 2. TRANSFORMAR
def transformar_clima(data, ciudad):
    df = pd.DataFrame(data["hourly"])

    df["ciudad"] = ciudad

    df["time"] = pd.to_datetime(df["time"])

    return df


# 3. GUARDAR
def guardar_parquet(df, ciudad, fecha):

    output_dir = Path("data/staging") / f"fecha={fecha}"

    output_dir.mkdir(parents=True, exist_ok=True)

    nombre_archivo = (
        ciudad.lower()
        .replace(" ", "_")
        .replace("ó", "o")
    )

    ruta = output_dir / f"clima_{nombre_archivo}.parquet"

    df.to_parquet(ruta, index=False)

    print(f"Archivo guardado: {ruta}")


# 4. EJECUTAR PIPELINE
def ejecutar_pipeline(fecha):

    for ciudad, (latitud, longitud) in CIUDADES.items():

        print(f"Procesando {ciudad} para {fecha}...")

        data = extraer_clima(latitud, longitud, fecha)

        df = transformar_clima(data, ciudad)

        if df.empty:
            raise ValueError(
                f"No se recibieron datos para {ciudad} en {fecha}"
            )

        guardar_parquet(df, ciudad, fecha)

        print(f"{ciudad} procesada correctamente")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--fecha",
        required=True,
        type=date.fromisoformat,
        help="Fecha a procesar en formato YYYY-MM-DD"
    )

    args = parser.parse_args()

    ejecutar_pipeline(args.fecha.isoformat())