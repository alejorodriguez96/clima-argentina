import requests
import pandas as pd
from pathlib import Path

URL = "https://api.open-meteo.com/v1/forecast"

CIUDADES = {
    "Buenos Aires": (-34.60, -58.38),
    "Córdoba": (-31.42, -64.18),
    "Rosario": (-32.95, -60.64),
    "Mendoza": (-32.89, -68.84),
    "Bariloche": (-41.13, -71.31)
}


# 1. EXTRAER
def extraer_clima(latitud, longitud):
    params = {
        "latitude": latitud,
        "longitude": longitud,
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

    return df


# 3. GUARDAR
def guardar_parquet(df, ciudad):
    output_dir = Path("data/staging")
    output_dir.mkdir(parents=True, exist_ok=True)

    nombre_archivo = ciudad.lower().replace(" ", "_")

    df.to_parquet(
        output_dir / f"clima_{nombre_archivo}.parquet",
        index=False
    )


# 4. EJECUTAR PIPELINE
def ejecutar_pipeline():
    for ciudad, (latitud, longitud) in CIUDADES.items():

        print(f"Procesando {ciudad}...")

        data = extraer_clima(latitud, longitud)

        df = transformar_clima(data, ciudad)

        guardar_parquet(df, ciudad)

        print(f"{ciudad} procesada correctamente")


if __name__ == "__main__":
    ejecutar_pipeline()