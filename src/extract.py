import requests
import pandas as pd
from pathlib import Path

# URL de la API
url = "https://api.open-meteo.com/v1/forecast"

# Parámetros de Buenos Aires
params = {
    "latitude": -34.60,
    "longitude": -58.38,
    "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
    "timezone": "America/Argentina/Buenos_Aires"
}

# Consultamos la API
response = requests.get(url, params=params, timeout=30)
response.raise_for_status()

# Convertimos la respuesta en JSON
data = response.json()

# Transformamos el JSON en un DataFrame
df = pd.DataFrame(data["hourly"])

# Agregamos la ciudad
df["ciudad"] = "Buenos Aires"

# Mostramos los primeros registros
print(df.head())

# Definir dónde guardaremos los datos
output_dir = Path("data/staging")

# Crear la carpeta si no existe
output_dir.mkdir(parents=True, exist_ok=True)

# Guardar el DataFrame en Parquet
df.to_parquet(
    output_dir / "clima_buenos_aires.parquet",
    index=False
)

print("Archivo Parquet generado correctamente")