"""Configuracion de ciudades, directorios y nombres de archivos."""

import os
import re
import unicodedata
from pathlib import Path

# ==========================================
# 1. CONFIGURACION DE CIUDADES
# ==========================================

CIUDADES: dict[str, tuple[float, float]] = {
    "Buenos Aires": (-34.60, -58.38),
    "Córdoba": (-31.42, -64.18),
    "Rosario": (-32.95, -60.64),
    "Mendoza": (-32.89, -68.84),
    "Bariloche": (-41.13, -71.31),
}


# ==========================================
# 2. CONFIGURACION DE DIRECTORIOS
# ==========================================

def obtener_data_dir() -> Path:
    """Devuelve el directorio donde se almacenan los datos.

    - Si existe DATA_DIR, utiliza esa ruta.
    - Si no existe, utiliza la carpeta data/
      ubicada en la raiz del proyecto.

    Permite ejecutar el pipeline tanto localmente
    como dentro de Docker.
    """
    directorio_por_defecto = (
        Path(__file__).resolve().parent.parent / "data"
    )

    data_dir = os.getenv(
        "DATA_DIR",
        str(directorio_por_defecto)
    )

    return Path(data_dir).expanduser().resolve()


def nombre_archivo(ciudad: str) -> str:
    """Normaliza el nombre de una ciudad para archivos Parquet.

    Args:
        ciudad: Nombre original de la ciudad.

    Returns:
        Nombre normalizado, sin tildes ni caracteres especiales.
    """
    # Eliminar tildes
    nombre = unicodedata.normalize("NFKD", ciudad)
    nombre = "".join(
        caracter
        for caracter in nombre
        if not unicodedata.combining(caracter)
    )

    # Convertir a minusculas
    nombre = nombre.lower()

    # Reemplazar espacios y caracteres especiales
    nombre = re.sub(r"[^a-z0-9]+", "_", nombre)

    return nombre.strip("_")