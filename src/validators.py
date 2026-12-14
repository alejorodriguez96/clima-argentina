from datetime import date

import pandas as pd

# ==========================================
# 1. CONFIGURACION DE VALIDACIONES
# ==========================================

TEMPERATURA_MIN = -50
TEMPERATURA_MAX = 60

HUMEDAD_MIN = 0
HUMEDAD_MAX = 100


# ==========================================
# 2. VALIDACIONES DE CALIDAD
# ==========================================

def validar_clima(df, fecha=None):
    """
    Valida la calidad de los datos meteorologicos.

    Verifica:
    - DataFrame no vacio.
    - Columnas obligatorias.
    - Fechas validas.
    - Registros duplicados.
    - Rangos de temperatura y humedad.
    - Precipitacion y viento no negativos.
    - Fecha de procesamiento, si corresponde.
    """

    # Validar que existan registros
    if df.empty:
        raise ValueError("El DataFrame esta vacio")

    # Validar columnas obligatorias
    columnas = [
        "ciudad",
        "time",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
    ]

    faltantes = set(columnas) - set(df.columns)

    if faltantes:
        raise ValueError(
            f"Faltan columnas obligatorias: {sorted(faltantes)}"
        )

    # Convertir fechas y validar valores
    fechas = pd.to_datetime(df["time"], errors="coerce")

    if fechas.isna().any():
        raise ValueError("Existen fechas invalidas")

    # Validar duplicados
    if df.assign(time=fechas).duplicated(
        subset=["ciudad", "time"]
    ).any():
        raise ValueError("Existen registros duplicados")

    # Validar columnas numericas
    columnas_numericas = [
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
    ]

    for columna in columnas_numericas:
        if not pd.api.types.is_numeric_dtype(df[columna]):
            raise ValueError(
                f"La columna {columna} debe ser numerica"
            )

    # Validar temperatura
    if not df["temperature_2m"].dropna().between(
        TEMPERATURA_MIN,
        TEMPERATURA_MAX
    ).all():
        raise ValueError("Existen temperaturas fuera de rango")

    # Validar humedad
    if not df["relative_humidity_2m"].dropna().between(
        HUMEDAD_MIN,
        HUMEDAD_MAX
    ).all():
        raise ValueError("Existen valores de humedad invalidos")

    # Validar precipitacion
    if not df["precipitation"].dropna().ge(0).all():
        raise ValueError("Existen precipitaciones negativas")

    # Validar viento
    if not df["wind_speed_10m"].dropna().ge(0).all():
        raise ValueError("Existen velocidades de viento negativas")

    # Validar fecha solicitada
    if fecha is not None:
        fecha_esperada = date.fromisoformat(fecha)

        if not fechas.dt.date.eq(fecha_esperada).all():
            raise ValueError(
                "Existen registros de otra fecha"
            )

    return True