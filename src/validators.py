"""Validaciones de calidad para los datos meteorológicos.

Este módulo centraliza las reglas de calidad utilizadas
durante la extracción y la carga de datos.

Comprueba completitud, unicidad, validez de fechas,
rangos meteorológicos y ausencia de valores nulos.
"""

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

def validar_clima(
    df: pd.DataFrame,
    fecha: str | None = None,
) -> bool:
    """Valida la calidad y completitud de los datos meteorológicos.

    Comprueba que cada ciudad tenga 24 mediciones horarias
    completas, sin duplicados ni valores meteorológicos nulos.

    También verifica los rangos permitidos y que los registros
    correspondan a la fecha solicitada, cuando se proporciona.

    Args:
        df: DataFrame de pandas con los registros meteorológicos.
            Debe contener las columnas ciudad, time,
            temperature_2m, relative_humidity_2m,
            precipitation y wind_speed_10m.
        fecha: Fecha opcional en formato YYYY-MM-DD.
            Si se proporciona, todos los registros deben
            corresponder a esa fecha.

    Returns:
        True si todas las validaciones se cumplen.

    Raises:
        ValueError: Si el DataFrame está vacío, faltan columnas,
            existen fechas inválidas, registros duplicados,
            mediciones incompletas, valores nulos o datos
            meteorológicos fuera de los rangos permitidos.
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

    # Validar 24 mediciones por ciudad y fecha
    conteo = (
        df.assign(fecha=fechas.dt.date)
        .groupby(["ciudad", "fecha"])
        .size()
    )

    if not conteo.eq(24).all():
        raise ValueError(
            "Cada ciudad debe tener exactamente 24 mediciones por fecha"
        )

    # Validar que las mediciones correspondan a las 24 horas exactas
    horas = fechas.dt.hour
    minutos = fechas.dt.minute
    segundos = fechas.dt.second

    if not minutos.eq(0).all() or not segundos.eq(0).all():
        raise ValueError(
            "Existen mediciones fuera de las horas exactas"
        )

    horas_por_dia = (
        df.assign(
            fecha=fechas.dt.date,
            hora=horas
        )
        .groupby(["ciudad", "fecha"])["hora"]
        .nunique()
    )

    if not horas_por_dia.eq(24).all():
        raise ValueError(
            "Cada ciudad debe tener las 24 horas diferentes"
        )

    # Validar columnas numericas
    columnas_numericas = [
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
    ]

    # Rechazar mediciones meteorologicas nulas
    if df[columnas_numericas].isna().any().any():
        raise ValueError(
            "Existen valores nulos en las mediciones meteorologicas"
        )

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