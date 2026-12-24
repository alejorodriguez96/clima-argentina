"""Cálculo y validación de fechas para el pipeline meteorológico.

Este módulo determina la fecha que debe procesarse,
permitiendo ejecuciones manuales y retrasos configurables.
"""

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

# ==========================================
# CONFIGURACION
# ==========================================

ZONA_ARGENTINA = ZoneInfo(
    "America/Argentina/Buenos_Aires"
)


# ==========================================
# CALCULO DE FECHA DE PROCESAMIENTO
# ==========================================

def obtener_fecha_procesamiento(
    fecha_manual: str | None,
    fin_intervalo: datetime,
    dias_retraso: int | str = 1,
) -> str:
    """Determina la fecha meteorológica que debe procesarse.

    Utiliza la fecha manual cuando está informada.
    En caso contrario, calcula la fecha automática
    aplicando el retraso configurado al final del
    intervalo de datos de Airflow.

    Args:
        fecha_manual: Fecha opcional en formato YYYY-MM-DD.
            Si es None o una cadena vacía, utiliza el cálculo automático.
        fin_intervalo: Fecha y hora de finalización del intervalo.
            Debe ser un datetime con información de zona horaria.
        dias_retraso: Cantidad de días que se restan al final
            del intervalo. Acepta enteros o cadenas numéricas
            entre 1 y 30. El valor predeterminado es 1.

    Returns:
        Fecha meteorológica en formato YYYY-MM-DD.

    Raises:
        TypeError: Si la fecha manual tiene un tipo incorrecto
            o el retraso es booleano.
        ValueError: Si la fecha manual tiene un formato inválido
            o el retraso no está entre 1 y 30.
    """
    # ==========================================
    # 1. FECHA MANUAL
    # ==========================================

    if fecha_manual is not None and fecha_manual != "":

        if not isinstance(fecha_manual, str):
            raise TypeError(
                "La fecha manual debe tener formato YYYY-MM-DD"
            )

        try:
            fecha_validada = date.fromisoformat(fecha_manual)

            if fecha_validada.isoformat() != fecha_manual:
                raise ValueError("Formato invalido")

        except ValueError as exc:
            raise ValueError(
                "La fecha manual debe tener formato YYYY-MM-DD"
            ) from exc

        return fecha_validada.isoformat()

    # ==========================================
    # 2. VALIDAR DIAS DE RETRASO
    # ==========================================

    if isinstance(dias_retraso, bool):
        raise TypeError(
            "El retraso debe ser un entero entre 1 y 30"
        )

    try:
        retraso = int(dias_retraso)

    except (ValueError, TypeError) as exc:
        raise ValueError(
            "El retraso debe ser un entero entre 1 y 30"
        ) from exc

    if str(retraso) != str(dias_retraso) or not 1 <= retraso <= 30:
        raise ValueError(
            "El retraso debe ser un entero entre 1 y 30"
        )

    # ==========================================
    # 3. FECHA AUTOMATICA
    # ==========================================

    fecha = (
        fin_intervalo.astimezone(ZONA_ARGENTINA).date()
        - timedelta(days=retraso)
    )

    return fecha.isoformat()