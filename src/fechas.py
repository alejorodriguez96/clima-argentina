from datetime import date, timedelta
from zoneinfo import ZoneInfo

ZONA_ARGENTINA = ZoneInfo(
    "America/Argentina/Buenos_Aires"
)


def obtener_fecha_procesamiento(fecha_manual, fin_intervalo):
    """
    Determina la fecha meteorologica a procesar.

    Si existe una fecha manual, la utiliza.
    Si no existe, calcula la fecha automatica.
    """

    if fecha_manual is None or fecha_manual == "":
        return (
            fin_intervalo.astimezone(ZONA_ARGENTINA).date()
            - timedelta(days=1)
        ).isoformat()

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