from datetime import date, timedelta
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
    fecha_manual,
    fin_intervalo,
    dias_retraso=1,
):
    """
    Determina la fecha meteorologica a procesar.

    - Si existe una fecha manual, la utiliza.
    - Si no existe, calcula la fecha automatica.
    - dias_retraso permite configurar D-1, D-2, etc.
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