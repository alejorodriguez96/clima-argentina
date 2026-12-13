from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.sdk import dag, task, get_current_context


# Zona horaria de Argentina
ZONA_ARGENTINA = ZoneInfo("America/Argentina/Buenos_Aires")


@dag(
    dag_id="clima_argentina",
    schedule="0 12 * * *",
    start_date=datetime(
        2026, 11, 1,
        tzinfo=ZONA_ARGENTINA
    ),
    catchup=False,
    max_active_runs=1,
    tags=["clima", "argentina"],
)
def clima_argentina():

    # ==========================================
    # TAREA 1: EXTRAER Y PROCESAR CLIMA
    # ==========================================

    @task(
        retries=2,
        retry_delay=timedelta(minutes=5)
    )
    def procesar_clima():

        import sys

        sys.path.insert(0, "/opt/airflow")

        from src.extract import ejecutar_pipeline

        context = get_current_context()

        # Obtener intervalo de Airflow
        inicio = context["data_interval_start"].astimezone(
            ZONA_ARGENTINA
        )

        fin = context["data_interval_end"].astimezone(
            ZONA_ARGENTINA
        )

        # Fecha meteorológica que vamos a procesar
        fecha = (fin.date() - timedelta(days=1)).isoformat()

        print(f"Inicio del intervalo: {inicio}")
        print(f"Fin del intervalo: {fin}")
        print(f"Fecha calculada: {fecha}")

        # Ejecutar extracción
        print(f"Procesando clima para {fecha}")

        ejecutar_pipeline(fecha)

        print(f"Extracción finalizada para {fecha}")

        # Pasar la fecha a la siguiente tarea
        return fecha

    # ==========================================
    # TAREA 2: CARGAR DATOS EN REDSHIFT
    # ==========================================

    @task(
        retries=2,
        retry_delay=timedelta(minutes=5)
    )
    def cargar_redshift(fecha):

        import sys

        sys.path.insert(0, "/opt/airflow/src")

        from load_redshift import cargar_clima

        print(f"Iniciando carga a Redshift para {fecha}")

        cargar_clima(fecha)

        print(f"Carga a Redshift finalizada para {fecha}")

    # ==========================================
    # DEFINIR DEPENDENCIAS
    # ==========================================

    fecha_procesada = procesar_clima()

    cargar_redshift(fecha_procesada)


# Registrar DAG
clima_argentina()