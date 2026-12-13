from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.sdk import dag, task, get_current_context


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

    @task(
        retries=2,
        retry_delay=timedelta(minutes=5)
    )
    def procesar_clima():

        import sys

        sys.path.insert(0, "/opt/airflow")

        from src.extract import ejecutar_pipeline

        context = get_current_context()

        # Obtenemos el intervalo de Airflow
        inicio = context["data_interval_start"].astimezone(
            ZONA_ARGENTINA
        )

        fin = context["data_interval_end"].astimezone(
            ZONA_ARGENTINA
        )

        # Procesamos únicamente la fecha del intervalo
        fecha = (fin.date() - timedelta(days=1)).isoformat()

        print(f"Inicio del intervalo: {inicio}")
        print(f"Fin del intervalo: {fin}")
        print(f"Fecha calculada: {fecha}")

        print(f"Procesando clima para {fecha}")

        ejecutar_pipeline(fecha)

    procesar_clima()


clima_argentina()