from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="clima_argentina",
    schedule="@daily",
    start_date=datetime(
        2026, 11, 1,
        tzinfo=ZoneInfo("America/Argentina/Buenos_Aires")
    ),
    catchup=False,
    max_active_runs=1,
    tags=["clima", "argentina"],
)
def clima_argentina():

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def procesar_clima():

        import sys

        sys.path.insert(0, "/opt/airflow")

        from src.extract import ejecutar_pipeline

        context = get_current_context()

        # Fecha correspondiente al intervalo de datos
        zona_argentina = ZoneInfo("America/Argentina/Buenos_Aires")

        inicio = context["data_interval_start"].astimezone(zona_argentina)
        fin = context["data_interval_end"].astimezone(zona_argentina)

        print(f"Inicio del intervalo: {inicio}")
        print(f"Fin del intervalo: {fin}")

        fecha = inicio.strftime("%Y-%m-%d")

        print(f"Procesando clima para {fecha}")

        ejecutar_pipeline(fecha)

    procesar_clima()


clima_argentina()