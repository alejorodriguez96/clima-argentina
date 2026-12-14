# Guía de instalación - Clima Argentina

Esta guía explica cómo configurar y ejecutar el pipeline de Data Engineering desarrollado para el TP del ITBA.

## 1. Requisitos

- Git.
- Docker Desktop con Docker Compose.
- Acceso a Internet.
- Credenciales autorizadas de Amazon Redshift.
- Conectividad al clúster de Redshift.
- Puerto local 8080 disponible.

Para ejecutar tests localmente se recomienda Python 3.12.

## 2. Clonar el repositorio

```bash
git clone <URL_DEL_REPOSITORIO>
cd clima-argentina
git checkout dev
```

Reemplazar `<URL_DEL_REPOSITORIO>` por la dirección real del repositorio.

## 3. Configurar variables de entorno

Crear `.env` a partir de `.env.example`.

En PowerShell:

```powershell
Copy-Item .env.example .env
```

Completar las variables:

```dotenv
AIRFLOW_JWT_SECRET=REEMPLAZAR
DBT_SERVICE_TOKEN=REEMPLAZAR

REDSHIFT_HOST=REEMPLAZAR
REDSHIFT_PORT=5439
REDSHIFT_DATABASE=REEMPLAZAR
REDSHIFT_USER=REEMPLAZAR
REDSHIFT_PASSWORD=REEMPLAZAR
REDSHIFT_SCHEMA=REEMPLAZAR
```

No publicar `.env` en GitHub.

## 4. Construir las imágenes

Desde la raíz del proyecto:

```bash
docker compose config --quiet
docker compose build
```

## 5. Inicializar Airflow

```bash
docker compose up -d postgres
docker compose run --rm airflow-init
```

Iniciar los servicios:

```bash
docker compose up -d airflow-api-server airflow-scheduler airflow-dag-processor dbt
```

Verificar:

```bash
docker compose ps
```

## 6. Configurar Redshift

El schema indicado en `REDSHIFT_SCHEMA` debe existir.

El usuario debe tener permisos suficientes para crear tablas y cargar registros.

El proyecto incluye:

`sql/create_tables.sql`

Para crear o verificar la tabla inicial, desde un entorno Python configurado y con acceso a Redshift:

```bash
python -m src.redshift_utils crear-tablas
```

**Advertencia:** este comando ejecuta SQL y puede modificar objetos.

Ejecutarlo únicamente sobre el schema autorizado.

## 7. Verificar dbt

Comprobar la conexión:

```bash
docker compose run --rm dbt dbt debug --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

Validar el proyecto sin ejecutar modelos:

```bash
docker compose run --rm dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

## 8. Verificar Airflow

Comprobar errores de importación:

```bash
docker compose exec airflow-dag-processor airflow dags list-import-errors
```

Resultado esperado:

```text
No data found
```

Consultar las tareas:

```bash
docker compose exec airflow-dag-processor airflow tasks list clima_argentina
```

## 9. Ejecutar el pipeline

Abrir Airflow:

http://localhost:8080

Seleccionar el DAG:

`clima_argentina`

Para una ejecución manual, ingresar una fecha en formato `YYYY-MM-DD`.

Ejemplo:

```json
{
  "fecha": "2026-12-12"
}
```

La ejecución:

1. Extrae y valida los datos.
2. Genera archivos Parquet.
3. Carga los datos en Redshift.
4. Ejecuta los modelos y tests de dbt.

**Importante:** reprocesar una fecha reemplaza sus registros en Redshift.

## 10. Ejecutar tests locales

Instalar dependencias de desarrollo:

```bash
python -m pip install -r requirements-dev.txt
```

Ejecutar pytest:

```bash
python -m pytest tests/ -v
```

Ejecutar Ruff:

```bash
python -m ruff check src tests airflow/dags dbt/dbt_service.py
```

## 11. Detener los servicios

```bash
docker compose down
```

Este comando detiene y elimina los contenedores de los servicios, pero conserva los volúmenes persistentes.

No utilizar `docker compose down -v` salvo que se quiera eliminar también el almacenamiento persistente.