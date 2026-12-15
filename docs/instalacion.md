# Guía de instalación - Clima Argentina

Esta guía explica cómo configurar y ejecutar el pipeline de Data Engineering desarrollado para el Trabajo Práctico de Data Engineering Applications del ITBA.

## 1. Requisitos

Para ejecutar el proyecto se necesita:

- Git.
- Docker Desktop con Docker Compose.
- Acceso a Internet.
- Credenciales autorizadas de Amazon Redshift.
- Conectividad al clúster de Redshift.
- Puerto local 8080 disponible.

Para ejecutar los tests localmente se recomienda Python 3.12.

Airflow y dbt se ejecutan mediante Docker, por lo que no es necesario instalarlos directamente en Windows.

---

## 2. Clonar el repositorio

Desde una terminal:

```bash
git clone <URL_DEL_REPOSITORIO>
cd clima-argentina
git checkout dev
```

Reemplazar `<URL_DEL_REPOSITORIO>` por la dirección real del repositorio de GitHub.

---

## 3. Configurar variables de entorno

El proyecto incluye el archivo:

`.env.example`

Este archivo contiene una plantilla de las variables necesarias para ejecutar el pipeline.

Crear una copia llamada `.env`.

En PowerShell:

```powershell
Copy-Item .env.example .env
```

Completar las siguientes variables:

```dotenv
# Autenticación de Airflow
AIRFLOW_JWT_SECRET=REEMPLAZAR

# Servicio dbt
DBT_SERVICE_TOKEN=REEMPLAZAR

# PostgreSQL - Metadatos de Airflow
POSTGRES_PASSWORD=REEMPLAZAR

# Amazon Redshift
REDSHIFT_HOST=REEMPLAZAR
REDSHIFT_PORT=5439
REDSHIFT_DATABASE=REEMPLAZAR
REDSHIFT_USER=REEMPLAZAR
REDSHIFT_PASSWORD=REEMPLAZAR
REDSHIFT_SCHEMA=REEMPLAZAR
```

Todos los valores deben reemplazarse por los correspondientes al entorno.

**Importante:** el archivo `.env` contiene información sensible y no debe publicarse en GitHub.

### 3.1. Contraseña de PostgreSQL

La variable:

`POSTGRES_PASSWORD`

Define la contraseña utilizada por Airflow para conectarse a PostgreSQL.

En `docker-compose.yml`, esta variable se utiliza tanto en el servicio PostgreSQL como en la cadena de conexión de Airflow.

Para una instalación nueva, se recomienda generar una contraseña aleatoria.

Desde PowerShell:

```powershell
python -c "import secrets; print(secrets.token_hex(24))"
```

Este comando genera una contraseña hexadecimal aleatoria.

El formato hexadecimal es conveniente porque evita caracteres especiales que podrían generar problemas al construir la URL de conexión a PostgreSQL.

**No es necesario utilizar este comando en cada ejecución.**

La contraseña debe generarse y configurarse antes de inicializar PostgreSQL por primera vez.

### 3.2. PostgreSQL con un volumen existente

PostgreSQL utiliza `POSTGRES_PASSWORD` durante la inicialización de una base de datos nueva.

Si el volumen persistente ya existe, modificar esta variable en `.env` **no cambia automáticamente la contraseña del usuario almacenada en PostgreSQL**.

Por ejemplo:

- La base fue inicializada con la contraseña `airflow`.
- Posteriormente se modifica `.env` para utilizar otra contraseña.
- Airflow intenta conectarse con la contraseña nueva.
- PostgreSQL continúa utilizando la contraseña anterior.

En ese caso, la autenticación puede fallar.

Para evitarlo:

1. Mantener la contraseña actual mientras se utiliza el volumen existente.
2. Si se necesita cambiarla, realizar una rotación controlada dentro de PostgreSQL.
3. Actualizar `.env` para que coincida con la contraseña configurada en la base.
4. Recrear los servicios de Airflow cuando corresponda.
5. Verificar nuevamente la conexión.

**No eliminar el volumen de PostgreSQL para resolver un problema de contraseña.**

Esto podría provocar la pérdida del historial de ejecuciones y los metadatos de Airflow.

### 3.3. Caracteres especiales en contraseñas

La cadena de conexión de Airflow utiliza una URL similar a:

```text
postgresql+psycopg2://USUARIO:CONTRASENA@postgres/airflow
```

Si la contraseña contiene caracteres especiales como:

```text
@ : / # %
```

puede ser necesario codificarlos para utilizarlos correctamente dentro de la URL.

Para simplificar la configuración del entorno de desarrollo, se recomienda utilizar contraseñas hexadecimales generadas mediante `secrets.token_hex()`.

### 3.4. Seguridad

El archivo `.env`:

- No debe incluirse en commits.
- No debe compartirse públicamente.
- No debe contener credenciales de otros usuarios.
- Debe mantenerse excluido mediante `.gitignore`.

El archivo `.env.example` debe contener únicamente valores ficticios.

---

## 4. Construir las imágenes Docker

Desde la raíz del proyecto, validar la configuración:

```bash
docker compose config --quiet
```

Si no aparecen errores, construir las imágenes:

```bash
docker compose build
```

Docker construirá las imágenes necesarias para ejecutar el pipeline.

---

## 5. Inicializar Airflow

### 5.1. Iniciar PostgreSQL

Ejecutar:

```bash
docker compose up -d postgres
```

PostgreSQL almacena los metadatos de Airflow en un volumen persistente.

### 5.2. Inicializar la base de metadatos

Ejecutar:

```bash
docker compose run --rm airflow-init
```

Este comando prepara la base de metadatos utilizada por Airflow.

### 5.3. Iniciar los servicios

Ejecutar:

```bash
docker compose up -d airflow-api-server airflow-scheduler airflow-dag-processor dbt
```

### 5.4. Verificar los contenedores

Ejecutar:

```bash
docker compose ps
```

Los servicios principales deberían aparecer activos.

### 5.5. Verificar la conexión con PostgreSQL

Ejecutar:

```bash
docker compose exec airflow-scheduler airflow db check
```

Resultado esperado:

```text
Connection successful.
```

Esto confirma que Airflow puede conectarse a su base de metadatos.

Si aparece un error de autenticación, revisar la sección 3.2 de esta guía y `docs/troubleshooting.md`.

---

## 6. Configurar Amazon Redshift

Antes de ejecutar el pipeline, verificar que:

- El schema configurado exista.
- El usuario tenga permisos suficientes.
- El clúster sea accesible desde el entorno.
- Las credenciales sean correctas.

El proyecto incluye:

`sql/create_tables.sql`

Este archivo contiene la definición de la tabla inicial `clima_raw`.

### Crear o verificar la tabla

Desde un entorno Python configurado y con acceso autorizado a Redshift:

```bash
python -m src.redshift_utils crear-tablas
```

**Advertencia:** este comando ejecuta SQL y puede modificar objetos en Redshift.

Utilizarlo únicamente sobre el schema autorizado.

### Verificar la conexión

```bash
python -m src.redshift_utils probar-conexion
```

### Verificar los datos

```bash
python -m src.redshift_utils validar-carga
```

---

## 7. Verificar dbt

### Comprobar la conexión con Redshift

Ejecutar:

```bash
docker compose run --rm dbt dbt debug --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

Resultado esperado:

```text
Connection test: [OK connection ok]

All checks passed!
```

### Validar el proyecto sin ejecutar modelos

Ejecutar:

```bash
docker compose run --rm dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

Este comando comprueba que dbt pueda interpretar el proyecto.

No ejecuta transformaciones SQL ni modifica Redshift.

---

## 8. Verificar Airflow

### Comprobar errores de importación

Ejecutar:

```bash
docker compose exec airflow-dag-processor airflow dags list-import-errors
```

Resultado esperado:

```text
No data found
```

### Consultar las tareas del DAG

Ejecutar:

```bash
docker compose exec airflow-dag-processor airflow tasks list clima_argentina
```

Deberían aparecer:

```text
procesar_clima
cargar_redshift
ejecutar_dbt
```

---

## 9. Ejecutar el pipeline

Abrir Airflow:

http://localhost:8080

Seleccionar el DAG:

`clima_argentina`

El DAG ejecuta tres tareas:

1. Extrae y valida los datos meteorológicos.
2. Genera archivos Parquet y carga los datos en Redshift.
3. Ejecuta los modelos y tests de dbt.

### Ejecución automática

El DAG está programado diariamente a las 12:00, hora argentina.

La fecha de procesamiento depende del intervalo de Airflow y de la variable:

`CLIMA_DIAS_RETRASO`

El valor predeterminado es `1`, correspondiente a D-1.

### Ejecución manual

Desde Airflow se puede seleccionar una fecha específica.

Ejemplo:

```json
{
  "fecha": "2026-12-12"
}
```

La fecha manual tiene prioridad sobre el retraso configurado.

**Importante:** reprocesar una fecha reemplaza los registros existentes de esa fecha en Redshift.

---

## 10. Ejecutar tests locales

Se recomienda utilizar Python 3.12.

### Instalar dependencias de desarrollo

```bash
python -m pip install -r requirements-dev.txt
```

### Ejecutar pytest

```bash
python -m pytest tests/ -v
```

### Ejecutar Ruff

```bash
python -m ruff check src tests airflow/dags dbt/dbt_service.py
```

### Ejecutar las verificaciones con Makefile

Si GNU Make está disponible:

```bash
make check
```

Este comando ejecuta Ruff y pytest.

---

## 11. Detener los servicios

Para detener los servicios:

```bash
docker compose down
```

Este comando elimina los contenedores, pero conserva los volúmenes persistentes.

**No ejecutar:**

```bash
docker compose down -v
```

Salvo que se quiera eliminar también el almacenamiento persistente.

Eliminar el volumen de PostgreSQL puede provocar la pérdida del historial de ejecuciones y otros metadatos de Airflow.