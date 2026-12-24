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
git clone https://github.com/smoreyra/clima-argentina.git
cd clima-argentina
git checkout dev
```

La rama `dev` contiene los cambios de desarrollo. Después de la integración final mediante Pull Request, la versión de entrega estará disponible en `main`.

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

La variable `POSTGRES_PASSWORD` define la contraseña utilizada por Airflow para conectarse a PostgreSQL.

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

### 3.5. Prioridad de variables de entorno

Docker Compose puede utilizar variables definidas en la sesión de PowerShell antes que los valores del archivo `.env`.

Si existe una variable `REDSHIFT_PASSWORD` en Windows con un valor diferente al de `.env`, puede producirse un error de autenticación.

Para eliminar esa variable solamente de la sesión actual:

```powershell
Remove-Item Env:REDSHIFT_PASSWORD -ErrorAction SilentlyContinue
```

Después se puede volver a ejecutar Docker Compose.

No es necesario modificar las credenciales almacenadas en `.env`.

---

## 4. Iniciar el entorno con Docker Compose

Una vez configurado `.env`, ejecutar desde la raíz del proyecto:

```powershell
docker compose up -d --build
```

Este comando:

1. Construye las imágenes necesarias.
2. Inicia PostgreSQL.
3. Espera a que PostgreSQL esté saludable.
4. Ejecuta `airflow-init`.
5. Ejecuta `redshift-init`.
6. Inicia los servicios principales de Airflow.
7. Inicia dbt.

No es necesario ejecutar manualmente:

- `docker compose up -d postgres`
- `docker compose run --rm airflow-init`
- `python -m src.redshift_utils crear-tablas`

La inicialización queda integrada en Docker Compose.

---

## 5. Verificar los servicios

Ejecutar:

```powershell
docker compose ps -a
```

### Estados esperados

| Servicio | Estado esperado |
|---|---|
| postgres | Up (healthy) |
| airflow-init | Exited (0) |
| redshift-init | Exited (0) |
| airflow-api-server | Up |
| airflow-scheduler | Up |
| airflow-dag-processor | Up |
| dbt | Up |

Los servicios de inicialización deben finalizar correctamente.

No necesitan permanecer ejecutándose.

### Verificar la conexión con PostgreSQL

Ejecutar:

```powershell
docker compose exec airflow-scheduler airflow db check
```

Resultado esperado:

```text
Connection successful.
```

Esto confirma que Airflow puede conectarse a su base de metadatos.

Si aparece un error de autenticación, revisar la sección 3.2 y `docs/troubleshooting.md`.

---

## 6. Inicialización de Amazon Redshift

Antes de ejecutar el pipeline, verificar que:

- El esquema configurado exista.
- El usuario tenga permisos suficientes.
- El clúster sea accesible.
- Las credenciales sean correctas.

El proyecto incluye:

`sql/create_tables.sql`

Este archivo contiene la definición de la tabla inicial `clima_raw`.

### Creación automática

Durante el arranque, Docker Compose ejecuta el servicio `redshift-init`.

Este servicio utiliza:

```powershell
python -m src.redshift_utils crear-tablas
```

La función ejecuta una sentencia SQL:

```sql
CREATE TABLE IF NOT EXISTS
```

Esto permite crear la tabla cuando no existe y evitar recrearla cuando ya está creada.

El esquema debe existir previamente.

### Verificar la conexión

Desde un entorno Python configurado:

```powershell
python -m src.redshift_utils probar-conexion
```

### Verificar los datos

```powershell
python -m src.redshift_utils validar-carga
```

Estos comandos son opcionales y están destinados a tareas de diagnóstico.

---

## 7. Verificar dbt

### Comprobar la conexión con Redshift

Ejecutar:

```powershell
docker compose exec dbt dbt debug --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

Resultado esperado:

```text
Connection test: [OK connection ok]
All checks passed!
```

### Validar el proyecto

Ejecutar:

```powershell
docker compose exec dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

Este comando comprueba que dbt pueda interpretar el proyecto.

No ejecuta las transformaciones SQL ni modifica los datos de Redshift.

### Ejecutar los tests de dbt

```powershell
docker compose exec dbt dbt test --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

El proyecto incluye cuatro tests de calidad.

---

## 8. Verificar Airflow

### Comprobar errores de importación

Ejecutar:

```powershell
docker compose exec airflow-scheduler airflow dags list-import-errors
```

Resultado esperado:

```text
No data found
```

### Consultar los DAGs

Ejecutar:

```powershell
docker compose exec airflow-scheduler airflow dags list
```

Debe aparecer:

`clima_argentina`

### Consultar las tareas

```powershell
docker compose exec airflow-scheduler airflow tasks list clima_argentina
```

Deberían aparecer:

- `procesar_clima`
- `cargar_redshift`
- `ejecutar_dbt`

---

## 9. Ejecutar el pipeline

Abrir Airflow:

http://localhost:8080

Seleccionar el DAG:

`clima_argentina`

El DAG ejecuta tres tareas:

1. Extrae, transforma y valida los datos meteorológicos.
2. Genera Parquet y carga los datos en Redshift.
3. Ejecuta los modelos y tests de dbt.

### Ejecución automática

El DAG está programado diariamente a las 12:00, hora argentina.

La fecha de procesamiento depende del intervalo de Airflow y de la variable:

`CLIMA_DIAS_RETRASO`

El valor predeterminado es 1, correspondiente a D-1.

### Ejecución manual

Desde Airflow se puede seleccionar una fecha específica.

Ejemplo:

```json
{
  "fecha": "2026-12-15"
}
```

La fecha manual tiene prioridad sobre el retraso configurado.

**Importante:** reprocesar una fecha reemplaza los registros existentes de esa fecha en Redshift.

### Verificar la ejecución

Las tres tareas deben finalizar correctamente:

- `procesar_clima`.
- `cargar_redshift`.
- `ejecutar_dbt`.

---

## 10. Ejecutar tests locales

Se recomienda utilizar Python 3.12.

### Instalar dependencias de desarrollo

```powershell
python -m pip install -r requirements-dev.txt
```

### Ejecutar pytest

```powershell
python -m pytest tests/ -v
```

### Ejecutar Ruff

```powershell
python -m ruff check src tests airflow/dags dbt/dbt_service.py
```

### Ejecutar las verificaciones con Makefile

Si GNU Make está disponible:

```powershell
make check
```

Este comando ejecuta Ruff y pytest.

---

## 11. Detener los servicios

Para detener los servicios:

```powershell
docker compose down
```

Este comando elimina los contenedores y la red, pero conserva los volúmenes persistentes.

**No ejecutar:**

```powershell
docker compose down -v
```

Salvo que se quiera eliminar también el almacenamiento persistente.

Eliminar el volumen de PostgreSQL puede provocar la pérdida del historial de ejecuciones y otros metadatos de Airflow.

---

## 12. Consideraciones sobre reproducibilidad

La inicialización automática fue verificada durante el desarrollo.

Se comprobó que:

- PostgreSQL inicia correctamente.
- `airflow-init` termina con código 0.
- `redshift-init` termina con código 0.
- Airflow reconoce el DAG.
- No existen errores de importación.
- El pipeline completo finaliza exitosamente.

La prueba se realizó utilizando un volumen PostgreSQL existente.

Todavía queda pendiente validar una instalación completamente limpia en otro entorno.

El proyecto requiere credenciales y conectividad autorizada a Amazon Redshift.