# 🌤️ Clima Argentina

### Pipeline de Data Engineering con Airflow, Amazon Redshift y dbt

https://github.com/smoreyra/clima-argentina/actions/workflows/tests.yml/badge.svg?branch=dev](https://github.com/smoreyra/clima-argentina/actions/workflows/tests.yml)

Proyecto desarrollado para el Trabajo Práctico de **Data Engineering Applications del ITBA**.

Clima Argentina implementa un pipeline automatizado que obtiene datos meteorológicos históricos desde Open-Meteo, los procesa con Python, los almacena en Parquet, los carga en Amazon Redshift y genera indicadores analíticos mediante dbt.

El pipeline está orquestado con Apache Airflow y utiliza Docker Compose para facilitar su ejecución y reproducibilidad.

## 🚀 Características principales

- Extracción de datos desde Open-Meteo.
- Procesamiento de cinco ciudades argentinas.
- Configuración dinámica de ciudades.
- Almacenamiento en archivos Parquet.
- Carga transaccional e idempotente en Redshift.
- Transformaciones SQL mediante dbt.
- Validaciones automáticas de calidad.
- Ejecución programada mediante Airflow.
- Reprocesamiento manual de fechas.
- Tests unitarios con pytest.
- Calidad de código mediante Ruff.
- Integración continua con GitHub Actions.
- Automatización de comandos mediante Makefile.
- Configuración mediante variables de entorno.

---

## 1. Arquitectura

El pipeline sigue una arquitectura ELT:

```text
             Open-Meteo API
                   |
                   v
          Python - Extracción
                   |
                   v
          Validación de datos
                   |
                   v
             Parquet
                   |
                   v
        Amazon Redshift
             clima_raw
                   |
                   v
          dbt - stg_clima
                   |
                   v
       dbt - mart_clima_diario
                   |
                   v
         Tests de calidad
```

**Apache Airflow** orquesta las tareas y administra sus dependencias, reintentos y ejecuciones.

**Docker Compose** permite ejecutar los servicios en contenedores independientes.

### Tecnologías

| Tecnología | Función |
|---|---|
| Python 3.12 | Extracción y procesamiento |
| Open-Meteo | Fuente de datos meteorológicos |
| Pandas | Transformación y validación |
| PyArrow | Archivos Parquet |
| Apache Airflow 3 | Orquestación |
| Amazon Redshift | Data Warehouse |
| dbt Core 1.11.2 | Transformaciones SQL |
| PostgreSQL 16 | Metadatos de Airflow |
| Docker Compose | Contenedores |
| pytest | Tests unitarios |
| Ruff | Calidad del código |
| GitHub Actions | Integración continua |

---

## 2. Datos meteorológicos

El proyecto procesa inicialmente cinco ciudades:

- Buenos Aires
- Córdoba
- Rosario
- Mendoza
- Bariloche

Las ciudades y coordenadas están centralizadas en:

`src/config.py`

Es posible incorporar nuevas ciudades sin modificar la lógica principal del pipeline.

### Variables

Para cada ciudad se obtienen:

- Fecha y hora.
- Temperatura.
- Humedad relativa.
- Precipitación.
- Velocidad del viento.

Los datos tienen frecuencia horaria.

Para un día completo se esperan:

- 24 mediciones por ciudad.
- 120 registros diarios para las cinco ciudades.

### Calidad de datos

El módulo `src/validators.py` verifica:

- Existencia de registros.
- Columnas obligatorias.
- Fechas válidas.
- Ausencia de duplicados.
- Ausencia de mediciones nulas.
- Rangos válidos de temperatura y humedad.
- Precipitación y viento no negativos.
- Exactamente 24 mediciones por ciudad y día.
- Horas completas entre 00:00 y 23:00.
- Correspondencia con la fecha solicitada.

Si alguna validación falla, el pipeline detiene el procesamiento antes de cargar datos incorrectos.

---

## 3. Estructura del proyecto

```text
clima-argentina/
|
|-- .github/workflows/
|   |-- tests.yml
|
|-- airflow/
|   |-- dags/
|   |   |-- clima_argentina_dag.py
|   |-- Dockerfile
|
|-- dbt/
|   |-- Dockerfile
|   |-- dbt_service.py
|   |-- clima_dbt/
|       |-- dbt_project.yml
|       |-- profiles.yml
|       |-- models/
|       |-- tests/
|
|-- src/
|   |-- config.py
|   |-- extract.py
|   |-- fechas.py
|   |-- load_redshift.py
|   |-- redshift_connection.py
|   |-- redshift_utils.py
|   |-- validators.py
|
|-- tests/
|   |-- test_api.py
|   |-- test_extract.py
|   |-- test_fechas.py
|   |-- test_load_redshift.py
|   |-- test_transform.py
|
|-- sql/
|   |-- create_tables.sql
|
|-- docs/
|   |-- instalacion.md
|   |-- troubleshooting.md
|
|-- docker-compose.yml
|-- Dockerfile
|-- Makefile
|-- requirements.txt
|-- requirements-dev.txt
|-- pytest.ini
|-- .env.example
|-- .gitignore
|-- README.md
```

Los archivos generados, logs, entornos virtuales y credenciales reales no deben publicarse en GitHub.

---

## 4. Inicio rápido

### Requisitos

- Git.
- Docker Desktop con Docker Compose.
- Acceso a Internet.
- Credenciales autorizadas de Amazon Redshift.
- Acceso de red al clúster.
- Puerto 8080 disponible.

### Clonar el repositorio

```bash
git clone https://github.com/smoreyra/clima-argentina.git
cd clima-argentina
git checkout dev
```

### Configurar variables de entorno

Crear una copia de `.env.example`.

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

El archivo `.env` contiene información sensible y está excluido de Git.

El proyecto ya incluye `dbt/clima_dbt/profiles.yml`, que utiliza `env_var()` para obtener las credenciales.

No es necesario modificar manualmente las referencias al schema en los modelos SQL.

### Construir los contenedores

```bash
docker compose config --quiet
docker compose build
```

### Inicializar Airflow

```bash
docker compose up -d postgres
docker compose run --rm airflow-init
```

### Iniciar servicios

```bash
docker compose up -d airflow-api-server airflow-scheduler airflow-dag-processor dbt
```

### Verificar

```bash
docker compose ps
```

Acceder a Airflow:

http://localhost:8080

---

## 5. Configurar Redshift

El proyecto utiliza una tabla de origen:

`clima_raw`

La definición SQL se encuentra en:

`sql/create_tables.sql`

El módulo `src/redshift_utils.py` incorpora un CLI para administrar y verificar objetos de Redshift.

### Consultar comandos disponibles

```bash
python -m src.redshift_utils --help
```

### Verificar conexión

```bash
python -m src.redshift_utils probar-conexion
```

### Crear la tabla inicial

```bash
python -m src.redshift_utils crear-tablas
```

### Verificar registros

```bash
python -m src.redshift_utils validar-carga
```

Estos comandos requieren las variables de entorno configuradas y conectividad autorizada.

**Importante:** `crear-tablas` ejecuta SQL y puede modificar objetos. Debe utilizarse únicamente sobre el schema autorizado.

---

## 6. Ejecutar el pipeline

Ingresar a Airflow y abrir:

`clima_argentina`

El DAG contiene tres tareas:

| Tarea | Función |
|---|---|
| `procesar_clima` | Extrae, transforma, valida y genera Parquet |
| `cargar_redshift` | Carga los datos mediante una transacción |
| `ejecutar_dbt` | Construye modelos y ejecuta tests |

### Ejecución automática

El DAG está programado diariamente a las 12:00, hora argentina.

Procesa la fecha correspondiente al intervalo de datos configurado.

### Ejecución manual

El DAG permite seleccionar una fecha desde la interfaz de Airflow.

En **Trigger → Ejecución única**, ingresar el parámetro:

```json
{
  "fecha": "2026-12-12"
}
```

Si no se indica una fecha, se utiliza el cálculo automático.

La lógica está centralizada en:

`src/fechas.py`

Esto permite reprocesar fechas históricas sin modificar el código.

**Advertencia:** una ejecución puede reemplazar registros de la fecha seleccionada en Redshift.

---

## 7. Transformaciones con dbt

El proyecto implementa dos modelos.

### stg_clima

Modelo de staging que:

- Lee los datos de `clima_raw`.
- Prepara las mediciones horarias.
- Expone los datos mediante una vista.

### mart_clima_diario

Modelo analítico que calcula:

- Temperatura promedio.
- Temperatura máxima.
- Temperatura mínima.
- Humedad promedio.
- Precipitación total.
- Velocidad promedio del viento.
- Cantidad de mediciones.

El mart se materializa como tabla en Redshift.

### Ejecutar dbt

```bash
docker compose run --rm dbt dbt build --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

La opción `--no-partial-parse` evita reutilizar el estado de parseo parcial que produjo errores durante las pruebas.

---

## 8. Tests y calidad

El proyecto incorpora pruebas unitarias para:

- Validaciones meteorológicas.
- Transformación de datos.
- Extracción con requests mockeado.
- Carga a Redshift con conexión simulada.
- Manejo de errores y rollback.
- Fechas manuales y automáticas.
- Normalización de nombres de ciudades.

### Instalar dependencias de desarrollo

Con Python 3.12:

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

### Validar dbt sin conectarse a Redshift

```bash
docker compose run --rm dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

### GitHub Actions

El workflow se encuentra en:

`.github/workflows/tests.yml`

Se ejecuta automáticamente ante push y pull requests hacia `dev` y `main`.

Verifica:

1. Instalación de dependencias.
2. Ruff.
3. pytest.
4. dbt parse.

El workflow utiliza Python 3.12 y dependencias con versiones fijadas.

---

## 9. Automatización con Makefile

El proyecto incorpora un Makefile para simplificar tareas habituales.

| Comando | Función |
|---|---|
| `make help` | Mostrar comandos disponibles |
| `make test` | Ejecutar pytest |
| `make lint` | Ejecutar Ruff |
| `make check` | Ejecutar Ruff y pytest |
| `make config` | Validar Docker Compose |
| `make build` | Construir imágenes |
| `make up` | Iniciar servicios |
| `make down` | Detener servicios |
| `make ps` | Consultar servicios |
| `make logs` | Consultar logs |
| `make dbt-parse` | Validar proyecto dbt |

Para utilizarlo se necesita GNU Make.

En Windows también pueden ejecutarse directamente los comandos equivalentes.

Se verificó `make help` mediante Docker y se ejecutaron correctamente pytest y Ruff.

La ejecución directa de `make check` queda pendiente de validar en un entorno con GNU Make y Python.

---

## 10. Idempotencia

La carga utiliza una estrategia de reemplazo por fecha:

```text
Validar datos
     |
     v
DELETE de la fecha
     |
     v
INSERT de registros
     |
     v
COMMIT
```

Si ocurre un error durante la transacción, se ejecuta rollback.

Esto permite reprocesar una fecha sin acumular registros duplicados en ejecuciones secuenciales.

### Prueba realizada

El 14/12/2026 se ejecutó el DAG para reprocesar:

`2026-12-12`

Las tres tareas finalizaron correctamente.

Después se repitió la ejecución para comprobar la idempotencia.

| Validación | Antes | Después |
|---|---:|---:|
| Registros totales | 240 | 240 |
| Registros por ciudad | 48 | 48 |
| Duplicados | 0 | 0 |

Para el 12/12/2026 se verificaron 24 registros por cada una de las cinco ciudades.

**Resultado:** el reprocesamiento no incrementó la cantidad de registros ni generó duplicados.

---

## 11. Resultados validados

Durante el desarrollo se comprobó:

- Extracción desde Open-Meteo.
- Generación de archivos Parquet.
- Validación de 24 mediciones por ciudad.
- Rechazo de datos incompletos y nulos.
- Carga transaccional en Redshift.
- Reprocesamiento sin duplicados.
- Ejecución completa del DAG.
- Construcción de modelos dbt.
- Ejecución de tests de calidad.
- GitHub Actions funcionando.

### Resultado de dbt

En la ejecución integral del 14/12/2026:

```text
Completed successfully

PASS=6 WARN=0 ERROR=0 SKIP=0
```

Se ejecutaron:

- 2 modelos.
- 4 tests de calidad.

La ejecución integral confirmó el funcionamiento conjunto de Airflow, Python, Redshift y dbt en el entorno de desarrollo.

---

## 12. Funcionalidades destacadas

### Modelado y datos

- Arquitectura ELT en capas.
- Modelo staging.
- Data mart analítico.
- Transformaciones mediante dbt.
- Tests de calidad de datos.

### Ingeniería de software

- Código modular.
- Configuración centralizada.
- Tests unitarios con mocks.
- Logging.
- Dependencias con versiones fijas.
- Integración continua.
- Automatización mediante Makefile.

### Orquestación

- DAG programado.
- Reintentos automáticos.
- Reprocesamiento manual de fechas.
- Control de concurrencia.
- Ejecución secuencial de extracción, carga y transformación.

Estas funcionalidades se presentan como evidencia para la evaluación de los requisitos y puntos extra del trabajo práctico.

La asignación definitiva de puntos corresponde al equipo docente.

---

## 13. Limitaciones y mejoras futuras

El proyecto está orientado a desarrollo y demostración.

Las mejoras identificadas incluyen:

- Mapeo dinámico de ciudades en Airflow.
- Optimización de consultas SQL en Redshift.
- Evaluación de cargas mediante S3 y COPY.
- Materializaciones incrementales en dbt.
- Tests de integración adicionales.
- Alertas automáticas ante fallas.
- Secret scanning en CI.
- Mayor cobertura de tests.
- Mejoras de seguridad para entornos productivos.
- Validación de instalación en una computadora limpia.

La disponibilidad de datos D-1 se verificó para las cinco ciudades en una fecha histórica, pero todavía no se garantiza que Open-Meteo publique siempre los datos completos antes del horario programado.

---

## 14. Documentación adicional

La documentación detallada se organiza en:

- `docs/instalacion.md`: instalación, configuración y puesta en marcha.
- `docs/troubleshooting.md`: errores frecuentes y soluciones.

El README resume las funcionalidades principales, las pruebas realizadas y los comandos esenciales.

---

## 15. Seguridad

El proyecto utiliza variables de entorno para configurar credenciales.

No deben publicarse:

- `.env`
- Contraseñas reales.
- Tokens.
- Archivos de datos generados.
- Logs sensibles.

El archivo `profiles.yml` utiliza `env_var()` y no contiene credenciales escritas directamente.

El servicio dbt utiliza autenticación mediante token.

La implementación está diseñada para desarrollo y demostración, no para producción sin controles adicionales.

---

## 16. Control de versiones

El proyecto utiliza las ramas:

- `dev`: desarrollo.
- `main`: versión principal.

Los cambios se validan mediante GitHub Actions.

La integración de `dev` a `main` se realizará mediante Pull Request cuando finalice la preparación del trabajo práctico.

---

## 17. Conclusión

Clima Argentina demuestra la implementación de un pipeline de Data Engineering automatizado, modular y reproducible.

Integra extracción de datos desde una API externa, procesamiento con Python, almacenamiento Parquet, carga idempotente en Redshift, transformaciones analíticas con dbt y orquestación mediante Airflow.

El proyecto incorpora controles de calidad, tests automatizados e integración continua.

La ejecución integral y el reprocesamiento de una misma fecha fueron validados exitosamente en el entorno de desarrollo.

---

## Autora

**Solange Micaela Maida Moreyra**

Trabajo Práctico de Data Engineering Applications
Instituto Tecnológico de Buenos Aires (ITBA)