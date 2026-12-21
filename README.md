# 🌤️ Clima Argentina

### Pipeline de Data Engineering con Apache Airflow, Amazon Redshift y dbt

[![CI](https://github.com/smoreyra/clima-argentina/actions/workflows/tests.yml/badge.svg?branch=dev)](https://github.com/smoreyra/clima-argentina/actions/workflows/tests.yml)

Proyecto desarrollado para el Trabajo Práctico de **Data Engineering Applications del ITBA**.

Clima Argentina implementa un pipeline automatizado que obtiene datos meteorológicos históricos desde Open-Meteo, los procesa con Python, los almacena en Parquet, los carga en Amazon Redshift y genera indicadores analíticos mediante dbt.

Apache Airflow orquesta las ejecuciones y Docker Compose permite reproducir el entorno.

## 🚀 Características principales

- Extracción incremental desde Open-Meteo.
- Cinco ciudades argentinas configuradas dinámicamente.
- Almacenamiento particionado en Parquet.
- Carga transaccional e idempotente en Redshift.
- Arquitectura ELT con modelos staging y mart.
- Transformaciones y tests de calidad mediante dbt.
- Validaciones de nulos, rangos, duplicados y completitud horaria.
- Ejecuciones automáticas y reprocesamiento manual de fechas.
- Configuración dinámica mediante Airflow Variables.
- Tests unitarios con pytest y mocks.
- Linting con Ruff.
- Detección de secretos mediante Gitleaks.
- Integración continua con GitHub Actions.
- Automatización de comandos mediante Makefile.
- Dependencias con versiones fijas.

---

## 1. Arquitectura

El pipeline implementa una arquitectura ELT:

```text
Open-Meteo API
      |
      v
Python - Extracción
      |
      v
Validación de calidad
      |
      v
Archivos Parquet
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

**Apache Airflow** administra la ejecución, las dependencias entre tareas, los reintentos y los logs.

**Docker Compose** permite ejecutar Airflow, PostgreSQL y el servicio dbt en contenedores.

### Tecnologías

| Tecnología | Función |
|---|---|
| Python 3.12 | Extracción y procesamiento |
| Open-Meteo | Fuente meteorológica |
| Pandas | Transformación y validación |
| PyArrow | Almacenamiento Parquet |
| Apache Airflow 3.1.0 | Orquestación |
| Amazon Redshift | Data Warehouse |
| dbt Core 1.11.2 | Transformaciones SQL |
| dbt Redshift 1.11.2 | Adaptador de Redshift |
| PostgreSQL 16 | Metadatos de Airflow |
| Docker Compose | Contenedores |
| pytest | Tests automatizados |
| Ruff | Calidad de código |
| Gitleaks | Detección de secretos |
| GitHub Actions | Integración continua |

---

## 2. Datos meteorológicos

El proyecto procesa inicialmente cinco ciudades:

- Buenos Aires
- Córdoba
- Rosario
- Mendoza
- Bariloche

Las ciudades y coordenadas están centralizadas en `src/config.py`.

Es posible incorporar nuevas ciudades sin modificar la lógica principal de extracción y carga.

### Variables meteorológicas

Para cada ciudad se obtienen:

- Fecha y hora.
- Temperatura.
- Humedad relativa.
- Precipitación.
- Velocidad del viento.

Los datos tienen frecuencia horaria.

Para un día completo se esperan:

- 24 mediciones por ciudad.
- 120 registros para las cinco ciudades.

### Validaciones de calidad

El módulo `src/validators.py` comprueba:

1. Existencia de registros y columnas obligatorias.
2. Fechas válidas.
3. Ausencia de duplicados por ciudad y fecha/hora.
4. Ausencia de mediciones meteorológicas nulas.
5. Temperatura dentro del rango configurado.
6. Humedad entre 0 y 100 %.
7. Precipitación y viento no negativos.
8. Exactamente 24 mediciones por ciudad y día.
9. Horas completas entre 00:00 y 23:00.
10. Correspondencia con la fecha solicitada.

Si alguna validación falla, el pipeline interrumpe el procesamiento para evitar cargar información incorrecta.

La validación horaria está diseñada para la zona `America/Argentina/Buenos_Aires`.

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

### Organización del código

| Archivo | Responsabilidad |
|---|---|
| `config.py` | Ciudades, directorios y nombres de archivos |
| `extract.py` | Extracción, transformación y Parquet |
| `fechas.py` | Selección de fecha y retraso configurable |
| `validators.py` | Validaciones de calidad |
| `load_redshift.py` | Carga transaccional |
| `redshift_connection.py` | Conexión a Redshift |
| `redshift_utils.py` | CLI de consultas y administración |

---

## 4. Inicio rápido

### Requisitos

- Git.
- Docker Desktop con Docker Compose.
- Acceso a Internet.
- Credenciales autorizadas de Amazon Redshift.
- Conectividad al clúster.
- Puerto local 8080 disponible.

### Clonar el repositorio

```bash
git clone https://github.com/smoreyra/clima-argentina.git
cd clima-argentina
git checkout dev
```

### Configurar variables de entorno

Crear `.env` a partir de `.env.example`.

En PowerShell:

```powershell
Copy-Item .env.example .env
```

Completar las credenciales y los tokens correspondientes al entorno.

El archivo `.env` está excluido de Git.

El proyecto incluye `dbt/clima_dbt/profiles.yml`, que utiliza `env_var()` para obtener las credenciales.

### Construir e iniciar Docker

```bash
docker compose config --quiet
docker compose build
docker compose up -d postgres
docker compose run --rm airflow-init
docker compose up -d airflow-api-server airflow-scheduler airflow-dag-processor dbt
```

Verificar los servicios:

```bash
docker compose ps
```

Acceder a Airflow:

http://localhost:8080

La instalación detallada se encuentra en [docs/instalacion.md](docs/instalacion.md).

---

## 5. Configurar Redshift

El proyecto utiliza la tabla `clima_raw`.

Su definición se encuentra en `sql/create_tables.sql`.

El módulo `src/redshift_utils.py` incluye un CLI para administrar y consultar Redshift.

### Comandos principales

```bash
python -m src.redshift_utils --help
```

Verificar conexión:

```bash
python -m src.redshift_utils probar-conexion
```

Crear o verificar la tabla inicial:

```bash
python -m src.redshift_utils crear-tablas
```

Validar registros y duplicados:

```bash
python -m src.redshift_utils validar-carga
```

**Importante:** `crear-tablas` ejecuta SQL y puede modificar objetos. Debe utilizarse únicamente sobre el schema autorizado.

---

## 6. Orquestación con Airflow

El DAG principal es:

`clima_argentina`

Contiene tres tareas:

| Tarea | Función |
|---|---|
| `procesar_clima` | Extrae, transforma, valida y genera Parquet |
| `cargar_redshift` | Carga los datos en Redshift |
| `ejecutar_dbt` | Construye modelos y ejecuta tests |

### Ejecución automática

El DAG está programado diariamente a las 12:00, hora argentina.

La fecha se calcula a partir del intervalo de datos de Airflow y del retraso configurado.

### Reprocesamiento manual

Desde **Trigger → Ejecución única** se puede indicar:

```json
{
  "fecha": "2026-12-12"
}
```

La fecha manual tiene prioridad sobre el cálculo automático.

Esto permite reprocesar fechas históricas sin modificar el código.

### Configuración dinámica con Airflow Variables

El pipeline utiliza:

`CLIMA_DIAS_RETRASO`

Esta variable permite configurar cuántos días anteriores procesa automáticamente.

| Valor | Comportamiento |
|---|---|
| `1` | Procesa D-1 |
| `2` | Procesa D-2 |
| `3` | Procesa D-3 |

El valor predeterminado es `1`.

La configuración puede modificarse desde **Airflow → Admin → Variables**, sin cambiar el código.

La lógica se encuentra en `src/fechas.py`.

Se aceptan retrasos enteros entre 1 y 30 días.

### Validación de Airflow Variables

El 14/12/2026 se ejecutó un DAG de diagnóstico para verificar la lectura de la variable.

Los logs confirmaron:

```text
CLIMA_DIAS_RETRASO: 1
Fecha calculada: 2026-12-13
```

La tarea terminó correctamente.

También se realizaron tests unitarios para:

- D-1.
- D-2.
- Fechas manuales.
- Prioridad de la fecha manual.
- Fechas y valores inválidos.

La prueba de diagnóstico no modificó Redshift.

Esta funcionalidad permite configurar dinámicamente el retraso de procesamiento desde Airflow, sin modificar el código del pipeline.

---

## 7. Transformaciones con dbt

El proyecto implementa dos modelos.

### stg_clima

Modelo de staging que:

- Lee `clima_raw`.
- Prepara las mediciones horarias.
- Expone los datos mediante una vista.

### mart_clima_diario

Modelo analítico que calcula:

- Temperatura promedio.
- Temperatura máxima y mínima.
- Humedad promedio.
- Precipitación total.
- Velocidad promedio del viento.
- Cantidad de mediciones.

Se materializa como una tabla en Redshift.

### Ejecutar dbt

```bash
docker compose run --rm dbt dbt build --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

La opción `--no-partial-parse` evita reutilizar el estado de parseo parcial que produjo errores durante las pruebas.

---

## 8. Tests y calidad

El proyecto incluye tests unitarios para:

- Validaciones meteorológicas.
- Extracción con requests mockeado.
- Transformación de datos.
- Carga a Redshift con conexión simulada.
- Manejo de errores y rollback.
- Fechas manuales y automáticas.
- Retraso configurable.
- Normalización de nombres de ciudades.

### Instalar dependencias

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

### Validar dbt

```bash
docker compose run --rm dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

### Integración continua

El workflow `.github/workflows/tests.yml` se ejecuta ante push y pull requests hacia `dev` y `main`.

Incluye:

1. Instalación de dependencias.
2. Ruff.
3. pytest.
4. dbt parse.
5. Gitleaks.

Las dependencias están definidas en:

- `requirements.txt`
- `requirements-dev.txt`

El workflow utiliza Python 3.12 y caché de pip.

### Detección de secretos con Gitleaks

GitHub Actions ejecuta Gitleaks para detectar posibles credenciales expuestas.

Se utiliza Gitleaks `v8.24.3` mediante Docker.

El análisis:

- Examina el historial Git disponible.
- Detecta posibles contraseñas, tokens y claves.
- Oculta los valores detectados mediante `--redact`.
- Hace fallar el workflow si encuentra posibles secretos.

La verificación se ejecutó correctamente en GitHub Actions.

También se realizó un análisis local que terminó con:

```text
22 commits scanned
no leaks found
```

Esto no garantiza la ausencia absoluta de secretos, pero incorpora un control preventivo automatizado.

Esta funcionalidad incorpora un control automático de seguridad que detecta posibles credenciales expuestas en el repositorio.

---

## 9. Automatización con Makefile

El proyecto incluye un Makefile para simplificar las tareas habituales.

| Comando | Función |
|---|---|
| `make help` | Mostrar comandos |
| `make test` | Ejecutar pytest |
| `make lint` | Ejecutar Ruff |
| `make check` | Ejecutar Ruff y pytest |
| `make config` | Validar Docker Compose |
| `make build` | Construir imágenes |
| `make up` | Iniciar servicios |
| `make down` | Detener servicios |
| `make ps` | Consultar servicios |
| `make logs` | Consultar logs |
| `make dbt-parse` | Validar dbt |

Para utilizarlo se necesita GNU Make.

Se verificó `make help` mediante Docker y se comprobó el funcionamiento de `make check`.

En Windows también pueden ejecutarse directamente los comandos equivalentes.

El Makefile simplifica la ejecución de pruebas, validaciones y operaciones habituales del proyecto.

---

## 10. Idempotencia y resultados

La carga a Redshift utiliza una estrategia de reemplazo por fecha:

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

### Prueba de idempotencia

El 14/12/2026 se ejecutó el DAG para procesar:

`2026-12-12`

Las tres tareas finalizaron correctamente:

- `procesar_clima`: Success.
- `cargar_redshift`: Success.
- `ejecutar_dbt`: Success.

Después se repitió la ejecución para la misma fecha.

### Resultados en Redshift

| Validación | Antes | Después |
|---|---:|---:|
| Registros totales | 240 | 240 |
| Registros por ciudad | 48 | 48 |
| Duplicados | 0 | 0 |

Para el 12/12/2026 se verificaron 24 registros por cada una de las cinco ciudades.

**Resultado:** el reprocesamiento no incrementó la cantidad de registros ni generó duplicados.

### Resultado de dbt

En la ejecución integral:

```text
Completed successfully

PASS=6 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=6
```

Se ejecutaron correctamente:

- 2 modelos.
- 4 tests de calidad.

Estas pruebas validaron el funcionamiento conjunto de Airflow, Python, Redshift y dbt en el entorno de desarrollo.

---

## 11. Limitaciones y mejoras futuras

Las principales mejoras futuras son:

- Mapeo dinámico de ciudades en Airflow.
- Optimización de consultas SQL en Redshift.
- Evaluación de cargas mediante S3 y COPY.
- Materializaciones incrementales en dbt.
- Tests de integración adicionales.
- Alertas automáticas ante fallas.
- Mayor cobertura de tests.
- Mejoras de seguridad para producción.
- Validación de instalación en una computadora limpia.

La disponibilidad de datos D-1 se verificó para las cinco ciudades el 14/12/2026, pero no se garantiza que Open-Meteo publique siempre los datos completos antes del horario programado.

El retraso configurable mediante Airflow Variables permite adaptar la fecha automática sin modificar el código.

---

## 12. Documentación adicional

Para obtener instrucciones detalladas:

- [Guía de instalación](docs/instalacion.md)
- [Solución de problemas](docs/troubleshooting.md)

Estas guías incluyen configuración, puesta en marcha, errores frecuentes y soluciones aplicadas durante el desarrollo.

---

## 13. Seguridad y control de versiones

El proyecto utiliza variables de entorno para configurar credenciales.

No deben publicarse:

- `.env`
- Contraseñas reales.
- Tokens de autenticación.
- Archivos Parquet generados.
- Logs sensibles.

El archivo `profiles.yml` utiliza `env_var()` y no contiene credenciales escritas directamente.

Gitleaks se ejecuta automáticamente en CI para detectar posibles secretos.

El proyecto utiliza dos ramas:

- `dev`: desarrollo.
- `main`: versión principal.

La integración de `dev` a `main` se realizará mediante Pull Request cuando finalice la preparación del TP.

La implementación está diseñada para desarrollo y demostración, no para producción sin controles adicionales.

## 14. Conclusiones

El resultado es un proceso automatizado que obtiene, valida, almacena y transforma datos meteorológicos en indicadores diarios. En una empresa esto importa porque los modelos analíticos necesitan datos completos, consistentes y disponibles.

En una aseguradora, por ejemplo, estos datos meteorológicos podrían servir como variables de entrada para modelos de predicción de siniestros. Al combinarlos con ubicación, exposición, pólizas e historial de siniestros, sería posible analizar patrones de riesgo. El clima solo no predice un siniestro, pero un pipeline confiable permite construir ese análisis.

---

## Autora

**Solange Micaela Moreyra Maida**

Trabajo Práctico de Data Engineering Applications
Instituto Tecnológico de Buenos Aires (ITBA)
