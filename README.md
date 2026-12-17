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
- Inicialización automática de Airflow y de la tabla raw de Redshift mediante Docker Compose.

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

**Docker Compose** permite ejecutar Airflow, PostgreSQL y el servicio dbt en contenedores. **Amazon Redshift es externo a Docker Compose**.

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

### Validación previa al almacenamiento

`src/extract.py` primero extrae, transforma y valida todas las ciudades; solo después comienza a guardar los archivos Parquet. Así, una falla de API o validación evita iniciar escrituras nuevas. **Esto no garantiza publicación atómica si falla la escritura en disco.**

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

> Durante el desarrollo se utiliza `dev`. Después del PR final a `main`, se actualizará esta instrucción para la rama de entrega.

### Configurar variables de entorno

Crear `.env` a partir de `.env.example`.

En PowerShell:

```powershell
Copy-Item .env.example .env
```

Completar las credenciales y los tokens correspondientes al entorno. El archivo `.env` está excluido de Git.

El proyecto incluye `dbt/clima_dbt/profiles.yml`, que utiliza `env_var()` para obtener las credenciales.

**Nota:** las variables de entorno ya definidas en PowerShell pueden tener prioridad sobre `.env` al ejecutar Docker Compose. Si hay un error de autenticación, comprobar posibles valores en conflicto sin mostrar contraseñas.

### Construir e iniciar Docker

Una vez configurado `.env`, ejecutar desde la raíz del proyecto:

```powershell
docker compose up -d --build
```

Docker Compose inicia PostgreSQL, espera su estado saludable, ejecuta `airflow-init` y `redshift-init`, y levanta Airflow y dbt. No hace falta ejecutar manualmente los comandos de inicialización.

`redshift-init` crea o verifica `clima_raw` mediante `CREATE TABLE IF NOT EXISTS`; **el esquema de Redshift debe existir previamente y el usuario debe tener permisos**.

Verificar los servicios:

```powershell
docker compose ps -a
```

`airflow-init` y `redshift-init` deben mostrar `Exited (0)`; PostgreSQL debe estar saludable y los servicios principales activos.

Acceder a Airflow: http://localhost:8080

La instalación detallada se encuentra en [docs/instalacion.md](docs/instalacion.md).

---

## 5. Configurar Redshift

El proyecto utiliza la tabla `clima_raw`. Su definición se encuentra en `sql/create_tables.sql`.

**La tabla se crea o verifica automáticamente** durante `docker compose up` mediante el servicio `redshift-init`, que llama a `src.redshift_utils.crear_tablas()`. No es necesario ejecutar la creación manualmente durante un arranque normal.

El esquema configurado en `REDSHIFT_SCHEMA` debe existir previamente; Redshift es un servicio externo y requiere conectividad y credenciales autorizadas.

### Comandos principales (diagnóstico o mantenimiento)

```bash
python -m src.redshift_utils --help
```

Verificar conexión:

```bash
python -m src.redshift_utils probar-conexion
```

Crear o verificar la tabla manualmente, solo si se necesita:

```bash
python -m src.redshift_utils crear-tablas
```

Validar registros y duplicados:

```bash
python -m src.redshift_utils validar-carga
```

**Importante:** `crear-tablas` ejecuta SQL y puede modificar objetos. Debe utilizarse únicamente sobre el esquema autorizado. Los comandos Python locales requieren las dependencias y variables de entorno configuradas.

---

## 6. Orquestación con Airflow

El DAG principal es `clima_argentina` y contiene tres tareas:

| Tarea | Función |
|---|---|
| `procesar_clima` | Extrae, transforma, valida y genera Parquet |
| `cargar_redshift` | Carga los datos en Redshift |
| `ejecutar_dbt` | Construye modelos y ejecuta tests |

### Ejecución automática

El DAG está programado diariamente a las 12:00, hora argentina. La fecha se calcula a partir del intervalo de datos de Airflow y del retraso configurado.

### Reprocesamiento manual

Desde **Trigger → Ejecución única** se puede indicar:

```json
{
  "fecha": "2026-12-12"
}
```

La fecha manual tiene prioridad sobre el cálculo automático. Esto permite reprocesar fechas históricas sin modificar el código.

### Configuración dinámica con Airflow Variables

El pipeline utiliza `CLIMA_DIAS_RETRASO`, que configura cuántos días anteriores procesa automáticamente.

| Valor | Comportamiento |
|---|---|
| `1` | Procesa D-1 |
| `2` | Procesa D-2 |
| `3` | Procesa D-3 |

El valor predeterminado es `1`. La configuración puede modificarse desde **Airflow → Admin → Variables**, sin cambiar el código. La lógica se encuentra en `src/fechas.py`. Se aceptan retrasos enteros entre 1 y 30 días.

### Validación de Airflow Variables

El 14/12/2026 se ejecutó un DAG de diagnóstico para verificar la lectura de la variable.

Los logs confirmaron:

```text
CLIMA_DIAS_RETRASO: 1
Fecha calculada: 2026-12-13
```

La tarea terminó correctamente. También se realizaron tests unitarios para D-1, D-2, fechas manuales, prioridad de la fecha manual y valores inválidos. La prueba de diagnóstico no modificó Redshift.

---

## 7. Transformaciones con dbt

El proyecto implementa dos modelos.

### stg_clima

Modelo de staging que lee `clima_raw`, prepara las mediciones horarias y expone los datos mediante una vista.

### mart_clima_diario

Modelo analítico que calcula temperatura promedio, máxima y mínima, humedad promedio, precipitación total, velocidad promedio del viento y cantidad de mediciones. Se materializa como tabla en Redshift.

### Ejecutar dbt

```bash
docker compose exec dbt dbt build --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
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
- Falla de extracción antes de guardar nuevos Parquet.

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
docker compose exec dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

### Integración continua

El workflow `.github/workflows/tests.yml` se ejecuta ante push y pull requests hacia `dev` y `main`. Incluye instalación de dependencias, Ruff, pytest, dbt parse y Gitleaks. Utiliza Python 3.12 y caché de pip.

### Detección de secretos con Gitleaks

GitHub Actions ejecuta Gitleaks `v8.24.3` mediante Docker. El análisis examina el historial Git disponible, detecta posibles contraseñas, tokens y claves, oculta los valores mediante `--redact` y hace fallar el workflow si encuentra posibles secretos.

La verificación se ejecutó correctamente en GitHub Actions. También se realizó un análisis local que terminó con:

```text
22 commits scanned
no leaks found
```

Esto no garantiza la ausencia absoluta de secretos, pero incorpora un control preventivo automatizado.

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

Para utilizarlo se necesita GNU Make. Se verificó `make help` mediante Docker y el funcionamiento de `make check`. En Windows también pueden ejecutarse directamente los comandos equivalentes.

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

El 14/12/2026 se ejecutó el DAG para procesar `2026-12-12`. Las tres tareas (`procesar_clima`, `cargar_redshift` y `ejecutar_dbt`) finalizaron correctamente. Después se repitió la ejecución para la misma fecha.

### Resultados en Redshift

| Validación | Antes | Después |
|---|---:|---:|
| Registros totales | 240 | 240 |
| Registros por ciudad | 48 | 48 |
| Duplicados | 0 | 0 |

Para el 12/12/2026 se verificaron 24 registros por cada una de las cinco ciudades. **Resultado:** el reprocesamiento no incrementó la cantidad de registros ni generó duplicados.

### Verificación adicional: 15/12/2026

Se comprobó que la fecha `2026-12-15` tenía 120 registros y cero duplicados por ciudad y fecha/hora. Se reprocesó la misma fecha y se confirmó nuevamente el resultado esperado: **120 registros y cero duplicados**.

### Resultado de dbt

En una ejecución integral:

```text
Completed successfully
PASS=6 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=6
```

Se ejecutaron correctamente 2 modelos y 4 tests de calidad. Estas pruebas validaron el funcionamiento conjunto de Airflow, Python, Redshift y dbt en desarrollo.

### Ejecución integral posterior a la inicialización automática

El 17/12/2026 se ejecutó manualmente `clima_argentina` después de actualizar las dependencias de Docker Compose. Las tareas `procesar_clima`, `cargar_redshift` y `ejecutar_dbt` terminaron con estado **Exitoso**.

---

## Puntos extra: Modelado y datos

### ELT en capas (+3 puntos potenciales)

El proyecto separa los datos crudos de sus transformaciones analíticas:

- `clima_raw`: mediciones meteorológicas horarias cargadas en Amazon Redshift.
- `stg_clima`: vista de staging que expone las mediciones y deriva la columna `fecha`.
- `mart_clima_diario`: tabla de indicadores agregados por ciudad y fecha.

Las transformaciones SQL se ejecutan dentro de Redshift mediante dbt.

**Evidencia de implementación:**
- `sql/create_tables.sql`
- `dbt/clima_dbt/models/staging/stg_clima.sql`
- `dbt/clima_dbt/models/marts/mart_clima_diario.sql`

### Data mart (+2 puntos potenciales)

`mart_clima_diario` es una tabla de consumo analítico cuya **granularidad es una fila por ciudad y fecha**. Calcula temperatura promedio, mínima y máxima, humedad promedio, precipitación total, velocidad promedio del viento y cantidad de mediciones.

Está materializada como tabla en Redshift y cuenta con tests de calidad.

**Evidencia de implementación:**
- `dbt/clima_dbt/models/marts/mart_clima_diario.sql`
- `dbt/clima_dbt/tests/test_calidad_clima.sql`
- YAML de documentación y tests del mart en `dbt/clima_dbt/models/`.

| Extra de Modelado y datos | Puntos potenciales |
|---|---:|
| ELT en capas | 3 |
| Data mart | 2 |
| **Total del bloque** | **5** |

Estos son puntos **solicitados, no otorgados**. Su reconocimiento depende de la evaluación docente. Las evidencias incluyen la ejecución exitosa de dbt y sus tests.

---

## 11. Limitaciones y mejoras futuras

El proyecto está orientado a desarrollo y demostración. Las principales mejoras futuras son:

- Mapeo dinámico de ciudades en Airflow.
- Optimización de consultas SQL en Redshift.
- Evaluación de cargas mediante S3 y COPY.
- Materializaciones incrementales en dbt.
- Tests de integración adicionales.
- Alertas automáticas ante fallas.
- Mayor cobertura de tests.
- Mejoras de seguridad para producción.
- Publicación atómica de archivos Parquet.
- Validación de instalación en una computadora limpia.

La disponibilidad de datos D-1 se verificó para las cinco ciudades el 14/12/2026, pero no se garantiza que Open-Meteo publique siempre los datos completos antes del horario programado. El retraso configurable mediante Airflow Variables permite adaptar la fecha automática sin modificar el código.

**Alcance de la prueba de Docker:** la inicialización automática y la ejecución del DAG funcionaron en el entorno existente; no se ha probado aún una instalación completamente limpia sin volúmenes previos.

---

## 12. Documentación adicional

Para obtener instrucciones detalladas:

- [Guía de instalación](docs/instalacion.md)
- [Solución de problemas](docs/troubleshooting.md)

Estas guías incluyen configuración, puesta en marcha, errores frecuentes y soluciones aplicadas durante el desarrollo.

---

## 13. Seguridad y control de versiones

El proyecto utiliza variables de entorno para configurar credenciales. No deben publicarse `.env`, contraseñas reales, tokens de autenticación, archivos Parquet generados ni logs sensibles.

El archivo `profiles.yml` utiliza `env_var()` y no contiene credenciales escritas directamente. Gitleaks se ejecuta automáticamente en CI para detectar posibles secretos.

El proyecto utiliza dos ramas: `dev` (desarrollo) y `main` (versión principal). La integración de `dev` a `main` se realizará mediante Pull Request cuando finalice la preparación del TP.

La implementación está diseñada para desarrollo y demostración, no para producción sin controles adicionales.

---

## 14. Video de defensa

**Pendiente:** incorporar el enlace al video de defensa de 10–12 minutos antes de la entrega.

---

## Autora

**Solange Micaela Maida Moreyra**

Trabajo Práctico de Data Engineering Applications  
Instituto Tecnológico de Buenos Aires (ITBA)
