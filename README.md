# 🌤️ Clima Argentina
## Pipeline de Data Engineering con Airflow, Redshift y dbt

Proyecto desarrollado para el Trabajo Práctico de Data Engineering Applications del ITBA.

El objetivo es construir un pipeline de datos meteorológicos automatizado, incremental, idempotente y reproducible mediante Docker.

El proyecto obtiene datos históricos de Open-Meteo para ciudades argentinas configuradas dinámicamente, los almacena en archivos Parquet, los carga en Amazon Redshift y utiliza dbt para generar indicadores analíticos y ejecutar controles de calidad.

La solución incorpora:

- Extracción y transformación con Python.
- Configuración centralizada de ciudades.
- Validaciones de calidad de datos.
- Almacenamiento particionado en Parquet.
- Carga transaccional e idempotente a Redshift.
- Transformaciones analíticas con dbt.
- Orquestación mediante Apache Airflow.
- Tests unitarios automatizados.
- Integración continua mediante GitHub Actions.
- Ejecución reproducible mediante Docker Compose.

---

## 1. Arquitectura del proyecto

El pipeline sigue este flujo:

```text
Open-Meteo
    |
    v
Python (extracción)
    |
    v
Validaciones de calidad
    |
    v
Archivos Parquet
    |
    v
Amazon Redshift (clima_raw)
    |
    v
dbt (stg_clima)
    |
    v
dbt (mart_clima_diario)
    |
    v
Tests de calidad
```

Apache Airflow se encarga de orquestar las etapas.

Docker Compose permite ejecutar los servicios en contenedores independientes.

### Tecnologías utilizadas

| Tecnología | Función |
|---|---|
| Python 3.12 | Extracción y procesamiento |
| Open-Meteo | API meteorológica |
| Pandas | Procesamiento y validación |
| PyArrow | Almacenamiento Parquet |
| Apache Airflow 3 | Orquestación |
| Amazon Redshift | Data Warehouse |
| dbt Core 1.11.2 | Transformaciones SQL |
| dbt Redshift 1.11.2 | Adaptador de Redshift |
| PostgreSQL 16 | Metadatos de Airflow |
| Docker Compose | Contenedores |
| pytest | Tests automatizados |
| Ruff | Calidad del código Python |
| GitHub Actions | Integración continua |
| Git y GitHub | Control de versiones |

---

## 2. Datos meteorológicos

El pipeline procesa información de cinco ciudades configuradas inicialmente:

- Buenos Aires.
- Córdoba.
- Rosario.
- Mendoza.
- Bariloche.

Las ciudades y sus coordenadas se administran desde:

`src/config.py`

La cantidad de ciudades no está fijada directamente en la lógica de extracción y carga.

Esto permite incorporar nuevas ciudades modificando la configuración centralizada.

### Variables meteorológicas

Para cada ciudad se obtienen:

- Fecha y hora.
- Temperatura.
- Humedad relativa.
- Precipitación.
- Velocidad del viento.

### Frecuencia de los datos

Los datos son horarios.

Para un día completo:

- 24 mediciones por ciudad.
- 5 ciudades configuradas inicialmente.
- 120 registros meteorológicos esperados.

La cantidad total de registros depende de las ciudades configuradas y las fechas procesadas.

### Calidad de los datos

Antes de almacenar o cargar información, el pipeline verifica:

1. Que existan registros.
2. Que estén presentes las columnas obligatorias.
3. Que las fechas sean válidas.
4. Que no existan duplicados por ciudad y fecha/hora.
5. Que cada ciudad tenga exactamente 24 mediciones por fecha.
6. Que las mediciones correspondan a las 24 horas del día.
7. Que las mediciones se encuentren en horas exactas.
8. Que no existan valores meteorológicos nulos.
9. Que la temperatura esté dentro del rango configurado.
10. Que la humedad esté entre 0 y 100 %.
11. Que la precipitación sea mayor o igual a cero.
12. Que la velocidad del viento sea mayor o igual a cero.
13. Que los registros correspondan a la fecha solicitada, cuando corresponda.

Las reglas están centralizadas en:

`src/validators.py`

Si los datos no cumplen las condiciones, la validación genera un error y evita continuar con la etapa correspondiente.

Esto es importante porque los datos históricos de Open-Meteo pueden no estar completamente disponibles inmediatamente después de finalizar un día.

El proyecto utiliza la zona horaria:

`America/Argentina/Buenos_Aires`

La regla de 24 horas está diseñada para esta configuración.

Si se incorporan zonas horarias con cambios de horario de verano, deberá revisarse.

---

## 3. Estructura del proyecto

```text
clima-argentina/
|
|-- .github/
|   |-- workflows/
|       |-- tests.yml
|
|-- airflow/
|   |-- dags/
|   |   |-- clima_argentina_dag.py
|   |-- Dockerfile
|   |-- logs/
|   |-- plugins/
|
|-- dbt/
|   |-- Dockerfile
|   |-- dbt_service.py
|   |
|   |-- clima_dbt/
|       |-- dbt_project.yml
|       |-- profiles.yml
|       |
|       |-- models/
|       |   |-- staging/
|       |   |   |-- _sources.yml
|       |   |   |-- stg_clima.sql
|       |   |
|       |   |-- marts/
|       |       |-- _mart_clima_diario.yml
|       |       |-- mart_clima_diario.sql
|       |
|       |-- tests/
|           |-- test_calidad_clima.sql
|
|-- src/
|   |-- config.py
|   |-- extract.py
|   |-- load_redshift.py
|   |-- redshift_connection.py
|   |-- redshift_utils.py
|   |-- validators.py
|
|-- tests/
|   |-- test_extract.py
|   |-- test_transform.py
|   |-- test_api.py
|   |-- test_load_redshift.py
|
|-- sql/
|   |-- create_tables.sql
|
|-- data/
|   |-- staging/
|
|-- docker-compose.yml
|-- Dockerfile
|-- requirements.txt
|-- requirements-dev.txt
|-- pytest.ini
|-- .dockerignore
|-- .gitignore
|-- .env.example
|-- README.md
```

### Organización del código

| Archivo | Responsabilidad |
|---|---|
| `config.py` | Configuración de ciudades y directorios |
| `extract.py` | Extracción, transformación y almacenamiento |
| `validators.py` | Reglas compartidas de calidad |
| `load_redshift.py` | Carga de datos a Redshift |
| `redshift_connection.py` | Creación de conexiones |
| `redshift_utils.py` | Creación de tablas, consultas y diagnósticos mediante CLI |

### Archivos sensibles y generados

No deben publicarse:

- `.env`
- Credenciales reales.
- Tokens de autenticación.
- Archivos Parquet generados.
- Logs que puedan contener información sensible.
- Entornos virtuales.
- Archivos temporales de ejecución.

El archivo `profiles.yml` está versionado porque utiliza variables de entorno y no contiene credenciales escritas directamente.

---

## 4. Requisitos para ejecutar el proyecto

Para replicar el proyecto se necesita:

1. Git.
2. Docker Desktop o Docker Engine con Docker Compose.
3. Acceso a Internet.
4. Credenciales autorizadas de Amazon Redshift.
5. Acceso de red al clúster de Redshift.
6. Puerto local 8080 disponible.

No es necesario instalar Airflow ni dbt directamente en Windows.

Ambas herramientas se ejecutan mediante Docker.

Para ejecutar los tests localmente se recomienda Python 3.12.

### Importante

Docker permite reproducir el entorno de ejecución, pero no proporciona automáticamente acceso a Redshift.

Si el clúster utiliza restricciones de red, puede ser necesario configurar una VPN.

---

## 5. Clonar el proyecto

Abrir una terminal y ejecutar:

```bash
git clone <URL_DEL_REPOSITORIO>
```

Ingresar al proyecto:

```bash
cd clima-argentina
```

Seleccionar la rama de desarrollo:

```bash
git checkout dev
```

Reemplazar `<URL_DEL_REPOSITORIO>` por la dirección real del repositorio.

La rama `dev` contiene los cambios de desarrollo.

La integración definitiva a `main` se realizará mediante un Pull Request cuando el proyecto esté validado.

---

## 6. Configurar variables de entorno

En la raíz del proyecto se incluye:

`.env.example`

Este archivo sirve como plantilla de configuración.

Crear una copia llamada:

`.env`

En PowerShell:

```powershell
Copy-Item .env.example .env
```

Completar las variables necesarias:

```dotenv
AIRFLOW_JWT_SECRET=REEMPLAZAR_CON_SECRETO_ALEATORIO

DBT_SERVICE_TOKEN=REEMPLAZAR_CON_TOKEN_ALEATORIO

REDSHIFT_HOST=HOST_AUTORIZADO
REDSHIFT_PORT=5439
REDSHIFT_DATABASE=BASE_AUTORIZADA
REDSHIFT_USER=USUARIO_AUTORIZADO
REDSHIFT_PASSWORD=CONTRASENA_AUTORIZADA
REDSHIFT_SCHEMA=SCHEMA_AUTORIZADO
```

Los valores deben reemplazarse por las credenciales correspondientes al entorno.

### Generación de tokens

Se pueden generar valores aleatorios utilizando Python:

```bash
python -c "import secrets; print(secrets.token_hex(32))"
```

Para generar otro token:

```bash
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

Utilizar un token diferente para cada variable.

### Seguridad

El archivo `.env`:

- No debe subirse a GitHub.
- No debe compartirse públicamente.
- No debe incluirse en imágenes Docker.
- Debe permanecer excluido mediante `.gitignore`.

---

## 7. Configurar dbt

El proyecto ya incluye el archivo:

`dbt/clima_dbt/profiles.yml`

No es necesario crearlo manualmente.

Este archivo utiliza variables de entorno para configurar la conexión con Amazon Redshift.

Ejemplo:

```yaml
clima_dbt:
  target: dev

  outputs:
    dev:
      type: redshift

      host: "{{ env_var('REDSHIFT_HOST') }}"
      port: "{{ env_var('REDSHIFT_PORT') | int }}"

      dbname: "{{ env_var('REDSHIFT_DATABASE') }}"

      user: "{{ env_var('REDSHIFT_USER') }}"
      password: "{{ env_var('REDSHIFT_PASSWORD') }}"

      schema: "{{ env_var('REDSHIFT_SCHEMA') }}"

      threads: 2
      sslmode: require
```

### Configuración del schema

El schema de Redshift se configura mediante:

`REDSHIFT_SCHEMA`

El proyecto utiliza esa variable para determinar el destino de los datos.

La configuración del schema se encuentra parametrizada.

Por lo tanto, no es necesario modificar manualmente las referencias al schema en:

- `_sources.yml`
- `create_tables.sql`
- Modelos SQL de dbt.

### Importante

El schema debe existir y el usuario debe contar con permisos suficientes.

La parametrización evita escribir nombres de schemas específicos directamente en el código.

---

## 8. Construir los contenedores Docker

Desde la raíz del proyecto ejecutar:

```bash
docker compose config --quiet
```

Este comando valida la configuración de Docker Compose.

Si no aparecen errores:

```bash
docker compose build
```

Docker construirá las imágenes necesarias.

### Configuración de Python

Los servicios de Airflow utilizan:

```text
PYTHONPATH=/opt/airflow
```

Esto permite importar los módulos del proyecto de manera consistente.

Los archivos de datos utilizan el directorio configurado mediante `DATA_DIR`.

---

## 9. Inicializar Airflow

Primero iniciar PostgreSQL:

```bash
docker compose up -d postgres
```

Después inicializar la base de metadatos:

```bash
docker compose run --rm airflow-init
```

Finalmente iniciar los servicios:

```bash
docker compose up -d airflow-api-server airflow-scheduler airflow-dag-processor dbt
```

Verificar el estado:

```bash
docker compose ps
```

Los servicios principales deberían aparecer activos.

---

## 10. Acceder a Airflow

Abrir en el navegador:

http://localhost:8080

Buscar el DAG:

`clima_argentina`

El DAG contiene tres tareas:

1. `procesar_clima`
2. `cargar_redshift`
3. `ejecutar_dbt`

Las tareas se ejecutan secuencialmente.

La segunda tarea depende de que termine correctamente la primera.

La tercera tarea depende de que finalice correctamente la carga a Redshift.

---

## 11. Configurar Amazon Redshift

Antes de ejecutar el pipeline, verificar que:

- El schema de destino exista.
- El usuario tenga permisos suficientes.
- La tabla `clima_raw` esté creada.
- El contenedor pueda conectarse a Redshift.

El proyecto incluye:

`sql/create_tables.sql`

Este archivo contiene la definición de la tabla de origen.

La tabla almacena:

- ciudad
- fecha_hora
- temperatura
- humedad
- precipitacion
- velocidad_viento

### Crear la tabla inicial

El módulo:

`src/redshift_utils.py`

Incluye la función:

`crear_tablas()`

Esta función:

1. Obtiene el schema desde `REDSHIFT_SCHEMA`.
2. Valida el nombre del schema.
3. Lee la plantilla `sql/create_tables.sql`.
4. Reemplaza el marcador del schema.
5. Ejecuta la consulta SQL.
6. Confirma la transacción si la operación termina correctamente.
7. Realiza rollback si ocurre un error.
8. Cierra el cursor y la conexión.

Desde un entorno Python con acceso autorizado a Redshift y las variables configuradas, se puede ejecutar:

```bash
python -m src.redshift_utils crear-tablas
```

Este comando ejecuta SQL y puede crear objetos en Redshift.

Debe utilizarse únicamente después de verificar el schema de destino y los permisos.

### Comandos disponibles

El módulo `src/redshift_utils.py` incorpora una interfaz de línea de comandos (CLI) para administrar y verificar objetos de Amazon Redshift.

Para consultar las operaciones disponibles:

```bash
python -m src.redshift_utils --help
```

Los comandos implementados son:

| Comando | Función |
|---|---|
| `probar-conexion` | Verifica la conexión a Redshift |
| `verificar-schema` | Comprueba que exista el schema configurado |
| `crear-tablas` | Crea o verifica las tablas definidas en el archivo SQL |
| `verificar-tabla` | Consulta la cantidad de registros de `clima_raw` |
| `validar-carga` | Verifica registros por ciudad y duplicados |
| `verificar-mart` | Consulta los indicadores de `mart_clima_diario` |

### Ejemplos de uso

Verificar la conexión:

```bash
python -m src.redshift_utils probar-conexion
```

Verificar que exista el schema:

```bash
python -m src.redshift_utils verificar-schema
```

Crear o verificar la tabla inicial:

```bash
python -m src.redshift_utils crear-tablas
```

Consultar la cantidad de registros:

```bash
python -m src.redshift_utils verificar-tabla
```

Validar la carga:

```bash
python -m src.redshift_utils validar-carga
```

Consultar el mart analítico:

```bash
python -m src.redshift_utils verificar-mart
```

### Seguridad

Salvo `--help`, estos comandos pueden conectarse a Redshift.

El comando `crear-tablas` ejecuta SQL y puede modificar objetos.

Antes de crear objetos, comprobar que se está utilizando el schema autorizado.

No crear tablas en schemas compartidos de otros usuarios.

---

## 12. Validar la conexión de dbt

Ejecutar:

```bash
docker compose run --rm dbt dbt debug --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

Resultado esperado:

```text
Connection test: [OK connection ok]

All checks passed!
```

Esto confirma que dbt puede conectarse a Amazon Redshift.

### Validar la configuración sin conectarse

También se puede ejecutar:

```bash
docker compose run --rm dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

`dbt parse` comprueba que dbt pueda interpretar el proyecto.

No ejecuta los modelos SQL ni modifica las tablas de Redshift.

---

## 13. Verificar el DAG

Ejecutar:

```bash
docker compose exec airflow-dag-processor airflow dags list-import-errors
```

Resultado esperado:

```text
No data found
```

Después:

```bash
docker compose exec airflow-dag-processor airflow tasks list clima_argentina
```

Deberían aparecer:

```text
procesar_clima
cargar_redshift
ejecutar_dbt
```

Esto confirma que Airflow reconoce el DAG y sus tareas.

No garantiza por sí solo que el pipeline completo funcione correctamente.

---

## 14. Ejecutar el pipeline

Ingresar a Airflow.

Abrir:

`clima_argentina`

Seleccionar:

Trigger → Ejecución única

Airflow ejecutará las tres tareas.

### Importante: fecha de procesamiento

El DAG calcula la fecha a procesar utilizando el intervalo de datos asignado por Airflow.

La fecha lógica de una ejecución manual no necesariamente coincide con la fecha meteorológica procesada.

Antes de ejecutar una carga o reprocesamiento, verificar el intervalo correspondiente.

La selección explícita de una fecha mediante parámetros de ejecución queda como mejora pendiente.

### Tarea 1: procesar_clima

Esta tarea:

1. Determina la fecha a procesar.
2. Consulta Open-Meteo.
3. Obtiene los datos de las ciudades configuradas.
4. Transforma los registros.
5. Ejecuta las validaciones de calidad.
6. Genera los archivos Parquet.

Los archivos se almacenan en:

```text
data/staging/fecha=AAAA-MM-DD/
```

La ubicación física depende de la configuración de `DATA_DIR`.

### Tarea 2: cargar_redshift

Esta tarea:

1. Recibe la fecha procesada.
2. Lee los archivos Parquet esperados.
3. Verifica que no falten archivos.
4. Valida los datos meteorológicos.
5. Comprueba que las mediciones correspondan a la fecha solicitada.
6. Elimina los registros existentes de esa fecha.
7. Inserta los nuevos registros.
8. Confirma la transacción.

Si ocurre un error durante la transacción, se ejecuta rollback.

### Tarea 3: ejecutar_dbt

Esta tarea:

1. Se comunica con el servicio interno de dbt.
2. Se autentica mediante un token.
3. Ejecuta `dbt build`.
4. Actualiza los modelos.
5. Ejecuta los tests de calidad.

Si alguna tarea falla, las tareas posteriores no deberían ejecutarse.

### Advertencia

La ejecución modifica datos en Redshift.

Antes de realizar un backfill histórico, verificar la fecha calculada por Airflow.

No ejecutar simultáneamente cargas sobre la misma fecha.

---

## 15. Transformaciones con dbt

El proyecto utiliza dos modelos.

### Modelo staging: stg_clima

Archivo:

`dbt/clima_dbt/models/staging/stg_clima.sql`

Este modelo:

- Lee `clima_raw`.
- Prepara los datos horarios.
- Incorpora la fecha de cada medición.
- Expone los datos mediante una vista.

### Modelo analítico: mart_clima_diario

Archivo:

`dbt/clima_dbt/models/marts/mart_clima_diario.sql`

Este modelo calcula indicadores diarios por ciudad:

- Temperatura promedio.
- Temperatura máxima.
- Temperatura mínima.
- Humedad promedio.
- Precipitación total.
- Velocidad promedio del viento.
- Cantidad de mediciones.

Se materializa como una tabla de Redshift.

---

## 16. Tests de calidad

El proyecto incorpora validaciones en Python y tests en dbt.

### Validaciones en Python

Las reglas se encuentran en:

`src/validators.py`

Comprueban:

- Existencia de registros.
- Columnas obligatorias.
- Fechas válidas.
- Ausencia de duplicados.
- Ausencia de valores meteorológicos nulos.
- Rangos válidos.
- 24 mediciones por ciudad y fecha.
- Horas exactas y diferentes.
- Correspondencia con la fecha solicitada.

Estas reglas se utilizan durante la extracción y la carga.

### Tests de dbt

El proyecto incorpora cuatro tests de dbt.

#### Tests básicos

Se valida que los siguientes campos no sean nulos:

- ciudad
- fecha
- cantidad_mediciones

#### Test de negocio

Archivo:

`dbt/clima_dbt/tests/test_calidad_clima.sql`

Este test comprueba:

1. Temperatura mínima menor o igual a la promedio.
2. Temperatura promedio menor o igual a la máxima.
3. Humedad entre 0 y 100 %.
4. Precipitaciones no negativas.
5. Exactamente 24 mediciones por ciudad y día.
6. Ausencia de duplicados por ciudad y fecha.
7. Ausencia de valores nulos en indicadores obligatorios.

El test pasa cuando no encuentra registros incorrectos.

### Ejecutar tests de dbt

```bash
docker compose run --rm dbt dbt test --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

Resultado esperado para datos válidos:

```text
PASS=4 WARN=0 ERROR=0
```

---

## 17. Ejecutar dbt manualmente

Para actualizar modelos y ejecutar tests:

```bash
docker compose run --rm dbt dbt build --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

Resultado esperado:

```text
Completed successfully

PASS=6 WARN=0 ERROR=0
```

Esto corresponde a:

- Dos modelos.
- Cuatro tests.

No ejecutar dbt manualmente mientras el DAG esté realizando transformaciones sobre el mismo schema.

---

## 18. Idempotencia

La carga a Redshift utiliza una estrategia de reemplazo por fecha.

Para cada ejecución:

1. Identifica la fecha procesada.
2. Valida los datos antes de conectarse.
3. Elimina los registros existentes de esa fecha.
4. Inserta los registros actualizados.
5. Confirma los cambios mediante una transacción.

Esto permite reprocesar una fecha sin acumular registros duplicados en ejecuciones secuenciales.

Por ejemplo:

Primera ejecución:

```text
Fecha: 2026-11-01
Registros: 120
```

Segunda ejecución de la misma fecha:

```text
Fecha: 2026-11-01
Registros: 120
```

La cantidad no debería aumentar.

La implementación requiere controles adicionales si se permiten cargas concurrentes sobre la misma fecha.

---

## 19. Resultados validados

Durante el desarrollo se realizaron pruebas de:

- Conexión a Redshift.
- Generación de archivos Parquet.
- Carga de datos meteorológicos.
- Reprocesamiento sin duplicados.
- Creación de modelos dbt.
- Ejecución de tests de calidad.
- Integración de Airflow con el servicio dbt.
- Ejecución del DAG.

Se realizaron pruebas con fechas históricas, incluyendo:

- 01/11/2026.
- 12/12/2026.

En esas pruebas se obtuvieron 24 mediciones por ciudad y día.

### Validaciones posteriores al refactor

También se verificaron:

- Imports de Python.
- Configuración de `PYTHONPATH`.
- Configuración de `DATA_DIR`.
- Validaciones centralizadas.
- Tests unitarios con mocks.
- Rechazo de mediciones nulas.
- Rechazo de días incompletos.
- Validación de las 24 horas.
- Transacciones simuladas de Redshift.
- Ruff.
- pytest.
- `dbt parse`.
- GitHub Actions.

Las pruebas automatizadas no sustituyen una ejecución integral.

Todavía debe repetirse una ejecución completa del DAG después de los últimos cambios de calidad y dependencias.

Los resultados corresponden al entorno de desarrollo y pueden variar al procesar otras fechas.

### Validación integral e idempotencia - 14/12/2026

Se ejecutó manualmente el DAG `clima_argentina`
para reprocesar la fecha `2026-12-12`.

Las tres tareas finalizaron correctamente:

- `procesar_clima`: Success.
- `cargar_redshift`: Success.
- `ejecutar_dbt`: Success.

La ejecución completa duró 1 minuto y 31 segundos.

Se comprobó la idempotencia ejecutando nuevamente
el pipeline para la misma fecha.

Resultados en Amazon Redshift:

| Validación | Antes | Después |
|---|---:|---:|
| Registros totales | 240 | 240 |
| Registros por ciudad | 48 | 48 |
| Duplicados | 0 | 0 |

Para la fecha `2026-12-12` se verificaron
24 mediciones por cada una de las cinco ciudades.

El reprocesamiento no incrementó la cantidad
de registros ni generó duplicados.

Además, dbt ejecutó correctamente dos modelos
y cuatro tests de calidad:

PASS=6 WARN=0 ERROR=0.

---

## 20. Solución de problemas

### Docker Compose no inicia

Ejecutar:

```bash
docker compose config --quiet
```

Revisar las variables de entorno y la sintaxis YAML.

### Airflow no responde

Ejecutar:

```bash
docker compose ps
```

Revisar los logs:

```bash
docker compose logs airflow-api-server
```

### Error de importación en Airflow

Verificar:

```bash
docker compose exec airflow-dag-processor airflow dags list-import-errors
```

Comprobar que `PYTHONPATH` esté configurado correctamente.

### Error de calidad de datos

Si el pipeline informa:

```text
Cada ciudad debe tener exactamente 24 mediciones por fecha
```

Significa que los datos no cumplen la cantidad esperada.

Puede ocurrir cuando Open-Meteo todavía no publicó todas las mediciones históricas.

No completar artificialmente los datos faltantes.

Verificar la fecha y volver a procesar cuando la información esté disponible.

### Error de conexión a Redshift

Verificar:

- Host.
- Puerto.
- Base de datos.
- Usuario.
- Contraseña.
- VPN o conectividad.
- Permisos del schema.

### dbt devuelve HTTP 401

El servicio rechazó la autenticación.

Verificar que `DBT_SERVICE_TOKEN` esté configurado en Airflow y dbt.

### dbt devuelve HTTP 409

Existe una ejecución de dbt en progreso.

Esperar a que termine antes de iniciar otra.

### dbt devuelve HTTP 500

Revisar:

```bash
docker compose logs dbt
```

Comprobar los modelos SQL, permisos y tests.

### dbt devuelve HTTP 504

La ejecución superó el tiempo máximo configurado.

Revisar conectividad y tiempos de ejecución.

### dbt parse falla en Windows

En algunas pruebas locales, el parseo parcial produjo errores relacionados con rutas internas de macros.

Se pudo completar la validación utilizando:

```bash
dbt parse --no-partial-parse
```

Para la ejecución reproducible del proyecto se recomienda utilizar el contenedor Docker de dbt.

### GitHub Actions falla

Revisar la pestaña Actions del repositorio.

El workflow se encuentra en:

`.github/workflows/tests.yml`

Verificar que las dependencias se instalen desde:

`requirements-dev.txt`

---

## 21. Seguridad

El proyecto utiliza variables de entorno para configurar credenciales.

Los siguientes elementos no deben publicarse:

- `.env`
- Contraseñas.
- Tokens reales.
- Archivos Parquet generados.
- Logs que puedan contener información sensible.

El archivo `.env.example` contiene valores de referencia.

El archivo `profiles.yml` está versionado porque utiliza `env_var()` para obtener las credenciales.

### Servicio dbt

El servicio dbt utiliza autenticación mediante token.

También implementa un bloqueo para evitar solicitudes simultáneas dentro del mismo proceso Flask.

Esta implementación está pensada para desarrollo y demostración.

No representa una configuración de seguridad endurecida para producción.

---

## 22. Reproducibilidad

El proyecto utiliza Docker para evitar dependencias directas del sistema operativo.

Esto permite:

- Construir imágenes reproducibles.
- Mantener Airflow y dbt separados.
- Reducir conflictos de dependencias.
- Ejecutar el proyecto en diferentes computadoras.
- Versionar la configuración en GitHub.

### Dependencias Python

El proyecto utiliza dos archivos.

#### requirements.txt

Contiene las dependencias principales:

```text
pandas==3.1.2
numpy==2.5.5
pyarrow==26.0.1
requests==2.34.2
python-dotenv==1.2.4
redshift_connector==2.1.8
```

#### requirements-dev.txt

Incluye las dependencias principales y las herramientas de desarrollo:

```text
-r requirements.txt

pytest==9.2.0
ruff==0.17.7
dbt-core==1.11.2
dbt-redshift==1.11.2
```

Los archivos se guardan en UTF-8.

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
python -m ruff check src tests
```

### Ejecutar dbt parse

Dentro de Docker:

```bash
docker compose run --rm dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

### Integración continua

El proyecto utiliza GitHub Actions.

El workflow:

`.github/workflows/tests.yml`

Se ejecuta cuando se realizan:

- Push a `dev`.
- Push a `main`.
- Pull Requests hacia `dev`.
- Pull Requests hacia `main`.

Las verificaciones incluyen:

1. Instalación de dependencias.
2. Ruff.
3. pytest.
4. dbt parse.

El workflow utiliza Python 3.12.

La caché de pip contempla:

- `requirements.txt`
- `requirements-dev.txt`

### Reproducir el proyecto desde cero

Una instalación nueva requiere:

1. Clonar el repositorio.
2. Configurar `.env`.
3. Verificar acceso a Redshift.
4. Confirmar que exista el schema autorizado.
5. Crear la tabla inicial.
6. Construir los contenedores.
7. Inicializar Airflow.
8. Validar dbt.
9. Ejecutar las pruebas.
10. Ejecutar el pipeline.

La instalación completa todavía debe comprobarse en una computadora limpia.

---

## 23. Limitaciones y mejoras futuras

El proyecto ya incorpora:

- Parametrización del schema de Redshift.
- Configuración centralizada de ciudades.
- Validaciones compartidas de calidad.
- Tests unitarios con mocks.
- Rechazo de datos incompletos.
- Logging en los módulos de extracción y carga.
- Dependencias de desarrollo separadas.
- Versiones de dependencias fijadas.
- CI mediante GitHub Actions.
- Configuración de Docker Compose.
- CLI para las utilidades de Redshift.

### Mejoras pendientes

#### Calidad y mantenibilidad

- Centralizar la normalización de nombres de archivos.
- Mejorar los tests de integración automatizados.
- Completar la documentación de instalación desde cero.

#### Docker y dependencias

- Alinear las dependencias de la imagen de Airflow con las versiones verificadas.
- Revisar las dependencias transitivas.
- Validar la construcción en un entorno limpio.

#### Redshift

- Evaluar restricciones `NOT NULL`.
- Evaluar el uso de `SORTKEY`.
- Optimizar el DELETE mediante rangos de fechas.
- Evaluar cargas mediante S3 y COPY.
- Mejorar el rendimiento de las inserciones.

#### dbt

- Evaluar materializaciones incrementales.
- Ampliar las pruebas de calidad.
- Mejorar el monitoreo de transformaciones.

#### Airflow

- Permitir seleccionar explícitamente la fecha en ejecuciones manuales.
- Mejorar el manejo de ejecuciones concurrentes.
- Incorporar controles adicionales para backfills.
- Completar el reemplazo de `print` por logging en el DAG.

#### Seguridad y operación

- Mejorar la gestión de secretos.
- Evaluar un servidor de aplicaciones adecuado para producción en lugar del servidor de desarrollo Flask.
- Implementar controles adicionales de autenticación y acceso.

#### Validación final

- Ejecutar nuevamente el DAG completo después del refactor.
- Validar los registros cargados en Redshift.
- Confirmar los indicadores generados por dbt.
- Completar una instalación desde cero.
- Integrar `dev` en `main` mediante Pull Request.

---

## 24. Control de versiones

El proyecto utiliza Git y GitHub.

La rama de desarrollo es:

`dev`

La rama principal es:

`main`

### Guardar cambios

Verificar el estado:

```bash
git status
```

Agregar el README:

```bash
git add README.md
```

Verificar los cambios preparados:

```bash
git diff --cached --check
```

Crear un commit:

```bash
git commit -m "Actualiza la documentacion del pipeline y el CLI de Redshift"
```

Publicar:

```bash
git push origin dev
```

Antes de publicar cambios, verificar que no se incluyan contraseñas ni tokens.

### Integración a main

Cuando el proyecto esté validado, crear un Pull Request:

```text
dev -> main
```

Revisar los cambios y confirmar que GitHub Actions termine correctamente antes de realizar el merge.

---

## 25. Conclusión

Clima Argentina implementa un pipeline de Data Engineering que integra:

- Extracción desde una API externa.
- Procesamiento mediante Python.
- Almacenamiento en Parquet.
- Carga transaccional e idempotente a Redshift.
- Transformaciones analíticas mediante dbt.
- Validaciones automáticas de calidad.
- Tests unitarios con mocks.
- Orquestación mediante Airflow.
- Contenedores Docker.
- Integración continua con GitHub Actions.
- CLI para operaciones de Redshift.
- Control de versiones con Git.

El proyecto fue validado de punta a punta durante el desarrollo y posteriormente recibió mejoras de calidad, configuración y reproducibilidad.

La versión actual requiere una nueva ejecución integral para confirmar el funcionamiento conjunto de todos los cambios recientes.

El objetivo es demostrar cómo construir una aplicación de datos automatizada, mantenible y preparada para su reproducción en otros entornos.

---

## Autora

Solange Micaela Maida Moreyra

Trabajo Práctico de Data Engineering Applications.

ITBA.