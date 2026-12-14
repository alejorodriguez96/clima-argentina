# 🌤️ Clima Argentina
## Pipeline de Data Engineering con Airflow, Redshift y dbt

Proyecto desarrollado para el Trabajo Práctico de Data Engineering Applications.

El objetivo es construir un pipeline de datos meteorológicos automatizado, incremental, idempotente y reproducible mediante Docker.

El proyecto obtiene datos de Open-Meteo para cinco ciudades argentinas, los almacena en archivos Parquet, los carga en Amazon Redshift y utiliza dbt para generar indicadores analíticos y ejecutar controles de calidad.

---

## 1. Arquitectura del proyecto

El pipeline sigue este flujo:

Open-Meteo
    ↓
Python (extracción)
    ↓
Archivos Parquet
    ↓
Amazon Redshift (clima_raw)
    ↓
dbt (stg_clima)
    ↓
dbt (mart_clima_diario)
    ↓
Tests de calidad

Apache Airflow se encarga de orquestar las etapas.

Docker Compose permite ejecutar los servicios en contenedores independientes.

### Tecnologías utilizadas

| Tecnología | Función |
|---|---|
| Python 3.12 | Extracción y procesamiento |
| Open-Meteo | API meteorológica |
| Pandas | Procesamiento de datos |
| PyArrow | Almacenamiento Parquet |
| Apache Airflow 3 | Orquestación |
| Amazon Redshift | Data Warehouse |
| dbt Core 1.11.2 | Transformaciones SQL |
| dbt Redshift 1.11.2 | Conexión con Redshift |
| PostgreSQL 16 | Metadatos de Airflow |
| Docker Compose | Contenedores |
| Git y GitHub | Control de versiones |

---

## 2. Datos meteorológicos

El pipeline procesa información de cinco ciudades:

- Buenos Aires
- Córdoba
- Rosario
- Mendoza
- Bariloche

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
- 5 ciudades.
- 120 registros meteorológicos.

La cantidad total de registros aumenta cuando se incorporan nuevas fechas.

---

## 3. Estructura del proyecto

```text
clima-argentina/
│
├── airflow/
│   ├── dags/
│   │   └── clima_argentina_dag.py
│   ├── Dockerfile
│   ├── logs/
│   └── plugins/
│
├── dbt/
│   ├── Dockerfile
│   ├── dbt_service.py
│   │
│   └── clima_dbt/
│       ├── dbt_project.yml
│       ├── models/
│       │   ├── staging/
│       │   │   ├── _sources.yml
│       │   │   └── stg_clima.sql
│       │   │
│       │   └── marts/
│       │       ├── _mart_clima_diario.yml
│       │       └── mart_clima_diario.sql
│       │
│       └── tests/
│           └── test_calidad_clima.sql
│
├── src/
│   ├── extract.py
│   ├── load_redshift.py
│   └── redshift_connection.py
│
├── sql/
│   └── create_tables.sql
│
├── data/
│   └── staging/
│
├── docker-compose.yml
├── requirements.txt
├── .dockerignore
├── .gitignore
├── .env
└── README.md
```

Los archivos `.env`, `profiles.yml`, logs y datos generados no deben publicarse en GitHub.

---

## 4. Requisitos para ejecutar el proyecto

Para replicar el proyecto en otra computadora se necesita:

1. Git.
2. Docker Desktop o Docker Engine con Docker Compose.
3. Acceso a Internet.
4. Credenciales autorizadas de Amazon Redshift.
5. Acceso de red al clúster de Redshift.
6. Puerto local 8080 disponible.

No es necesario instalar Airflow ni dbt directamente en Windows.

Ambas herramientas se ejecutan mediante Docker.

IMPORTANTE:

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

Reemplazar `<URL_DEL_REPOSITORIO>` por la dirección real del repositorio de GitHub.

---

## 6. Configurar variables de entorno

En la raíz del proyecto crear un archivo:

`.env`

Agregar las siguientes variables:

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

Dentro de:

`dbt/clima_dbt/`

Crear el archivo:

`profiles.yml`

Agregar:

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

Este archivo permite que dbt utilice las credenciales definidas en las variables de entorno.

No es necesario escribir contraseñas directamente en el código.

IMPORTANTE:

El modelo `_sources.yml` y el archivo SQL de creación de tablas contienen referencias al schema utilizado durante el desarrollo.

Si se utiliza otro schema de Redshift, deben actualizarse esas referencias antes de ejecutar el pipeline.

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

---

## 9. Inicializar Airflow

Primero iniciar PostgreSQL:

```bash
docker compose up -d postgres
```

Después inicializar la base de metadatos de Airflow:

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

IMPORTANTE:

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

---

## 14. Ejecutar el pipeline

Ingresar a Airflow.

Abrir:

`clima_argentina`

Seleccionar:

Trigger → Ejecución única

Airflow ejecutará las tres tareas.

### Tarea 1: procesar_clima

Esta tarea:

1. Determina la fecha a procesar.
2. Consulta Open-Meteo.
3. Obtiene datos de las cinco ciudades.
4. Valida los registros.
5. Genera los archivos Parquet.

Los archivos se almacenan en:

```text
data/staging/fecha=AAAA-MM-DD/
```

### Tarea 2: cargar_redshift

Esta tarea:

1. Recibe la fecha procesada.
2. Lee los cinco archivos Parquet.
3. Valida los datos.
4. Elimina los registros existentes para esa fecha.
5. Inserta los nuevos registros.
6. Confirma la transacción.

### Tarea 3: ejecutar_dbt

Esta tarea:

1. Se comunica con el servicio interno de dbt.
2. Se autentica mediante un token.
3. Ejecuta `dbt build`.
4. Actualiza los modelos.
5. Ejecuta los tests de calidad.

Si alguna tarea falla, las tareas posteriores no deberían ejecutarse.

ADVERTENCIA:

La ejecución modifica datos en Redshift.

Antes de realizar un Backfill histórico, verificar la fecha calculada por Airflow.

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

El proyecto incorpora cuatro tests de dbt.

### Tests básicos

Se valida que los siguientes campos no sean nulos:

- ciudad
- fecha
- cantidad_mediciones

### Test de negocio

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

### Ejecutar los tests

Ejecutar:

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
2. Elimina los registros existentes de esa fecha.
3. Inserta los registros actualizados.
4. Confirma los cambios mediante una transacción.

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

Durante el desarrollo se verificó:

- Conexión a Redshift.
- Generación de cinco archivos Parquet.
- Carga de 120 registros por día.
- Reprocesamiento sin duplicados.
- Creación de modelos dbt.
- Ejecución de tests de calidad.
- Integración de Airflow con el servicio dbt.
- Ejecución completa del DAG.

Se realizaron pruebas con fechas históricas, incluyendo:

- 01/11/2026.
- 12/12/2026.

En esas pruebas se obtuvieron 24 mediciones por ciudad y día.

Los resultados corresponden al entorno de desarrollo y pueden variar al procesar otras fechas.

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

---

## 21. Seguridad

El proyecto utiliza variables de entorno para configurar credenciales.

Los siguientes archivos no deben publicarse:

- `.env`
- `profiles.yml`
- Archivos Parquet generados.
- Logs que puedan contener información sensible.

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
- Evitar conflictos de dependencias.
- Ejecutar el proyecto en diferentes computadoras.
- Versionar la configuración en GitHub.

Sin embargo, una instalación nueva requiere:

1. Configurar credenciales.
2. Verificar acceso a Redshift.
3. Crear el schema y la tabla inicial.
4. Ajustar referencias al schema.
5. Validar la conectividad.
6. Ejecutar las pruebas.

La instalación completa todavía debe comprobarse en una computadora limpia.

---

## 23. Limitaciones y mejoras futuras

Se identificaron las siguientes mejoras:

- Parametrizar completamente el schema de Redshift.
- Incorporar CI/CD mediante GitHub Actions.
- Agregar pruebas de integración automatizadas.
- Mejorar la gestión de secretos.
- Evaluar cargas mediante S3 y COPY.
- Incorporar materializaciones incrementales en dbt.
- Mejorar el manejo de ejecuciones concurrentes.
- Documentar una instalación completamente validada desde cero.

---

## 24. Control de versiones

El proyecto utiliza Git y GitHub.

La rama de desarrollo es:

`dev`

Para guardar cambios:

```bash
git status
```

```bash
git add README.md
```

```bash
git diff --cached --check
```

```bash
git commit -m "Documentar instalacion reproducible"
```

```bash
git push origin dev
```

Antes de publicar cambios, verificar que no se incluyan contraseñas ni tokens.

---

## 25. Conclusión

Clima Argentina implementa un pipeline de Data Engineering que integra:

- Extracción desde una API externa.
- Procesamiento mediante Python.
- Almacenamiento en Parquet.
- Carga incremental e idempotente a Redshift.
- Transformaciones analíticas mediante dbt.
- Tests automáticos de calidad.
- Orquestación mediante Airflow.
- Contenedores Docker.
- Control de versiones con Git.

La solución fue validada de punta a punta en el entorno de desarrollo.

El objetivo es demostrar cómo construir una aplicación de datos automatizada, mantenible y preparada para su reproducción en otros entornos.

---

## Autora

Solange Micaela Moreyra Maida

Trabajo Práctico de Data Engineering Applications.

ITBA.