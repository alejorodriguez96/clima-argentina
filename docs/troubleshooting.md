# Solución de problemas - Clima Argentina

Esta guía reúne los errores más frecuentes del pipeline y cómo resolverlos.

## 1. Docker Compose no inicia

Validar la configuración:

```bash
docker compose config --quiet
```

Consultar los servicios:

```bash
docker compose ps
```

Revisar los logs:

```bash
docker compose logs --tail=100
```

Comprobar que Docker Desktop esté funcionando y que las variables de entorno estén configuradas.

---

## 2. Airflow no responde

Comprobar los contenedores:

```bash
docker compose ps
```

Revisar los logs:

```bash
docker compose logs --tail=100 airflow-api-server
```

Verificar que el puerto 8080 esté disponible.

---

## 3. Airflow no reconoce el DAG

Ejecutar:

```bash
docker compose exec airflow-dag-processor airflow dags list-import-errors
```

Resultado esperado:

```text
No data found
```

Verificar:

- Que `PYTHONPATH` esté configurado.
- Que los módulos de `src/` sean accesibles.
- Que no existan errores de sintaxis.

---

## 4. Error en la fecha de procesamiento

El DAG permite indicar una fecha manual mediante el parámetro `fecha`.

Formato válido:

```text
2026-12-12
```

Formato inválido:

```text
12/12/2026
```

La lógica de fechas está centralizada en:

`src/fechas.py`

Para ejecutar sus tests:

```bash
python -m pytest tests/test_fechas.py -v
```

---

## 5. Open-Meteo devuelve datos incompletos

El pipeline exige:

- 24 mediciones por ciudad y día.
- Horas exactas de 00:00 a 23:00.
- Ausencia de valores meteorológicos nulos.
- Rangos meteorológicos válidos.

Si faltan mediciones, el pipeline genera un error.

Esto puede ocurrir cuando Open-Meteo todavía no publicó completamente los datos históricos.

### Solución

1. Verificar la fecha solicitada.
2. Comprobar la respuesta de Open-Meteo.
3. Esperar a que los datos estén disponibles.
4. Reprocesar la fecha manualmente desde Airflow.

No completar artificialmente los datos faltantes.

---

## 6. Error de conexión a Redshift

Verificar:

- `REDSHIFT_HOST`
- `REDSHIFT_PORT`
- `REDSHIFT_DATABASE`
- `REDSHIFT_USER`
- `REDSHIFT_PASSWORD`
- `REDSHIFT_SCHEMA`

Comprobar también:

- Conectividad de red.
- VPN, si corresponde.
- Permisos del usuario.
- Existencia del schema.

Para probar la conexión:

```bash
python -m src.redshift_utils probar-conexion
```

Este comando consulta Redshift, pero no modifica tablas.

---

## 7. Error de importación de Python

Si aparece:

```text
ModuleNotFoundError
```

Verificar que los comandos se ejecuten desde la raíz del proyecto.

Ejemplo:

```bash
python -m src.extract --help
```

Los contenedores de Airflow utilizan:

```text
PYTHONPATH=/opt/airflow
```

Esto permite importar los módulos desde `src`.

---

## 8. dbt devuelve HTTP 500

Durante el desarrollo, Airflow recibió:

```text
HTTPError: 500 Server Error
```

El error ocurrió al llamar al servicio:

```text
http://dbt:5000/run
```

### Diagnóstico

Consultar los logs:

```bash
docker compose logs --tail=100 dbt
```

En este proyecto, el problema estuvo relacionado con el parseo parcial de dbt.

Aparecieron errores como:

```text
KeyError: 'dbt_redshift://macros/relations.sql'
```

### Solución aplicada

Se incorporó la opción:

```text
--no-partial-parse
```

Al comando `dbt build` del servicio `dbt_service.py`.

Para validar el proyecto sin ejecutar modelos:

```bash
docker compose run --rm dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

Esta opción evita reutilizar el estado de parseo parcial.

No garantiza resolver otros errores de dbt.

---

## 9. dbt devuelve HTTP 401

El servicio rechazó la autenticación.

Verificar que `DBT_SERVICE_TOKEN` esté configurado correctamente en los servicios correspondientes.

No imprimir ni compartir el token.

---

## 10. dbt devuelve HTTP 409

El servicio informa que ya existe una ejecución en progreso.

Esperar a que termine antes de iniciar otra.

El servicio utiliza un bloqueo para evitar ejecuciones simultáneas dentro del mismo proceso Flask.

---

## 11. dbt devuelve HTTP 504

La ejecución superó el tiempo máximo configurado.

Revisar:

- Conectividad con Redshift.
- Duración de los modelos.
- Logs del servicio dbt.
- Configuración de timeouts.

---

## 12. Ruff detecta errores I001

Ejemplo:

```text
I001 Import block is un-sorted or un-formatted
```

Significa que los imports no están ordenados correctamente.

Solución:

```bash
python -m ruff check src tests --fix
```

Después:

```bash
python -m ruff check src tests
```

También puede configurarse la extensión Ruff de VS Code para organizar imports al guardar.

---

## 13. pytest intenta leer logs de Airflow

En Windows puede aparecer un error de acceso a:

```text
airflow/logs/
```

Esto ocurre cuando pytest intenta recorrer archivos generados por Airflow.

### Solución

Ejecutar únicamente los tests del proyecto:

```bash
python -m pytest tests/ -v
```

El proyecto también incluye `pytest.ini` para limitar la búsqueda.

---

## 14. GitHub Actions no encuentra pytest

Durante el desarrollo apareció:

```text
No module named pytest
```

La causa fue que el workflow instalaba únicamente las dependencias de ejecución.

### Solución aplicada

GitHub Actions ahora utiliza:

```bash
python -m pip install -r requirements-dev.txt
```

Este archivo incluye pytest, Ruff, dbt y las dependencias principales.

---

## 15. Conflicto de dependencias de Redshift

Durante la configuración apareció:

```text
ResolutionImpossible
```

La causa fue una incompatibilidad entre:

```text
redshift_connector==2.2.0
```

y:

```text
dbt-redshift==1.11.2
```

### Solución aplicada

Se fijó:

```text
redshift_connector==2.1.8
```

Esta versión es compatible con el rango requerido por el adaptador dbt-redshift utilizado.

---

## 16. Make no está disponible en Windows

Puede aparecer:

```text
make: command not found
```

GNU Make no está instalado necesariamente en Windows ni en Git Bash.

El proyecto puede ejecutarse utilizando directamente los comandos de Python y Docker Compose.

También se puede validar `make help` desde un contenedor temporal:

```powershell
docker run --rm -v "${PWD}:/workspace" -w /workspace alpine:3.20 sh -c "apk add --no-cache make && make help"
```

Este comando valida el Makefile, pero no implica que todos sus comandos estén disponibles dentro del contenedor Alpine.

---

## 17. Verificar los datos cargados

Para consultar los registros de Redshift:

```bash
python -m src.redshift_utils validar-carga
```

El comando informa:

- Cantidad total de registros.
- Registros por ciudad.
- Duplicados encontrados.

En la prueba integral del 14/12/2026 se verificaron:

```text
Total de registros: 240
Registros por ciudad: 48
Duplicados encontrados: 0
```

Estos resultados corresponden al entorno de desarrollo y a las fechas cargadas durante la prueba.

---

## 18. Recomendaciones generales

Antes de repetir una ejecución:

1. Revisar los logs de la tarea fallida.
2. Confirmar la fecha de procesamiento.
3. Comprobar que no haya ejecuciones activas.
4. Verificar el schema de Redshift.
5. Reintentar únicamente la tarea fallida cuando corresponda.

No ejecutar cargas concurrentes sobre la misma fecha.

No eliminar volúmenes Docker ni modificar tablas sin verificar el impacto.

---

## Error de autenticación con PostgreSQL

Si Airflow deja de conectarse a PostgreSQL después de modificar
`POSTGRES_PASSWORD`, puede existir una diferencia entre la contraseña
configurada en `.env` y la almacenada en PostgreSQL.

### ¿Por qué ocurre?

PostgreSQL utiliza `POSTGRES_PASSWORD` al inicializar una base de datos nueva.

Si el volumen `postgres_data` ya existe, modificar `.env` no cambia
automáticamente la contraseña del usuario.

### Cómo verificarlo

Ejecutar:

```bash
docker compose exec airflow-scheduler airflow db check
```

Resultado esperado:

```text
Connection successful.
```

### Cómo resolverlo

1. Verificar que PostgreSQL esté activo.
2. Comprobar que `POSTGRES_PASSWORD` esté configurada en `.env`.
3. Si el volumen ya existía, utilizar la contraseña anterior o realizar una rotación controlada dentro de PostgreSQL.
4. Volver a verificar la conexión.

**Importante:** no ejecutar `docker compose down -v` para solucionar
un error de autenticación, porque puede eliminar el historial
y los metadatos de Airflow.