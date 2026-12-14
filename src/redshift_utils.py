"""Utilidades de administración y diagnóstico de Amazon Redshift.

Este módulo permite verificar conexiones, consultar el schema,
crear tablas y comprobar los datos cargados.

Las operaciones se pueden ejecutar mediante una interfaz
de línea de comandos (CLI).
"""

import argparse
import logging
import os
import re
from pathlib import Path

try:
    from src.redshift_connection import conectar_redshift
except ModuleNotFoundError as exc:
    if exc.name != "src":
        raise
    from redshift_connection import conectar_redshift


# ==========================================
# CONFIGURACION
# ==========================================

logger = logging.getLogger(__name__)


# ==========================================
# 1. VALIDAR SCHEMA
# ==========================================

def obtener_schema():
    """Obtiene y valida el nombre del schema de Redshift.

    Returns:
        Nombre del schema configurado en REDSHIFT_SCHEMA.

    Raises:
        KeyError: Si falta la variable REDSHIFT_SCHEMA.
        ValueError: Si el nombre contiene caracteres no permitidos.
    """
    schema = os.environ["REDSHIFT_SCHEMA"]

    if not re.fullmatch(r"[A-Za-z0-9_]+", schema):
        raise ValueError("Nombre de schema invalido")

    return schema


# ==========================================
# 2. PROBAR CONEXION
# ==========================================

def probar_conexion():
    """Comprueba la conectividad con Amazon Redshift.

    Ejecuta SELECT 1 y registra el resultado mediante logging.

    Returns:
        None. El resultado se registra en los logs.

    Raises:
        Exception: Si falla la conexión o la consulta SQL.
    """
    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            cursor.execute("SELECT 1")

            resultado = cursor.fetchone()

            logger.info(
                "Conexion a Redshift exitosa. Resultado: %s",
                resultado
            )

        finally:
            cursor.close()

    finally:
        conexion.close()


# ==========================================
# 3. VERIFICAR SCHEMA
# ==========================================

def verificar_schema():
    """Comprueba si existe el schema configurado en Redshift.

    Consulta information_schema.schemata y registra si
    encuentra el schema indicado en REDSHIFT_SCHEMA.

    Returns:
        None. El resultado se registra mediante logging.

    Raises:
        ValueError: Si el nombre del schema es inválido.
        Exception: Si falla la conexión o la consulta SQL.
    """
    schema = obtener_schema()
    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            cursor.execute(
                """
                SELECT schema_name
                FROM information_schema.schemata
                WHERE schema_name = %s
                """,
                (schema,)
            )

            resultado = cursor.fetchone()

            if resultado:
                logger.info(
                    "Schema encontrado: %s",
                    resultado[0]
                )
            else:
                logger.warning(
                    "No se encontro el schema: %s",
                    schema
                )

        finally:
            cursor.close()

    finally:
        conexion.close()


# ==========================================
# 4. CREAR TABLAS
# ==========================================

def crear_tablas():
    """Crea o verifica la tabla inicial de datos meteorológicos.

    Lee la plantilla sql/create_tables.sql y reemplaza
    el marcador {schema} por el schema configurado.

    Ejecuta la consulta dentro de una transacción.

    Returns:
        None. Los cambios se aplican en Amazon Redshift.

    Raises:
        FileNotFoundError: Si no existe create_tables.sql.
        ValueError: Si el schema es inválido o la plantilla
            no contiene exactamente un marcador {schema}.
        Exception: Si falla la conexión o la ejecución SQL.
    """
    schema = obtener_schema()

    ruta_sql = (
        Path(__file__).resolve().parent.parent
        / "sql"
        / "create_tables.sql"
    )

    consulta = ruta_sql.read_text(
        encoding="utf-8"
    )

    if consulta.count("{schema}") != 1:
        raise ValueError(
            "La plantilla SQL debe contener "
            "exactamente un marcador {schema}"
        )

    consulta = consulta.replace(
        "{schema}",
        schema
    )

    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            cursor.execute(consulta)

            conexion.commit()

            logger.info(
                "Tabla clima_raw verificada en schema: %s",
                schema
            )

        finally:
            cursor.close()

    except Exception:
        conexion.rollback()

        logger.exception(
            "Error al crear la tabla clima_raw"
        )

        raise

    finally:
        conexion.close()


# ==========================================
# 5. VERIFICAR TABLA RAW
# ==========================================

def verificar_tabla():
    """Consulta la cantidad total de registros en clima_raw.

    Returns:
        None. La cantidad se registra mediante logging.

    Raises:
        ValueError: Si el schema configurado es inválido.
        Exception: Si falla la conexión o la consulta SQL.
    """
    schema = obtener_schema()

    tabla = f'"{schema}".clima_raw'

    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            cursor.execute(
                f"SELECT COUNT(*) FROM {tabla}"
            )

            cantidad = cursor.fetchone()[0]

            logger.info(
                "Registros en clima_raw: %s",
                cantidad
            )

        finally:
            cursor.close()

    finally:
        conexion.close()


# ==========================================
# 6. VALIDAR CARGA
# ==========================================

def validar_carga():
    """Comprueba los registros meteorológicos cargados en Redshift.

    Consulta la cantidad total de registros, los registros
    agrupados por ciudad y los posibles duplicados por
    ciudad y fecha/hora.

    Returns:
        None. Los resultados se registran mediante logging.

    Raises:
        ValueError: Si el schema configurado es inválido.
        Exception: Si falla la conexión o alguna consulta SQL.
    """
    schema = obtener_schema()

    tabla = f'"{schema}".clima_raw'

    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            # Cantidad total de registros
            cursor.execute(
                f"SELECT COUNT(*) FROM {tabla}"
            )

            logger.info(
                "Total de registros: %s",
                cursor.fetchone()[0]
            )

            # Registros por ciudad
            cursor.execute(
                f"""
                SELECT ciudad, COUNT(*)
                FROM {tabla}
                GROUP BY ciudad
                ORDER BY ciudad
                """
            )

            logger.info("Registros por ciudad:")

            for fila in cursor.fetchall():
                logger.info("%s", fila)

            # Registros duplicados
            cursor.execute(
                f"""
                SELECT ciudad, fecha_hora, COUNT(*)
                FROM {tabla}
                GROUP BY ciudad, fecha_hora
                HAVING COUNT(*) > 1
                """
            )

            duplicados = cursor.fetchall()

            logger.info(
                "Duplicados encontrados: %s",
                len(duplicados)
            )

        finally:
            cursor.close()

    finally:
        conexion.close()


# ==========================================
# 7. VERIFICAR MART
# ==========================================

def verificar_mart():
    """Consulta los indicadores del mart climático diario.

    Recupera las métricas meteorológicas calculadas por dbt
    desde la tabla mart_clima_diario.

    Returns:
        None. Los registros se muestran mediante logging.

    Raises:
        ValueError: Si el schema configurado es inválido.
        Exception: Si falla la conexión o la consulta SQL.
    """
    schema = obtener_schema()

    tabla = f'"{schema}".mart_clima_diario'

    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            cursor.execute(
                f"""
                SELECT
                    ciudad,
                    fecha,
                    temperatura_promedio,
                    temperatura_maxima,
                    temperatura_minima,
                    humedad_promedio,
                    precipitacion_total,
                    velocidad_viento_promedio,
                    cantidad_mediciones
                FROM {tabla}
                ORDER BY fecha, ciudad
                """
            )

            for fila in cursor.fetchall():
                logger.info("%s", fila)

        finally:
            cursor.close()

    finally:
        conexion.close()


# ==========================================
# 8. PUNTO DE ENTRADA
# ==========================================

if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    parser = argparse.ArgumentParser(
        description="Utilidades de Amazon Redshift"
    )

    parser.add_argument(
        "comando",
        choices=[
            "probar-conexion",
            "verificar-schema",
            "crear-tablas",
            "verificar-tabla",
            "validar-carga",
            "verificar-mart",
        ],
        help="Operacion que se desea ejecutar"
    )

    args = parser.parse_args()

    comandos = {
        "probar-conexion": probar_conexion,
        "verificar-schema": verificar_schema,
        "crear-tablas": crear_tablas,
        "verificar-tabla": verificar_tabla,
        "validar-carga": validar_carga,
        "verificar-mart": verificar_mart,
    }

    comandos[args.comando]()