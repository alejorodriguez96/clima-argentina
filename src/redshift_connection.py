import os

import redshift_connector
from dotenv import load_dotenv

from pathlib import Path

# Cargar variables del archivo .env
load_dotenv()


def conectar_redshift():

    conexion = redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ["REDSHIFT_PORT"]),
        database=os.environ["REDSHIFT_DATABASE"],
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
        ssl=True,
        timeout=15
    )

    return conexion


def probar_conexion():

    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            cursor.execute("SELECT 1")
            resultado = cursor.fetchone()

            print("Conexión a Redshift exitosa")
            print("Resultado:", resultado)

        finally:
            cursor.close()

    finally:
        conexion.close()


def verificar_schema():

    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            cursor.execute("""
                SELECT schema_name
                FROM information_schema.schemata
                WHERE schema_name = %s
            """, (os.environ["REDSHIFT_SCHEMA"],))

            resultado = cursor.fetchone()

            if resultado:
                print("Schema encontrado:", resultado[0])
            else:
                print("No se encontró el schema")

        finally:
            cursor.close()

    finally:
        conexion.close()


def crear_tablas():

    conexion = conectar_redshift()

    try:
        ruta_sql = Path("sql/create_tables.sql")
        consulta = ruta_sql.read_text(encoding="utf-8")

        cursor = conexion.cursor()

        try:
            cursor.execute(consulta)
            conexion.commit()

            print("Tabla clima_raw creada correctamente")

        finally:
            cursor.close()

    except Exception:
        conexion.rollback()
        raise

    finally:
        conexion.close()


def verificar_tabla():

    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        try:
            schema = os.environ["REDSHIFT_SCHEMA"]

            # Consultar cantidad de registros
            cursor.execute(
                f'SELECT COUNT(*) FROM "{schema}".clima_raw'
            )

            cantidad = cursor.fetchone()[0]

            print(f"Registros en clima_raw: {cantidad}")

        finally:
            cursor.close()

    finally:
        conexion.close()


def validar_carga():

    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        schema = os.environ["REDSHIFT_SCHEMA"]

        tabla = f'"{schema}".clima_raw'

        # 1. Cantidad total de registros
        cursor.execute(
            f"SELECT COUNT(*) FROM {tabla}"
        )

        print("Total de registros:", cursor.fetchone()[0])

        # 2. Registros por ciudad
        cursor.execute(f"""
            SELECT ciudad, COUNT(*)
            FROM {tabla}
            GROUP BY ciudad
            ORDER BY ciudad
        """)

        print("\nRegistros por ciudad:")

        for fila in cursor.fetchall():
            print(fila)

        # 3. Registros duplicados
        cursor.execute(f"""
            SELECT ciudad, fecha_hora, COUNT(*)
            FROM {tabla}
            GROUP BY ciudad, fecha_hora
            HAVING COUNT(*) > 1
        """)

        duplicados = cursor.fetchall()

        print("\nDuplicados encontrados:", len(duplicados))

        cursor.close()

    finally:
        conexion.close()


def verificar_mart():

    conexion = conectar_redshift()

    try:
        cursor = conexion.cursor()

        schema = os.environ["REDSHIFT_SCHEMA"]

        if not schema.replace("_", "").isalnum():
            raise ValueError("Schema inválido")

        tabla = f'"{schema}".mart_clima_diario'

        cursor.execute(f"""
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
        """)

        for fila in cursor.fetchall():
            print(fila)

        cursor.close()

    finally:
        conexion.close()


if __name__ == "__main__":
    verificar_mart()