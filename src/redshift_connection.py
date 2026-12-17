"""Gestión de conexiones a Amazon Redshift.

Este módulo centraliza la creación de conexiones
a Redshift utilizando credenciales almacenadas
en variables de entorno.
"""

import os

import redshift_connector
from dotenv import load_dotenv

# ==========================================
# CONFIGURACION
# ==========================================

load_dotenv()


# ==========================================
# 1. CONEXION A REDSHIFT
# ==========================================

def conectar_redshift():
    """Establece una conexión segura con Amazon Redshift.

    Obtiene los parámetros de conexión desde las variables
    de entorno y utiliza SSL para establecer la comunicación.

    Args:
        No recibe parámetros.

    Returns:
        Conexión activa a Amazon Redshift mediante
        redshift_connector.

    Raises:
        KeyError: Si falta alguna variable de entorno obligatoria.
        ValueError: Si REDSHIFT_PORT no contiene un número válido.
        redshift_connector.Error: Si ocurre un error al establecer
            la conexión con Amazon Redshift.
    """
    conexion = redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ["REDSHIFT_PORT"]),
        database=os.environ["REDSHIFT_DATABASE"],
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
        ssl=True,
        timeout=15
    )

    conexion.autocommit = False

    return conexion