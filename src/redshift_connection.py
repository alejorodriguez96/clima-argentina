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
    """
    Crea y devuelve una conexion a Amazon Redshift.

    Las credenciales se obtienen de las
    variables de entorno.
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

    return conexion