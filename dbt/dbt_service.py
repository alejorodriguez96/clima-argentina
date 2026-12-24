"""Servicio HTTP para ejecutar transformaciones de dbt.

Este módulo expone un endpoint Flask que permite a Airflow
ejecutar dbt build mediante autenticación con token.

Incluye control de concurrencia y manejo de errores.
""""""Servicio HTTP para ejecutar transformaciones de dbt.

Este módulo expone un endpoint Flask que permite a Airflow
ejecutar dbt build mediante autenticación con token.

Incluye control de concurrencia y manejo de errores.
"""

import hmac
import os
import subprocess
from threading import Lock

from flask import Flask, jsonify, request
from flask.typing import ResponseReturnValue

# ==========================================
# CONFIGURACION
# ==========================================

app = Flask(__name__)

TOKEN: str = os.environ["DBT_SERVICE_TOKEN"]

# Evita ejecuciones simultaneas de dbt
dbt_lock = Lock()


# ==========================================
# ENDPOINT PARA EJECUTAR DBT
# ==========================================

@app.post("/run")
def ejecutar_dbt() -> ResponseReturnValue:
    """Ejecuta dbt build mediante una solicitud HTTP autenticada.

    Valida el token recibido, evita ejecuciones simultáneas
    y ejecuta dbt mediante un subproceso.

    Returns:
        Respuesta JSON con el resultado de la ejecución
        y el código de estado HTTP correspondiente.

    Raises:
        Los errores de ejecución se capturan y devuelven
        como respuestas HTTP controladas.
    """
    # ==========================================
    # 1. VALIDAR AUTENTICACION
    # ==========================================

    token_recibido = request.headers.get("X-API-Key")

    if not token_recibido or not hmac.compare_digest(
        token_recibido, TOKEN
    ):
        return jsonify({"error": "No autorizado"}), 401

    # ==========================================
    # 2. CONTROLAR CONCURRENCIA
    # ==========================================

    if not dbt_lock.acquire(blocking=False):
        return jsonify({
            "success": False,
            "error": "Ya existe una ejecucion de dbt en progreso"
        }), 409

    try:
        # ==========================================
        # 3. EJECUTAR DBT BUILD
        # ==========================================

        comando: list[str] = [
            "dbt",
            "build",
            "--no-partial-parse",
            "--project-dir", "/app/clima_dbt",
            "--profiles-dir", "/app/clima_dbt"
        ]

        resultado = subprocess.run(
            comando,
            capture_output=True,
            text=True,
            timeout=300,
            check=False
        )

        # Registrar el resultado de dbt
        app.logger.info(
            "dbt build finalizo con codigo: %s",
            resultado.returncode
        )

        if resultado.returncode != 0:
            app.logger.error(
                "dbt build fallo. STDOUT:\n%s",
                resultado.stdout[-5000:]
            )

            app.logger.error(
                "dbt build fallo. STDERR:\n%s",
                resultado.stderr[-2000:]
            )

        # ==========================================
        # 4. DEVOLVER RESULTADO
        # ==========================================

        return jsonify({
            "success": resultado.returncode == 0,
            "returncode": resultado.returncode,
            "stdout": resultado.stdout[-5000:],
            "stderr": resultado.stderr[-2000:]
        }), 200 if resultado.returncode == 0 else 500

    except subprocess.TimeoutExpired:
        return jsonify({
            "success": False,
            "error": "dbt supero el tiempo maximo"
        }), 504

    except Exception:
        app.logger.exception("Error al ejecutar dbt")

        return jsonify({
            "success": False,
            "error": "Error interno al ejecutar dbt"
        }), 500

    finally:
        # ==========================================
        # 5. LIBERAR BLOQUEO
        # ==========================================

        dbt_lock.release()


# ==========================================
# PUNTO DE ENTRADA
# ==========================================

if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=5000,
        debug=False,
        threaded=True
    )