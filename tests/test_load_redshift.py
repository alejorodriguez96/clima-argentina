from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from src.config import CIUDADES, nombre_archivo
from src.load_redshift import cargar_clima

# ==========================================
# DATOS DE PRUEBA
# ==========================================

@pytest.fixture
def entorno_carga(tmp_path, monkeypatch):
    fecha = "2026-11-01"

    carpeta = tmp_path / "staging" / f"fecha={fecha}"
    carpeta.mkdir(parents=True)

    horas = pd.date_range(
        start=fecha,
        periods=24,
        freq="h",
    )

    for ciudad in CIUDADES:
        archivo = carpeta / f"clima_{nombre_archivo(ciudad)}.parquet"

        df = pd.DataFrame({
            "ciudad": [ciudad] * 24,
            "time": horas,
            "temperature_2m": [20.5] * 24,
            "relative_humidity_2m": [60.0] * 24,
            "precipitation": [0.0] * 24,
            "wind_speed_10m": [10.0] * 24,
        })

        df.to_parquet(archivo, index=False)

    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("REDSHIFT_SCHEMA", "schema_test")

    return fecha, carpeta


# ==========================================
# 1. CARGA EXITOSA
# ==========================================

@patch("src.load_redshift.conectar_redshift")
def test_carga_exitosa(mock_conectar, entorno_carga):
    fecha, _ = entorno_carga

    conexion = MagicMock()
    mock_conectar.return_value = conexion

    cargar_clima(fecha)

    cursor = conexion.cursor.return_value

    assert cursor.execute.called
    assert cursor.executemany.called

    # Validar cantidad de registros enviados
    registros = cursor.executemany.call_args.args[1]

    assert len(registros) == 24 * len(CIUDADES)

    conexion.commit.assert_called_once()
    conexion.rollback.assert_not_called()
    cursor.close.assert_called_once()
    conexion.close.assert_called_once()


# ==========================================
# 2. ERROR EN INSERT
# ==========================================

@patch("src.load_redshift.conectar_redshift")
def test_rollback_si_falla_insert(mock_conectar, entorno_carga):
    fecha, _ = entorno_carga

    conexion = MagicMock()
    mock_conectar.return_value = conexion

    cursor = conexion.cursor.return_value
    cursor.executemany.side_effect = RuntimeError(
        "Error simulado de Redshift"
    )

    with pytest.raises(RuntimeError, match="Error simulado"):
        cargar_clima(fecha)

    conexion.rollback.assert_called_once()
    conexion.commit.assert_not_called()
    cursor.close.assert_called_once()
    conexion.close.assert_called_once()


# ==========================================
# 3. ARCHIVOS FALTANTES
# ==========================================

@patch("src.load_redshift.conectar_redshift")
def test_archivos_faltantes(mock_conectar, entorno_carga):
    fecha, carpeta = entorno_carga

    archivo = next(carpeta.glob("*.parquet"))
    archivo.unlink()

    with pytest.raises(ValueError, match="faltantes"):
        cargar_clima(fecha)

    mock_conectar.assert_not_called()


# ==========================================
# 4. FECHA INCORRECTA
# ==========================================

@patch("src.load_redshift.conectar_redshift")
def test_fecha_incorrecta(mock_conectar, entorno_carga):
    fecha, carpeta = entorno_carga

    archivo = next(carpeta.glob("*.parquet"))

    df = pd.read_parquet(archivo)
    df["time"] = pd.date_range(
        start="2026-11-02",
        periods=24,
        freq="h",
    )

    df.to_parquet(archivo, index=False)

    with pytest.raises(ValueError, match="otra fecha"):
        cargar_clima(fecha)

    mock_conectar.assert_not_called()


# ==========================================
# 5. DIA INCOMPLETO
# ==========================================

@patch("src.load_redshift.conectar_redshift")
def test_dia_incompleto(mock_conectar, entorno_carga):
    fecha, carpeta = entorno_carga

    archivo = next(carpeta.glob("*.parquet"))

    df = pd.read_parquet(archivo)
    df = df.iloc[:23]

    df.to_parquet(archivo, index=False)

    with pytest.raises(ValueError, match="24 mediciones"):
        cargar_clima(fecha)

    mock_conectar.assert_not_called()

def test_nombre_archivo_con_tildes():
    assert nombre_archivo("San Martín de los Andes") == (
        "san_martin_de_los_andes"
    )
    assert nombre_archivo("Córdoba") == "cordoba"
    assert nombre_archivo("Buenos Aires") == "buenos_aires"
