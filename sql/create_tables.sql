CREATE TABLE IF NOT EXISTS
"{schema}".clima_raw (
    ciudad VARCHAR(100),
    fecha_hora TIMESTAMP,
    temperatura DOUBLE PRECISION,
    humedad DOUBLE PRECISION,
    precipitacion DOUBLE PRECISION,
    velocidad_viento DOUBLE PRECISION
);