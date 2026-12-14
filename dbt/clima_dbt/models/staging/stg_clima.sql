{{ config(materialized='view') }}

SELECT
    ciudad,
    fecha_hora,
    CAST(fecha_hora AS DATE) AS fecha,
    temperatura,
    humedad,
    precipitacion,
    velocidad_viento

FROM {{ source('raw', 'clima_raw') }}