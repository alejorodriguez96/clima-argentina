{{ config(materialized='table') }}

SELECT
    ciudad,
    fecha,

    ROUND(AVG(temperatura)::NUMERIC, 2)
        AS temperatura_promedio,

    MAX(temperatura)
        AS temperatura_maxima,

    MIN(temperatura)
        AS temperatura_minima,

    ROUND(AVG(humedad)::NUMERIC, 2)
        AS humedad_promedio,

    SUM(precipitacion)
        AS precipitacion_total,

    ROUND(AVG(velocidad_viento)::NUMERIC, 2)
        AS velocidad_viento_promedio,

    COUNT(*)
        AS cantidad_mediciones

FROM {{ ref('stg_clima') }}

GROUP BY
    ciudad,
    fecha