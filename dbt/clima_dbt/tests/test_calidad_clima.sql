WITH validaciones AS (

    SELECT
        ciudad,
        fecha,
        temperatura_minima,
        temperatura_promedio,
        temperatura_maxima,
        humedad_promedio,
        precipitacion_total,
        cantidad_mediciones,

        COUNT(*) OVER (
            PARTITION BY ciudad, fecha
        ) AS cantidad_duplicados

    FROM {{ ref('mart_clima_diario') }}

)

SELECT *
FROM validaciones

WHERE
    -- Temperaturas inconsistentes
    temperatura_minima > temperatura_promedio
    OR temperatura_promedio > temperatura_maxima

    -- Humedad fuera de rango
    OR humedad_promedio NOT BETWEEN 0 AND 100

    -- Precipitaciones negativas
    OR precipitacion_total < 0

    -- Cantidad incorrecta de mediciones
    OR cantidad_mediciones <> 24

    -- Duplicados
    OR cantidad_duplicados > 1

    -- Valores nulos
    OR temperatura_minima IS NULL
    OR temperatura_promedio IS NULL
    OR temperatura_maxima IS NULL
    OR humedad_promedio IS NULL
    OR precipitacion_total IS NULL
    OR cantidad_mediciones IS NULL