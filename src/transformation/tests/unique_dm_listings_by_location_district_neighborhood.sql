-- Test singular: la combinación (district, neighborhood) debe ser única en dm_listings_by_location.
-- Si esta consulta devuelve filas, el test falla.
SELECT
    district,
    neighborhood,
    COUNT(*) AS num_filas
FROM {{ ref('dm_listings_by_location') }}
GROUP BY district, neighborhood
HAVING COUNT(*) > 1
