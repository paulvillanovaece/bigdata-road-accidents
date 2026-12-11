-- Recalcul indépendant du Gold avec DuckDB, directement depuis les CSV Bronze.
-- Toutes les colonnes arrivent en texte : on refait ici notre propre validation des codes,
-- sans réutiliser le Silver de Spark.

WITH usagers_types AS (
    SELECT Num_Acc,
           CASE WHEN try_cast(grav AS INTEGER) BETWEEN 1 AND 4
                THEN try_cast(grav AS INTEGER) END AS grav,
           CASE WHEN try_cast(an_nais AS INTEGER) BETWEEN 1904 AND 2024
                THEN 2024 - try_cast(an_nais AS INTEGER) END AS age
    FROM usagers
),
blessures AS (
    SELECT Num_Acc,
           CASE WHEN bool_or(grav IN (2, 3)) THEN 1
                WHEN count(*) FILTER (WHERE grav IS NULL) = 0 THEN 0 END AS grave
    FROM usagers_types
    GROUP BY Num_Acc
),
routes AS (
    SELECT Num_Acc,
           list(DISTINCT try_cast(catr AS INTEGER))
               FILTER (WHERE try_cast(catr AS INTEGER) IN (1, 2, 3, 4, 5, 6, 7, 9)) AS codes
    FROM lieux
    GROUP BY Num_Acc
),
categories_vehicules AS (
    SELECT DISTINCT Num_Acc,
           CASE WHEN try_cast(catv AS INTEGER) IN (0, 1, 2, 3, 7, 10, 13, 14, 15, 16, 17, 20, 21,
                                                    30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40,
                                                    41, 42, 43, 50, 60, 80, 99)
                THEN CAST(try_cast(catv AS INTEGER) AS VARCHAR) END AS modalite
    FROM vehicules
),
observations AS (
    SELECT 'accident' AS unite, x.dimension, x.modalite, grave, NULL::INTEGER AS code_gravite
    FROM caract
    LEFT JOIN blessures USING (Num_Acc)
    LEFT JOIN routes USING (Num_Acc)
    CROSS JOIN LATERAL (VALUES
        ('meteo', CASE WHEN try_cast(atm AS INTEGER) BETWEEN 1 AND 9
                       THEN CAST(try_cast(atm AS INTEGER) AS VARCHAR) END),
        ('heure', CASE WHEN regexp_full_match(trim(hrmn), '([01][0-9]|2[0-3]):[0-5][0-9]')
                       THEN left(trim(hrmn), 2) END),
        ('luminosite', CASE WHEN try_cast(lum AS INTEGER) BETWEEN 1 AND 5
                            THEN CAST(try_cast(lum AS INTEGER) AS VARCHAR) END),
        ('agglomeration', CASE WHEN try_cast(agg AS INTEGER) IN (1, 2)
                               THEN CAST(try_cast(agg AS INTEGER) AS VARCHAR) END),
        ('route', CASE WHEN len(codes) > 1 THEN 'multiple' ELSE CAST(codes[1] AS VARCHAR) END)
    ) AS x(dimension, modalite)
    UNION ALL
    SELECT 'accident', 'vehicule', v.modalite, grave, NULL
    FROM categories_vehicules v
    JOIN caract USING (Num_Acc)
    LEFT JOIN blessures USING (Num_Acc)
    UNION ALL
    SELECT 'usager', 'age',
           CASE WHEN age < 18 THEN '00-17'
                WHEN age < 25 THEN '18-24'
                WHEN age < 40 THEN '25-39'
                WHEN age < 60 THEN '40-59'
                WHEN age < 75 THEN '60-74'
                WHEN age >= 75 THEN '75+' END,
           CASE WHEN grav IN (2, 3) THEN 1 WHEN grav IN (1, 4) THEN 0 END,
           grav
    FROM usagers_types
),
tailles AS (
    SELECT 'accident' AS unite, count(*) AS population FROM caract
    UNION ALL
    SELECT 'usager', count(*) FROM usagers
),
groupes AS (
    SELECT unite, dimension, coalesce(modalite, 'inconnu') AS modalite,
           count(*) AS effectif,
           count(grave) AS gravite_connue,
           count(*) FILTER (WHERE grave IS NULL) AS gravite_inconnue,
           count(*) FILTER (WHERE grave = 1) AS graves,
           CASE WHEN unite = 'usager' THEN count(*) FILTER (WHERE code_gravite = 1) END AS indemnes,
           CASE WHEN unite = 'usager' THEN count(*) FILTER (WHERE code_gravite = 2) END AS tues,
           CASE WHEN unite = 'usager' THEN count(*) FILTER (WHERE code_gravite = 3) END AS hospitalises,
           CASE WHEN unite = 'usager' THEN count(*) FILTER (WHERE code_gravite = 4) END AS blesses_legers
    FROM observations
    GROUP BY unite, dimension, coalesce(modalite, 'inconnu')
)
SELECT g.*, t.population,
       graves / nullif(gravite_connue, 0) AS taux_gravite,
       effectif / nullif(population, 0) AS proportion_population,
       gravite_connue < 30 AS faible_effectif
FROM groupes g
JOIN tailles t USING (unite)
