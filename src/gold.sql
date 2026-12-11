-- Couche Gold (Spark SQL) : taux de gravité par modalité.
-- Lit les vues Silver caract, lieux, vehicules et usagers.
-- grave = 1 si au moins un usager tué ou hospitalisé, 0 si aucun, NULL si inconnu.

WITH blessures AS (
    SELECT Num_Acc,
           CASE WHEN MAX(CASE WHEN grav IN (2, 3) THEN 1 ELSE 0 END) = 1 THEN 1
                WHEN COUNT(grav) = COUNT(*) THEN 0 END AS grave
    FROM usagers
    GROUP BY Num_Acc
),
routes AS (
    SELECT Num_Acc,
           CASE WHEN COUNT(DISTINCT catr) > 1 THEN 'multiple'
                ELSE CAST(MIN(catr) AS STRING) END AS categorie
    FROM lieux
    GROUP BY Num_Acc
),
accidents AS (
    SELECT c.*, b.grave, r.categorie
    FROM caract c
    LEFT JOIN blessures b USING (Num_Acc)
    LEFT JOIN routes r USING (Num_Acc)
),
categories_vehicules AS (
    SELECT DISTINCT Num_Acc, catv FROM vehicules
),
observations AS (
    SELECT 'accident' AS unite, 'meteo' AS dimension, CAST(atm AS STRING) AS modalite,
           grave, CAST(NULL AS INT) AS code_gravite
    FROM accidents
    UNION ALL
    SELECT 'accident', 'heure', SUBSTRING(hrmn, 1, 2), grave, NULL FROM accidents
    UNION ALL
    SELECT 'accident', 'luminosite', CAST(lum AS STRING), grave, NULL FROM accidents
    UNION ALL
    SELECT 'accident', 'route', categorie, grave, NULL FROM accidents
    UNION ALL
    SELECT 'accident', 'agglomeration', CAST(agg AS STRING), grave, NULL FROM accidents
    UNION ALL
    SELECT 'accident', 'vehicule', CAST(v.catv AS STRING), a.grave, NULL
    FROM categories_vehicules v
    JOIN accidents a USING (Num_Acc)
    UNION ALL
    SELECT 'usager', 'age',
           CASE WHEN age_approx BETWEEN 0 AND 17 THEN '00-17'
                WHEN age_approx BETWEEN 18 AND 24 THEN '18-24'
                WHEN age_approx BETWEEN 25 AND 39 THEN '25-39'
                WHEN age_approx BETWEEN 40 AND 59 THEN '40-59'
                WHEN age_approx BETWEEN 60 AND 74 THEN '60-74'
                WHEN age_approx >= 75 THEN '75+' END,
           CASE WHEN grav IN (2, 3) THEN 1 WHEN grav IN (1, 4) THEN 0 END,
           grav
    FROM usagers
),
tailles AS (
    SELECT 'accident' AS unite, COUNT(*) AS population FROM caract
    UNION ALL
    SELECT 'usager', COUNT(*) FROM usagers
),
groupes AS (
    SELECT unite, dimension, COALESCE(modalite, 'inconnu') AS modalite,
           COUNT(*) AS effectif,
           COUNT(grave) AS gravite_connue,
           COUNT(*) - COUNT(grave) AS gravite_inconnue,
           COUNT(CASE WHEN grave = 1 THEN 1 END) AS graves,
           CASE WHEN unite = 'usager' THEN COUNT(CASE WHEN code_gravite = 1 THEN 1 END) END AS indemnes,
           CASE WHEN unite = 'usager' THEN COUNT(CASE WHEN code_gravite = 2 THEN 1 END) END AS tues,
           CASE WHEN unite = 'usager' THEN COUNT(CASE WHEN code_gravite = 3 THEN 1 END) END AS hospitalises,
           CASE WHEN unite = 'usager' THEN COUNT(CASE WHEN code_gravite = 4 THEN 1 END) END AS blesses_legers
    FROM observations
    GROUP BY unite, dimension, COALESCE(modalite, 'inconnu')
)
SELECT g.*, t.population,
       graves / NULLIF(gravite_connue, 0) AS taux_gravite,
       effectif / NULLIF(population, 0) AS proportion_population,
       gravite_connue < 30 AS faible_effectif
FROM groupes g
JOIN tailles t USING (unite)
