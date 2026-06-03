{{ config(materialized='table') }}

WITH deduplicated AS (
    SELECT
        repo_name,
        stars,
        forks,
        open_issues,
        language,
        created_at,
        fetched_at,
        ROW_NUMBER() OVER (
            PARTITION BY repo_name 
            ORDER BY fetched_at DESC
        ) AS row_num
    FROM {{ source('public', 'github_repos') }}
),

final AS (
    SELECT
        repo_name,
        stars,
        forks,
        open_issues,
        language,
        created_at,
        fetched_at,
        ROUND(forks::numeric / NULLIF(stars, 0) * 100, 2) AS fork_rate_pct,
        ROUND(open_issues::numeric / NULLIF(stars, 0) * 100, 2) AS issue_rate_pct
    FROM deduplicated
    WHERE row_num = 1
)

SELECT * FROM final
ORDER BY stars DESC
