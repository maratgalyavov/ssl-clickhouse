SELECT
    us_state,
    cat_id,
    max_amount
FROM (
    SELECT
        us_state,
        cat_id,
        MAX(amount) as max_amount,
        ROW_NUMBER() OVER (PARTITION BY us_state ORDER BY MAX(amount) DESC) as rn
    FROM transactions_db.transactions
    GROUP BY us_state, cat_id
) AS ranked
WHERE rn = 1
ORDER BY us_state;

