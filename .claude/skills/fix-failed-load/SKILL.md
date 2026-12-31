---
name: fix-failed-load
description: Find out why a load failed and fix it safely. Use when the job failed, a source or table is missing data, rows were rejected, or a date was given up on.
---

# Fix a failed load

Find the cause before changing anything. Read the logs first, because the answer is usually there.

## 1. Read the error

Ask the person to run this and paste the result, unless you can query the workspace yourself:

```sql
SELECT source, load_date, failed_step, error
FROM <schema>.landing_log
WHERE status = 'failed'
ORDER BY started_at DESC
LIMIT 20
```

The other logs are `bronze_log`, `silver_log` and `gold_log`. Rejected rows are in `silver_quarantine`.

## 2. Start at the earliest layer that failed

A bronze or silver problem is often caused by landing. Fix the first failure, then look again.

| Error | Likely cause | Fix |
|---|---|---|
| 401 or 403 | Wrong or expired secret, or missing permission | A person updates Key Vault |
| 404 | Wrong URL, or the API's way of saying "no data" | Correct the URL, or set `empty_statuses: [404]` |
| 429 | Too many calls | Lower `calls_per_minute` or `max_concurrent` |
| Connect error or timeout | API down, or address blocked | Check the network policy |
| 0 rows | Empty day, or an API problem | Set `allow_empty` only if empty days are normal |
| The API's limit | Data may be missing | Ask for less per call, or add `paging` |
| Not published | A gold test failed | Look in the `_staging` table |

## 3. Make the smallest fix

- Change YAML before Python.
- Never remove a rule, a test or `row_limit` just to make an error go away. It may be right.
- If a rule rejected good rows, show the person examples and agree the new rule with them.

## 4. Reload the data

Give the person the command and explain it. Do not run it yourself.

- **A failed date** is retried on the next run. After five failures, its failed rows must be deleted from `landing_log` first.
- **Rejected rows** come back by deleting those runs from `silver_progress` and running silver. No API call is needed.
- **A `history` table** must be rebuilt, because it ignores older snapshots.

## 5. Report

Say what failed, why, what you changed, and what the person still has to run.
