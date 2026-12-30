---
name: add-api-source
description: Add a new API to the framework, from landing to gold. Use when someone wants to load, ingest or connect a new API or endpoint.
---

# Add an API source

Most new APIs need YAML only. Do not write Python until step 3 shows that you must.

## 1. Find out how the API behaves

Get these from its documentation or a sample response. Ask if you cannot find one. Do not guess.

- How do you log in: nothing, username and password, a key, or a token that expires?
- Where are the rows: at the top level, or inside a field such as `data`?
- Does it need IDs from another API or table?
- Does it take dates, and is the end date included?
- What are its limits: calls per minute, and rows per response?
- Does it return pages?
- What makes one row unique?

## 2. Copy the closest example

| If the API has | Copy |
|---|---|
| No login, parent and child calls, dates | `config/landing/rivers.yml` |
| A key in a header, a calls-per-minute limit | `config/landing/air_quality.yml` |
| A token that expires, pages | `config/landing/azure.yml` |

Put it in the file for its source system, or start a new file. List parents above their children. Set `start_date` to about a week ago, and set `row_limit` if you know the API's limit.

## 3. Only if no setting fits

Add one small function to `AUTH` or `READERS` in `notebooks/01_landing.py`, and its name to `checks.py`. If only this API is unusual, give it its own reader instead of new settings.

## 4. Add the later layers

- Bronze needs nothing.
- In `config/silver.yml`, choose columns, types and keys. The key is what never changes.
- Use `load: history` for things that change, such as devices. Leave it out for events, such as readings.
- Set `full_snapshot: true` only if every load returns the complete list.
- Add to `config/gold.yml` only if someone has asked a business question.

## 5. Check and hand over

Run `pytest`. Then tell the person:

- which secrets to add to Key Vault, by name only
- which web addresses the network policy must allow
- to run landing and bronze in development and compare the row count with the API
- anything you assumed
