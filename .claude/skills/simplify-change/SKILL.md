---
name: simplify-change
description: Review a change and make it simpler, so it matches the rest of the framework. Use after writing engine code, before a pull request, or when code feels too complicated.
---

# Simplify a change

The goal is less code that does the same thing.

## 1. Look at the change and its neighbours

Read the diff, then the nearest similar function. New code should look as if the same person wrote both.

## 2. Ask these questions in order

1. Can this be deleted? Was it asked for?
2. Can it be a YAML value instead of Python?
3. Does the engine already do it?
4. Can a class become a function, or a function become one line where it is used?
5. Can an `if/elif` chain become an entry in `AUTH`, `READERS` or `LOADERS`?
6. Is there a setting that only one source uses?
7. Would a new joiner understand each name without asking?
8. Does each comment say why, not what?

## 3. Do not simplify these away

They look like extra code, but each prevents lost or wrong data:

- reading a landing file back after writing it
- `return_exceptions=True` and the error check after `asyncio.gather`
- the lock in `get_token`
- the `_staging` table in gold
- saving `silver_progress` last
- `coalesce(rule, false)`, which makes an empty value fail a rule
- using `seen_keys` for removed rows, so a rejected row is not treated as missing

## 4. Check

Run `pytest`. Behaviour must be the same as before. Tell the person what you removed and why.
