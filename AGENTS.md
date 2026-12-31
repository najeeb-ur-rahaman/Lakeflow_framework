# Working on this framework

This project loads APIs into Databricks. YAML files say **what** to load. A small engine knows **how**.
Read this file first, then read the code nearest to your change and copy its style.

## The most important rule: keep it simple

A new joiner should understand any function in one reading. When two solutions work, choose the one with less code.

Before writing Python, stop at the first of these that works:

1. Change a value in `config/`.
2. Use a setting that already exists. They are listed in `SETTINGS` in `checks.py`.
3. Add one small function and register it in `AUTH`, `READERS` or `LOADERS`.
4. Change the engine. Explain why the first three were not enough, and ask before you start.

Do not add:

- a class, unless it must remember something between calls. `Pacer` is the only one.
- base classes, factories, plugin systems, decorators or config objects
- a setting that only one source would use. Give that source its own reader function.
- a new package, if the standard library or Spark can do it
- options "for later". Build what is needed today.

## Where things go

| Path | What it holds |
|---|---|
| `config/landing/*.yml` | API sources, one file per source system |
| `config/silver.yml` | Columns, types, keys and rules |
| `config/gold.yml` | Business SQL and its tests |
| `checks.py` | Reading and validating the YAML. Plain Python, no Spark. |
| `notebooks/00_common.py` | Code used by every notebook |
| `notebooks/01_` to `05_` | One notebook per layer, then the final check |
| `notebooks/99_setup.py` | Run once per environment. Never part of the job. |
| `tests/` | Tests that run without Databricks |

Each layer has one job. Landing does not clean. Bronze does not choose columns. Silver does not calculate. Gold does not fix bad data.

## The patterns to copy

**1. A lookup from a name to a function.** This is how the engine grows, instead of long `if/elif` chains:

```python
async def api_key_auth(auth):
    return {"headers": {auth["header"]: get_secret(auth["key_secret"])}}

AUTH = {"none": no_auth, "basic": basic_auth, "api_key": api_key_auth, "oauth": oauth}
```

**2. The same input and output for every function in a lookup.** Every reader takes `(source, dates)` and returns a list of envelopes. Every loader takes `(checked, table)` and returns a row count. That is why the code after them never changes.

**3. Settings are plain dictionaries.** Use `source["url"]` when a setting is required, and `source.get("max_concurrent", 5)` when it has a default.

**4. Validation collects every problem** into a list, then reports them together. It does not stop at the first.

**5. The run loop.** Each `run_` function does the same thing: loop, log each item, carry on after a failure, and raise at the end. If it reads settings that no earlier layer has checked, it validates them first. Follow `run_silver`.

**6. Assume failure.** The log starts with `"status": "failed"` and changes to `"success"` only at the end of the `try`.

## Style

- Short functions that do one thing. If you need "and" to describe it, split it.
- Plain names: `rows`, `source`, `table`, `day`, `failed`. Not `df_final2` or `cfg_obj`.
- `snake_case` for functions and variables, `CAPITALS` for constants and lookups.
- f-strings for text. Spark SQL where it is clearer than DataFrame methods.
- Comments explain **why**, in plain English. Do not repeat what the line says.
- Number the steps inside a longer function: `# 1. Build it`, `# 2. Test it`, `# 3. Publish it`.
- Error messages say what is wrong and what to do about it.

Too complicated:

```python
class AuthStrategyFactory:
    def create(self, config: AuthConfig) -> BaseAuthStrategy: ...
```

Right for this project:

```python
auth_args = await AUTH[auth["type"]](auth)
```

## Rules that protect the data

Breaking one of these can lose or corrupt data:

- Every load must be safe to run twice.
- Never change or overwrite a landing file. Each load writes a new one.
- Never write a partial result. If one call fails, that source and date fails.
- Never drop bad rows silently. They go to `silver_quarantine` with a reason.
- Never hide an error. Log it, continue with the next source, and raise at the end.
- Clear a table and its memory together: bronze with its checkpoint, silver with its `silver_progress` rows.
- Keep the keys of a `log` dictionary in the same order as `LOG_SCHEMA`. They are saved by position.
- Never put a password, key or token in code, YAML, logs or tests. YAML holds the secret's name only.
- Never write a catalog or schema name in code or YAML. Use `SCHEMA`, or `{schema}` in SQL.

Never run a `DROP`, `DELETE`, `dbutils.fs.rm` or a production deployment yourself. Show the command and let a person run it.

## Checking your work

Run this after every change:

```bash
pip install pyyaml pytest
pytest
```

- A new setting needs three things: an entry in `checks.py`, the code that uses it, and a test.
- The tests do not call APIs or run Spark. Say clearly what still needs a run in the development workspace. Never claim something works if you have not run it.
- Do not guess how an API behaves. Read its documentation or ask for a sample response.

## Before you finish

- [ ] Could this have been YAML instead of Python?
- [ ] Can any line, setting or function be removed?
- [ ] Does it look like the code around it?
- [ ] Is it safe to run twice?
- [ ] Does `pytest` pass?
- [ ] Did I change only what was asked?
