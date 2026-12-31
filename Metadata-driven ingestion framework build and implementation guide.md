# Metadata-driven ingestion framework: build and implementation guide

30 Dec 2026 · @Najeeb

## Summary

One shared engine loads every API into Databricks, and each source is described in a short settings file instead of its own code. A new API of a type the engine already supports needs about ten lines of settings and no Python.

| Question | Answer |
| --- | --- |
| What problem does it solve? | Each API integration repeats the same login, looping, retry, logging and error-handling code. A fix has to be made many times. |
| What does it deliver? | Scheduled daily loads, automatic catch-up after failures, bad rows set aside with a reason, and history of changes. |
| What does it need? | Azure Databricks with Unity Catalog, an Azure Key Vault, a Git repository and a service principal. |
| What has been proven? | An earlier practice version ran end to end as a scheduled Databricks job, using a simulated API. The version here adds real APIs. It passes local tests with simulated responses but has not yet run in Databricks. |
| What is the main risk? | An API that returns partial data without saying so. The row limit check and the parallel run in the rollout plan are there to catch it. |

### Decisions needed before a pilot

- [ ] Which API goes first, and who owns its data?
- [ ] Who owns the engine, and who may approve a new source?
- [ ] Are development and production separate workspaces, or separate catalogs in one workspace?
- [ ] Which internet addresses may Databricks call?

## How the framework works

The settings (metadata) say what to load. The engine knows how, and is the same for every source.

![Diagram: Settings say what to load and one engine does the work (framework layers · 4 layers and a final check)](images/chart-95e78c4ce8bacb7d.png)

+ Settings (per source) · Engine (written once) · Result
+ landing/\*.yml · URL, login, dates, limits (Settings (per source))
+ Landing · Calls APIs, retries, and catches up on missed dates (Engine (written once))
+ JSON files · exact API responses (Result)
+ landing/\*.yml · reused, nothing to add (Settings (per source))
+ Bronze · Loads each new file once and turns JSON into columns (Engine (written once))
+ Raw tables · every attribute kept (Result)
+ silver.yml · columns, types, keys, rules (Settings (per source))
+ Silver · Checks rows, removes duplicates and keeps history (Engine (written once))
+ Clean tables · and rejected rows (Result)
+ gold.yml · SQL and tests (Settings (per source))
+ Gold · Builds, tests, then publishes only if every test passes (Engine (written once))
+ Business tables · for reports (Result)
+ Check: reads every layer log and fails the job if anything went wrong
+ landing/\*.yml · URL, login, dates, limits → Landing
+ Landing → JSON files
+ Landing → Bronze
+ landing/\*.yml · reused, nothing to add → Bronze
+ Bronze → Raw tables
+ Bronze → Silver
+ silver.yml → Silver
+ Silver → Clean tables
+ Silver → Gold
+ gold.yml → Gold
+ Gold → Business tables
+ Gold → Check: reads every layer log and fails the job if anything went wrong

Follow one river gauge through the layers:

1. **Landing** reads a list of stations from a table, asks the API which measures each station has, then asks for each measure’s readings for one day. It saves every response as it arrived.
2. **Bronze** finds the new files and turns each reading into a table row. Values stay as text, so an odd value cannot break the load.
3. **Silver** converts `value` to a number and `dateTime` to a timestamp, rejects impossible values, and keeps one row per measure and time.
4. **Gold** calculates the lowest, average and highest level per day, and publishes it only if its tests pass.

### Rules the design follows

| Rule | Why |
| --- | --- |
| Ask “what is missing?”, not “what failed?” | A day when the job never ran leaves no failure to find. |
| Every load is safe to repeat | Loading the same day twice gives the same result, so retries are harmless. |
| One bad source never stops the others | Each error is logged, the rest continue, and the job fails at the end. |
| Landing files are never changed | Every later layer can be rebuilt without calling an API again. |
| Bad rows are set aside, never dropped | The original row and the reason are kept. |
| Business logic stays in SQL | Settings that need if/else become a poor programming language. |

## The real APIs used as examples

Three real services cover the patterns most workplace APIs use: a chain of parent and child calls, dates, an API key, and a token that expires about every hour.

| Service | Login | Call chain | Terms |
| --- | --- | --- | --- |
| [Environment Agency river levels](https://environment.data.gov.uk/flood-monitoring/doc/reference) | None | Station → measure → readings by date | Open Government Licence. Attribution is requested. |
| [OpenAQ air quality](https://docs.openaq.org/using-the-api/api-key) | Key in the `X-API-Key` header | Location → sensor → daily values by date | [Free for non-commercial use](https://docs.openaq.org/reference). Contact OpenAQ before commercial use. |
| [Azure Resource Manager](https://learn.microsoft.com/en-us/rest/api/resources/resource-groups/list?view=rest-resources-2021-04-01) | [Microsoft Entra ID token](https://learn.microsoft.com/en-us/entra/identity-platform/v2-oauth2-client-creds-grant-flow), about one hour | Subscription → resource groups | Your own company’s data |

Start with the river data: it needs no sign-up and its licence suits workplace use.

### What each API returns

**River readings for one measure on one day.** On 28 December 2026, measure `1491TH-level-stage-i-15_min-mASD` returned 96 readings, one every 15 minutes. The rows sit inside `items`:

```json
{
  "meta": {"publisher": "Environment Agency"},
  "items": [
    {"dateTime": "2026-12-28T00:00:00Z", "value": 1.426},
    {"dateTime": "2026-12-28T00:15:00Z", "value": 1.422}
  ]
}
```

**OpenAQ sensors.** The rows sit inside `results`, and some values are nested. Silver reads them with a dotted name such as `parameter.name`:

```json
{"results": [{"id": 3917, "name": "o3 ppm", "parameter": {"name": "o3", "units": "ppm"}}]}
```

**Entra ID token.** The engine keeps the token and requests a new one five minutes before `expires_in` runs out:

```json
{"token_type": "Bearer", "expires_in": 3599, "access_token": "..."}
```

### Limits that shape the settings

| Service | Limit | Setting that handles it |
| --- | --- | --- |
| River levels | Readings go back about four weeks | `start_date`: choose a recent date |
| River levels | 500 readings per response by default | `row_limit: 500` fails the load if it is reached |
| OpenAQ | [60 calls a minute, 2,000 an hour](https://docs.openaq.org/using-the-api/rate-limits) | `calls_per_minute: 50` |
| OpenAQ | [At most 1,000 rows per page](https://docs.openaq.org/using-the-api/pagination) | `limit=1000` in the URL and `row_limit: 1000` |
| Azure | Long lists include a `nextLink` | `paging` |

OpenAQ’s hourly limit has no setting of its own. At 50 calls a minute, a large first load would pass 2,000 calls in about 40 minutes, so begin with a few sensors and a recent start date.

## Project setup

The project is one Git repository. People adding sources normally touch only the `config` folder.

```text
metadata_framework/
  databricks.yml                  environments: dev and prod
  AGENTS.md                       rules for coding agents
  CLAUDE.md                       points Claude Code to AGENTS.md
  .claude/skills/                 three step-by-step skills
  checks.py                       reads and validates settings
  pytest.ini
  config/
    landing/rivers.yml            one file per source system
    landing/air_quality.yml
    landing/azure.yml
    silver.yml
    gold.yml
  notebooks/
    00_common   01_landing   02_bronze   03_silver   04_gold   05_check
    99_setup                      run once per environment
  resources/job.yml               the scheduled job
  tests/test_metadata.py          runs on every proposed change
  .github/workflows/test_and_deploy.yml
```

### First run in development

1. Create the repository and open it in Databricks as a Git folder.
2. Add the files from the Code tab, and the settings files shown in the next sections.
3. In the first settings cell of each notebook, set the default `schema`, `secret_scope` and `root` for your development environment.
4. Get an OpenAQ key and store it as a secret named `openaq-key`. To start without it, add `enabled: false` under `defaults` in `air_quality.yml`. Then leave `air_sensors` and `air_daily` out of `silver.yml`, and `air_daily` out of `gold.yml`.
5. Run `99_setup` once. It creates the schema and three small lists: stations, air-quality locations and Azure subscriptions.
6. Set `start_date` in both date-based sources to about a week ago.
7. Run notebooks 01 to 05 in order.

### Values passed in by the job

| Parameter | Development | Production |
| --- | --- | --- |
| `schema` | `dev.ingestion` | `prod.ingestion` |
| `secret_scope` | `ingestion-dev` | `ingestion-prod` |
| `root` | Set by the deployment | Set by the deployment |
| `since` | Job start time | Job start time |

The notebooks and settings files are the same in both environments, so the code tested in development is the code that runs in production.

## Landing: from API to files

Landing calls each API and saves the exact response, one file per source and date. The code is `01_landing` in the Code tab.

### A parent and child chain

`config/landing/rivers.yml` describes three linked sources. Each child reads its parameters from its parent’s latest file:

```yaml
defaults:
  type: api
  records_at: items
  max_concurrent: 5

sources:
  - name: river_stations
    type: sql
    query: SELECT station_id FROM {schema}.dim_stations WHERE active
    records_at: null

  - name: river_measures
    url: https://environment.data.gov.uk/flood-monitoring/id/stations/{station_id}/measures
    for_each:
      source: river_stations
      params: {station_id: station_id}

  - name: river_readings
    url: https://environment.data.gov.uk/flood-monitoring/id/measures/{measure_id}/readings?date={date}
    load_by: date
    start_date: 2026-12-21
    reload_days: 2
    row_limit: 500
    for_each:
      source: river_measures
      params: {station_id: station_id, measure_id: notation}
```

In `params`, the left side is the name used in the URL. The right side is the field in the parent’s response. Values sent to the parent are available too, which is how `station_id` reaches the third call.

### An API key

`config/landing/air_quality.yml` shares one login across the whole file:

```yaml
defaults:
  type: api
  records_at: results
  calls_per_minute: 50
  auth:
    type: api_key
    header: X-API-Key
    key_secret: openaq-key

sources:
  - name: air_locations
    type: sql
    query: SELECT location_id FROM {schema}.dim_air_locations WHERE active
    records_at: null

  - name: air_sensors
    url: https://api.openaq.org/v3/locations/{location_id}/sensors
    for_each:
      source: air_locations
      params: {location_id: location_id}

  - name: air_daily
    url: https://api.openaq.org/v3/sensors/{sensor_id}/days?date_from={date}&date_to={next_date}&limit=1000
    load_by: date
    start_date: 2026-12-21
    reload_days: 2
    row_limit: 1000
    allow_empty: true
    for_each:
      source: air_sensors
      params: {location_id: location_id, sensor_id: id}
```

### A token that expires

`config/landing/azure.yml` uses Microsoft Entra ID. It is switched off until you add your tenant and an app registration with the Reader role on the subscriptions you list:

```yaml
defaults:
  type: api
  enabled: false
  records_at: value
  auth:
    type: oauth
    token_url: https://login.microsoftonline.com/<your-tenant-id>/oauth2/v2.0/token
    scope: https://management.azure.com/.default
    id_secret: azure-reader-id
    key_secret: azure-reader-secret

sources:
  - name: azure_subscriptions
    type: sql
    query: SELECT subscription_id FROM {schema}.dim_subscriptions
    records_at: null

  - name: azure_resource_groups
    url: https://management.azure.com/subscriptions/{subscription_id}/resourcegroups?api-version=2021-04-01
    paging: {type: next_link, link_at: nextLink}
    for_each:
      source: azure_subscriptions
      params: {subscription_id: subscription_id}
```

### Every landing setting

| Setting | Meaning |
| --- | --- |
| `name` | Unique, lower case. Becomes the folder and table name. |
| `type` | `api`, or `sql` to read a list from a table |
| `enabled` | `false` switches the source off |
| `url` | Address, with placeholders such as `{station_id}` and `{date}` |
| `query` | The SQL for a `sql` source |
| `records_at` | Where the rows sit in the response, such as `items`. Leave out if the response is the rows. |
| `for_each` | The parent source and which of its fields to use |
| `auth` | `basic`, `api_key` or `oauth`, with the names of its secrets |
| `load_by: date` | Load one day at a time, from `start_date` to yesterday |
| `reload_days` | Load the last few days again, for APIs that correct recent data |
| `max_concurrent` | Calls running at the same time. Default 5. |
| `calls_per_minute` | Spaces calls out to respect the API’s limit |
| `row_limit` | Fail if one response reaches this many rows, because data may be missing |
| `allow_empty` | Accept a load with no rows |
| `empty_statuses` | Status codes this API uses for “no data”, such as `[404]` |
| `paging` | See Optional: APIs that return pages |

### Dates in URLs

| Placeholder | For 21 December 2026 |
| --- | --- |
| `{date}` | 2026-12-21 |
| `{next_date}` | 2026-12-22 |
| `{date_unix}` | 1797811200 |
| `{next_date_unix}` | 1797897600 |

Check whether each API includes the end date. If it does, use `{date}` for both ends. If its documentation is unclear, use `{next_date}`: silver removes any overlap, but nothing can restore a missing day.

### What happens when a call fails

1. **Busy or briefly broken** (429, 500, 502, 503, 504, a timeout or a dropped connection): up to four tries. The engine waits as long as the API asks, up to two minutes, or 1, 2 then 4 seconds.
2. **Any call in a load still fails:** nothing is saved for that source and date, so a partial file is never marked as complete.
3. **Next run:** every date without a success is tried again.
4. **After five failed attempts:** the engine stops trying that date and reports it on every run until someone acts.

## Bronze, silver and gold

Bronze needs no new settings. Silver needs decisions about meaning, and gold needs SQL.

### Bronze: files to raw tables

Bronze uses Auto Loader, the Databricks tool that remembers which files it has already read. Its memory is called a checkpoint.

- One row per record in the response, with every attribute kept as text.
- Columns starting `param_` hold values sent to the API. Columns starting `_` are for tracking, such as `_source_file`.
- New attributes become new columns automatically. Anything that does not fit goes to `_rescued_data`.
- Lists inside a record stay as one column. Splitting them here would multiply rows and make totals wrong.

### Silver: clean tables

`config/silver.yml` chooses columns, types, keys and rules:

```yaml
tables:
  - name: river_measures
    source: bronze_river_measures
    load: history
    full_snapshot: true
    columns:
      measure_id: {from: notation, type: string}
      station_id: {from: param_station_id, type: string}
      label: {from: label, type: string}
      parameter: {from: parameterName, type: string}
      unit: {from: unitName, type: string}
    keys: [measure_id]

  - name: river_readings
    source: bronze_river_readings
    columns:
      measure_id: {from: param_measure_id, type: string}
      station_id: {from: param_station_id, type: string}
      reading_time: {from: dateTime, type: timestamp}
      value: {from: value, type: double}
    keys: [measure_id, reading_time]
    rules:
      has_value: value IS NOT NULL
      sensible_value: value BETWEEN -100 AND 5000

  - name: air_sensors
    source: bronze_air_sensors
    load: history
    full_snapshot: true
    columns:
      sensor_id: {from: id, type: bigint}
      location_id: {from: param_location_id, type: bigint}
      pollutant: {from: parameter.name, type: string}
      unit: {from: parameter.units, type: string}
    keys: [sensor_id]

  - name: air_daily
    source: bronze_air_daily
    columns:
      sensor_id: {from: param_sensor_id, type: bigint}
      location_id: {from: param_location_id, type: bigint}
      day: {from: period.datetimeFrom.local, type: date}
      value: {from: value, type: double}
    keys: [sensor_id, day]
    rules:
      not_negative: value >= 0
```

The limits in `sensible_value` are examples. Ask the people who know the data for real ones.

| `load` | Use it for | What it does |
| --- | --- | --- |
| `latest` (default) | Events, such as readings and orders | Keeps the newest copy of each key |
| `history` | Things that change, such as devices and customers | Closes the old version and adds a new one, with `valid_from`, `valid_to` and `is_current` |

Choosing a key: use what never changes. If a device can move between sites, `device_id` is the key and `site` is not.

Set `full_snapshot: true` only when every load contains the complete list, because anything missing is then marked as ended.

Rejected rows go to `silver_quarantine` with the original row and the reason.

### Gold: business tables

`config/gold.yml` holds the SQL and its tests. A test is a query that looks for bad rows, so finding none means it passed:

```yaml
tables:
  - name: river_daily
    query: |
      SELECT r.station_id, m.label, m.parameter, m.unit,
             to_date(r.reading_time) AS day,
             min(r.value) AS lowest,
             round(avg(r.value), 3) AS average,
             max(r.value) AS highest,
             count(*) AS readings
      FROM {schema}.silver_river_readings r
      LEFT JOIN (SELECT measure_id, max_by(label, valid_from) AS label,
                        max_by(parameter, valid_from) AS parameter, max_by(unit, valid_from) AS unit
                 FROM {schema}.silver_river_measures GROUP BY measure_id) m
        ON r.measure_id = m.measure_id
      GROUP BY r.measure_id, r.station_id, m.label, m.parameter, m.unit, to_date(r.reading_time)
    tests:
      every_reading_has_a_label: SELECT * FROM {this} WHERE label IS NULL
      no_readings_lost_or_doubled: >
        SELECT 1 WHERE (SELECT sum(readings) FROM {this})
                    <> (SELECT count(*) FROM {schema}.silver_river_readings)

  - name: air_daily
    query: |
      SELECT a.location_id, s.pollutant, s.unit, a.day, round(avg(a.value), 4) AS average
      FROM {schema}.silver_air_daily a
      LEFT JOIN (SELECT sensor_id, max_by(pollutant, valid_from) AS pollutant, max_by(unit, valid_from) AS unit
                 FROM {schema}.silver_air_sensors GROUP BY sensor_id) s
        ON a.sensor_id = s.sensor_id
      GROUP BY a.location_id, s.pollutant, s.unit, a.day
    tests:
      every_value_has_a_pollutant: SELECT * FROM {this} WHERE pollutant IS NULL
```

Each table is built under a temporary `_staging` name and tested before it replaces the published one. If a test fails, reports keep showing the previous version.

These queries use each measure’s latest description. To use the value that was true on the day, join on the dates instead:

```sql
JOIN prod.ingestion.silver_river_measures m
  ON r.measure_id = m.measure_id
 AND to_date(r.reading_time) >= m.valid_from
 AND (m.valid_to IS NULL OR to_date(r.reading_time) < m.valid_to)
```

Readings older than the first description loaded find no match with this join, so decide how to treat them.

## Job, checks and deployment

One job runs five notebooks in order: landing, bronze, silver, gold and check. It is defined in `resources/job.yml`, so changes to it are reviewed like any other change.

### Why the check task exists

Every task after landing uses the run condition [All done](https://learn.microsoft.com/en-us/azure/databricks/jobs/run-if), so one broken API does not stop healthy data from reaching reports.

That has a side effect. Databricks can end such a run as “Succeeded with failures”, which [counts as a success](https://learn.microsoft.com/en-us/azure/databricks/jobs/notifications) and sends no failure email. The check task runs last, reads every layer’s log and fails if it finds a problem. The job then fails too, and the email is sent.

The check reports:

- any source or table that failed in this run
- any layer that logged nothing
- any date that was given up on after five failed attempts

It does not yet report rejected rows. Agree a threshold with each data owner before adding that.

### How a change reaches production

1. A developer edits the settings on a branch and tests them in development.
2. A pull request runs `tests/test_metadata.py`. It catches typos, missing settings, duplicate names, and silver tables whose source nothing loads.
3. A colleague approves, and the change is merged to `main`.
4. The pipeline deploys to production as a service principal.

The deployment tool is [Declarative Automation Bundles](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/), formerly Databricks Asset Bundles. In development mode it adds a prefix to job names and [pauses schedules](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/deployment-modes).

## Working with a coding agent

The repository tells coding agents to keep changes small and copy the style already there. The full text is in the Code tab.

| File | Purpose |
| --- | --- |
| `AGENTS.md` | The rules: keep it simple, patterns to copy, style, and rules that protect the data |
| `CLAUDE.md` | One line that [imports `AGENTS.md`](https://code.claude.com/docs/en/memory), so there is only one set of rules to maintain |
| `add-api-source` | Skill: add an API from landing to gold |
| `fix-failed-load` | Skill: find the cause of a failure and fix it safely |
| `simplify-change` | Skill: make a change shorter without removing its safeguards |

The main rule is an order of preference: change a value in the settings, then use an existing setting, then add one small function. Changing the engine comes last, and the agent must ask first.

These files guide an agent but do not enforce anything. Keep the tests, the pull request review and limited production access in place. When a reviewer corrects the same mistake twice, add a line to `AGENTS.md`.

## Implementing it at work on Azure

Four things must be in place before the first real API: secrets, network access, an identity for the job, and separate environments. Your platform team usually owns all four, so ask early.

### Secrets in Azure Key Vault

Settings files hold only the names of secrets. The values stay in Key Vault, and Databricks reads them through a secret scope.

1. Create one Key Vault for each environment. Anyone given access to a scope [can read every secret in that vault](https://learn.microsoft.com/en-us/azure/databricks/security/secrets/workspace-secret-scopes).
2. Set its permission model to **Vault access policy**. Azure role-based access is not supported for these scopes.
3. If the vault has a firewall, allow trusted Microsoft services through it.
4. Open `https://<your-workspace>#secrets/createScope` (capital S). Enter the scope name, and the vault’s DNS name and resource ID from its Properties page.
5. Give the job’s service principal read access to the scope.

### Network access

Serverless compute may be blocked from calling outside addresses. An account admin controls this with a [network policy](https://learn.microsoft.com/en-us/azure/databricks/security/network/serverless-network-security/manage-network-policies). In restricted mode, ask for these addresses:

| Address | Needed for |
| --- | --- |
| `environment.data.gov.uk` | River levels |
| `api.openaq.org` | Air quality |
| `login.microsoftonline.com`, `management.azure.com` | Azure example |
| Each workplace API and its login address | Your real sources |
| Your Python package source | Installing `httpx` |

Some APIs accept calls only from approved IP addresses. Ask each provider, because it affects how Databricks must connect.

### Identity and permissions

Run the production job as a [service principal](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/run-as), not a person, so it keeps working when someone leaves. It needs to:

- use the catalog, and use the schema and create tables and volumes in it
- read the secret scope
- read the deployed files

People need read access to gold. Limit silver and bronze to the data team, and limit landing further if responses contain personal data.

### Deploying without stored passwords

| Tool | Sign-in type | Guide |
| --- | --- | --- |
| GitHub Actions | `github-oidc` | [Microsoft guide](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/provider-github) |
| Azure DevOps | `azure-devops-oidc` | [Microsoft guide](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/provider-azure-devops) |

Both let the pipeline sign in as the service principal without a saved token. The Code tab has the GitHub version.

### Moving an existing asyncio script

Most of a typical script is already covered by the engine. What remains becomes settings:

| In the script | In the framework |
| --- | --- |
| Query for the list of sites | A `sql` source |
| Loop over sites, then IDs | `for_each`, one source per level |
| `asyncio.gather` and a semaphore | `max_concurrent` |
| Code that refreshes the hourly token | `auth: type: oauth` |
| Date arithmetic | `{date}` and `{next_date}` |
| Retry and sleep code | Built in |
| Renaming and converting fields | `silver.yml` |
| Calculations and joins | `gold.yml` |

If an API needs something unusual, such as a POST request or a signed URL, add one reader function. Do not add settings that only one source will use.

### Rollout plan

1. **Prove the platform.** Run the river example in development. This tests networking, permissions and deployment without a business system involved.
2. **Pilot one real API.** Choose one with the site → ID → dates pattern and a helpful owner.
3. **Run in parallel.** Keep the existing script running for at least a week and compare row counts and totals each day.
4. **Switch over.** Move reports to the new tables, then retire the script.
5. **Add three to five more sources.** Let real needs decide which features come next.
6. **Open it to other teams** once two people other than the author have each added a source using only this document.

Move from step 3 to step 4 only when every difference is explained, not merely small.

### Who does what

| Role | Responsibility |
| --- | --- |
| Engine owner | The notebooks, `checks.py`, releases and reviews |
| Source owner | Settings and rules for their sources, and fixing rejected rows |
| Platform team | Workspaces, Key Vault, network policy and service principals |
| Report owner | The meaning of gold tables and their tests |

## Runbook

Most daily work is adding a source or finding out why one failed. The examples use the production schema, `prod.ingestion`.

### Add a new API

1. Read its documentation and answer: how do you log in, where are the rows, is the end date included, what are the limits, and does it return pages?
2. Call it once by hand and save a sample response.
3. Add its secrets to Key Vault.
4. Add the source to a file in `config/landing`, with a `start_date` about a week ago.
5. Run landing and bronze in development. Compare the row count with the sample.
6. Check your proposed key. This should return nothing:

   ```sql
   SELECT param_measure_id, dateTime, count(DISTINCT value)
   FROM dev.ingestion.bronze_river_readings
   GROUP BY ALL HAVING count(DISTINCT value) > 1
   ```
7. Add the table to `silver.yml` and, if needed, `gold.yml`.
8. Open a pull request.

The query looks for one key with two different values. A corrected reading can cause this too, so check any rows it finds.

### The job failed

Open the `check` task first. It lists every problem with its reason.

| Message | Likely cause | What to do |
| --- | --- | --- |
| 401 or 403 | Wrong or expired secret, or missing permission | Update the value in Key Vault and run again |
| 404 | Wrong URL, or this API’s way of saying “no data” | Fix the URL, or add `empty_statuses: [404]` |
| 429 | Too many calls | Lower `calls_per_minute` or `max_concurrent` |
| Connect error or timeout | API down, or address blocked by the network policy | Try again, then ask the platform team |
| Source returned 0 rows | No data, or the API has a problem | Check the API. If empty days are normal, set `allow_empty` |
| Got N rows, the API’s limit | Data is probably missing | Ask for less per call, or add `paging` |
| Not published | A gold test failed | Look in the `_staging` table |
| Gave up, needs a person | Five failed attempts for one date | Fix the cause, then reset the date as below |

### Try a given-up date again

```sql
DELETE FROM prod.ingestion.landing_log
WHERE source = 'river_readings' AND load_date = '2026-12-23' AND status = 'failed'
```

The next run loads it.

### Bring back rejected rows after fixing a rule

Bronze still has the originals, so no API call is needed. For a `latest` table, clear the progress for the affected loads, then run silver:

```sql
DELETE FROM prod.ingestion.silver_progress
WHERE table_name = 'river_readings' AND bronze_run_id IN
  (SELECT bronze_run_id FROM prod.ingestion.silver_quarantine WHERE table_name = 'river_readings')
```

For a `history` table, rebuild it instead, because older snapshots are ignored once newer ones are loaded.

### Rebuild a table

Clear a table and its memory together. Clearing only one causes duplicates or gaps.

| Layer | Clear both of these | Then run |
| --- | --- | --- |
| Bronze | The table, and its folder under `checkpoints/bronze` | Bronze, then silver |
| Silver | The table, and its rows in `silver_progress` | Silver, then gold |
| Gold | Nothing: it is rebuilt every run | Gold |

Pause the schedule first, and try it in development before production. Never delete landing files: some APIs cannot supply old data again.

## Optional: APIs that return pages

Skip this if an API returns everything in one response. Some APIs switch to pages only when results grow, so set `row_limit` on every source whose limit you know.

**Page numbers.** The engine asks for page 1, 2, 3 and so on, until a page is not full:

```yaml
paging: {type: page_number, page_param: page, size_param: limit, size: 1000}
```

**Next link.** Each response contains the address of the next page. The engine follows it until there is none:

```yaml
paging: {type: next_link, link_at: nextLink}
```

Each page is saved as its own line in the landing file, so the later layers need no change. With page numbers, set `size` no higher than the API allows. If the API quietly returns fewer rows, the engine takes the first page as the last.

## Known limits

| Limit | When it matters | What to do |
| --- | --- | --- |
| One source and date is held in memory | Very large responses | Load smaller date ranges or fewer parents per source |
| A child reads its parent’s latest file | The parent is itself loaded by date | Extend `param_sets` to use the same date |
| Corrections older than `reload_days` are missed | APIs that revise old data | Raise `reload_days`, or reload monthly |
| `latest` tables never remove rows | The API deletes records | Use `history` with `full_snapshot`, if the full list is returned |
| Gold is rebuilt from scratch | Billions of rows | Update only the days that changed |
| Sources run one after another | Many slow sources | Split the settings into several jobs |
| No CSV or SFTP reader | File-based sources | Add a landing and a bronze reader. Silver and gold stay the same. |

## Glossary

| Term | Meaning |
| --- | --- |
| Metadata | Settings that describe what to load, without doing it |
| Engine | The shared code that reads the settings and does the work |
| Landing, bronze, silver, gold | The four stages, from raw files to business tables |
| Auto Loader | The Databricks tool that finds and loads new files |
| Checkpoint | Auto Loader’s memory of the files it has read |
| Quarantine | Where rejected rows are kept, with the reason |
| Snapshot | A complete list as it was at one moment |
| Unity Catalog | Where Databricks organises tables and controls access |
| Service principal | An identity for software rather than a person |
| Bundle | The files that describe a Databricks job so it can be deployed |

# Code

These are the engine and deployment files. The settings files are shown in the Guide tab. In notebooks, `# COMMAND ----------` marks a new cell.

## First cells of every notebook

Notebooks 01 to 05 start with these two cells. `99_setup` uses only the first. `01_landing` has `%pip install httpx` in a cell above them.

```python
dbutils.widgets.text("schema", "dev.ingestion")
dbutils.widgets.text("secret_scope", "ingestion-dev")
dbutils.widgets.text("root", "/Workspace/Users/you@example.com/metadata_framework")

SCHEMA = dbutils.widgets.get("schema")
SECRET_SCOPE = dbutils.widgets.get("secret_scope")
ROOT = dbutils.widgets.get("root")
CONFIG = f"{ROOT}/config"
VOLUMES = f"/Volumes/{SCHEMA.replace('.', '/')}"

# COMMAND ----------

# MAGIC %run ./00_common
```

## 00\_common

```python
import sys, uuid
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, ROOT)
from checks import (AUTH_REQUIRED, REQUIRED, load_sources, load_tables,
                    validate, validate_tables)

def save_log(log):
    row = [tuple(log.values())]
    spark.createDataFrame(row, LOG_SCHEMA).write.mode("append").saveAsTable(LOG_TABLE)
```

## 99\_setup

```python
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.dim_stations AS
SELECT * FROM VALUES ('1491TH', true), ('3400TH', true), ('1029TH', true) AS t(station_id, active)""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.dim_air_locations AS
SELECT * FROM VALUES (2178, true) AS t(location_id, active)""")

spark.sql(f"CREATE TABLE IF NOT EXISTS {SCHEMA}.dim_subscriptions (subscription_id string)")
```

## 01\_landing

```python
import asyncio, glob, json, os, time
from collections import Counter
from urllib.parse import quote

import httpx

LANDING = f"{VOLUMES}/landing"
LOG_TABLE = f"{SCHEMA}.landing_log"
LOG_SCHEMA = """
    run_id string, source string, load_date date, status string, failed_step string, error string,
    calls long, rows long, file string, started_at timestamp, ended_at timestamp
"""
spark.sql(f"CREATE VOLUME IF NOT EXISTS {SCHEMA}.landing")
spark.sql(f"CREATE TABLE IF NOT EXISTS {LOG_TABLE} ({LOG_SCHEMA})")

client = httpx.AsyncClient(timeout=60, follow_redirects=True)

# COMMAND ----------

def get_secret(name):
    return dbutils.secrets.get(scope=SECRET_SCOPE, key=name)

TOKENS = {}
TOKEN_LOCK = asyncio.Lock()

async def get_token(auth):
    key = (auth["token_url"], auth["id_secret"], auth.get("scope"))
    async with TOKEN_LOCK:                                             # one refresh at a time
        saved = TOKENS.get(key)
        if saved is None or time.time() > saved["refresh_at"]:
            form = {
                "grant_type": "client_credentials",
                "client_id": get_secret(auth["id_secret"]),
                "client_secret": get_secret(auth["key_secret"]),
            }
            if "scope" in auth:
                form["scope"] = auth["scope"]
            response = await client.post(auth["token_url"], data=form)
            response.raise_for_status()
            body = response.json()
            life = int(body.get("expires_in", 3600))
            # refresh 5 minutes early, or at half-life for short tokens
            saved = {"token": body["access_token"], "refresh_at": time.time() + max(life - 300, life / 2)}
            TOKENS[key] = saved
        return saved["token"]

async def no_auth(auth):
    return {}

async def basic_auth(auth):
    return {"auth": (get_secret(auth["username_secret"]), get_secret(auth["password_secret"]))}

async def api_key_auth(auth):
    return {"headers": {auth["header"]: get_secret(auth["key_secret"])}}

async def oauth(auth):
    return {"headers": {"Authorization": f"Bearer {await get_token(auth)}"}}

AUTH = {"none": no_auth, "basic": basic_auth, "api_key": api_key_auth, "oauth": oauth}
assert set(AUTH) == set(AUTH_REQUIRED), "checks.py is out of date"

# COMMAND ----------

MAX_TRIES = 4
RETRY_STATUS = {429, 500, 502, 503, 504}       # "too busy" or "temporarily broken"

class Pacer:
    """Spaces calls out so a source stays under its calls-per-minute limit."""
    def __init__(self, calls_per_minute=None):
        self.gap = 60 / calls_per_minute if calls_per_minute else 0
        self.next_slot = 0

    async def wait(self):
        now = time.monotonic()
        slot = max(now, self.next_slot)
        self.next_slot = slot + self.gap
        await asyncio.sleep(slot - now)

def seconds_to_wait(response, attempt):
    """Do what the API asks if it says how long to wait. Otherwise 1, 2, 4 seconds."""
    if response is not None:
        for header in ("retry-after", "x-ratelimit-reset"):
            value = response.headers.get(header, "")
            if value.isdigit() and int(value) <= 120:
                return int(value)
    return 2 ** (attempt - 1)

async def call_api(url, source, pacer):
    auth = source.get("auth", {"type": "none"})
    for attempt in range(1, MAX_TRIES + 1):
        auth_args = await AUTH[auth["type"]](auth)          # checks the token before every call
        await pacer.wait()
        try:
            response = await client.get(url, **auth_args)
        except httpx.TransportError:                        # timeout or dropped connection
            response = None
            if attempt == MAX_TRIES:
                raise
        if response is not None:
            if response.status_code in source.get("empty_statuses", []):
                return None                                 # this API's way of saying "no data"
            if response.status_code not in RETRY_STATUS or attempt == MAX_TRIES:
                break
        await asyncio.sleep(seconds_to_wait(response, attempt))
    response.raise_for_status()
    return response.json()

# COMMAND ----------

def get_path(body, path):
    """get_path(body, "meta.found") returns body["meta"]["found"], or None if it is not there."""
    for part in path.split("."):
        body = body.get(part) if isinstance(body, dict) else None
    return body

def to_rows(body, records_at=None):
    if body is None:
        return []
    if records_at:
        body = body[records_at]
    return body if isinstance(body, list) else [body]

def add_to_url(url, **params):
    extra = "&".join(f"{name}={value}" for name, value in params.items())
    return url + ("&" if "?" in url else "?") + extra

async def call_all_pages(url, source, pacer):
    """Returns a list of responses. Without a 'paging' setting, that is one response."""
    paging = source.get("paging")
    records_at = source.get("records_at")

    if paging is None:
        body = await call_api(url, source, pacer)
        limit = source.get("row_limit")
        if limit and len(to_rows(body, records_at)) >= limit:
            raise ValueError(f"got {limit} rows, the API's limit, so data may be missing")
        return [body]

    bodies = []
    if paging["type"] == "page_number":
        page = paging.get("first_page", 1)
        while True:
            page_url = add_to_url(url, **{paging["page_param"]: page, paging["size_param"]: paging["size"]})
            bodies.append(await call_api(page_url, source, pacer))
            if len(to_rows(bodies[-1], records_at)) < paging["size"]:
                return bodies                               # a page that is not full is the last one
            page += 1

    while url:                                              # next_link
        bodies.append(await call_api(url, source, pacer))
        url = get_path(bodies[-1], paging["link_at"])
    return bodies

# COMMAND ----------

def latest_file(name):
    files = sorted(glob.glob(f"{LANDING}/{name}/load_date=*/*.json"))
    if not files:
        raise FileNotFoundError(f"parent '{name}' has no landing file yet")
    return files[-1]

def param_sets(source):
    if "for_each" not in source:
        return [{}]                                         # no parent: one call, no parameters
    parent = source["for_each"]
    sets = []
    with open(latest_file(parent["source"])) as f:
        for line in f:
            saved = json.loads(line)
            for row in to_rows(saved["body"], saved["records_at"]):
                known = {**saved["params"], **row}          # what we sent + what came back
                chosen = {name: known[field] for name, field in parent["params"].items()}
                if chosen not in sets:
                    sets.append(chosen)
    return sets

def envelope(source, params, body):
    return {
        "source": source["name"],
        "params": params,
        "records_at": source.get("records_at"),
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "body": body,                                       # the response, untouched
    }

async def read_api(source, dates):
    limit = asyncio.Semaphore(source.get("max_concurrent", 5))
    pacer = Pacer(source.get("calls_per_minute"))

    async def one_call(params):
        async with limit:
            params = {**params, **dates}
            safe = {name: quote(str(value), safe="") for name, value in params.items()}
            bodies = await call_all_pages(source["url"].format(**safe), source, pacer)
            return [envelope(source, params, body) for body in bodies if body is not None]

    calls = [one_call(params) for params in param_sets(source)]
    results = await asyncio.gather(*calls, return_exceptions=True)

    errors = [r for r in results if isinstance(r, Exception)]
    if errors:
        raise RuntimeError(f"{len(errors)} of {len(results)} calls failed. "
                           f"First error: {type(errors[0]).__name__}: {errors[0]}")
    return [response for group in results for response in group]

async def read_sql(source, dates):
    query = source["query"].replace("{schema}", SCHEMA)
    rows = [row.asDict() for row in spark.sql(query).collect()]
    return [envelope(source, dates, rows)]

READERS = {"api": read_api, "sql": read_sql}
assert set(READERS) == set(REQUIRED), "checks.py is out of date"

# COMMAND ----------

MAX_ATTEMPTS = 5

def date_values(day):
    """Every date format an API might want in its URL."""
    next_day = day + timedelta(days=1)
    unix = lambda d: int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())
    return {"date": str(day), "next_date": str(next_day),
            "date_unix": unix(day), "next_date_unix": unix(next_day)}

def dates_to_load(source, today):
    history = spark.sql(f"""
        SELECT load_date, status FROM {LOG_TABLE}
        WHERE source = '{source['name']}' AND load_date IS NOT NULL
    """).collect()
    done = {row["load_date"] for row in history if row["status"] == "success"}
    failures = Counter(row["load_date"] for row in history if row["status"] == "failed")

    yesterday = today - timedelta(days=1)
    reload_from = today - timedelta(days=source.get("reload_days", 0))    # recent days can still change
    to_load, gave_up = [], []
    day = source["start_date"]
    while day <= yesterday:
        if day not in done and failures[day] >= MAX_ATTEMPTS:
            gave_up.append(day)
        elif day not in done or day >= reload_from:
            to_load.append(day)
        day += timedelta(days=1)
    return to_load, gave_up

def write_landing(name, folder_date, responses):
    folder = f"{LANDING}/{name}/load_date={folder_date}"
    os.makedirs(folder, exist_ok=True)
    path = f"{folder}/{datetime.now(timezone.utc):%Y%m%dT%H%M%S%f}.json"
    with open(path, "w") as f:
        for response in responses:
            f.write(json.dumps(response, default=str) + "\n")
    with open(path) as f:                                   # read it back: did it all arrive?
        if sum(1 for _ in f) != len(responses):
            raise IOError(f"{path} is incomplete")
    return path

async def ingest(source, run_id, today, load_date=None):
    log = {
        "run_id": run_id, "source": source["name"], "load_date": load_date,
        "status": "failed", "failed_step": "read", "error": None,
        "calls": None, "rows": None, "file": None,
        "started_at": datetime.now(timezone.utc), "ended_at": None,
    }
    try:
        dates = date_values(load_date) if load_date else {}
        responses = await READERS[source["type"]](source, dates)
        log["calls"] = len(responses)
        log["rows"] = sum(len(to_rows(r["body"], r["records_at"])) for r in responses)
        if log["rows"] == 0 and not source.get("allow_empty", False):
            raise ValueError("source returned 0 rows, so nothing was written")

        if log["rows"]:
            log["failed_step"] = "write"
            log["file"] = write_landing(source["name"], load_date or today, responses)
        log["status"] = "success"
        log["failed_step"] = None
    except Exception as error:
        log["error"] = f"{type(error).__name__}: {error}"[:500]
    log["ended_at"] = datetime.now(timezone.utc)
    return log

# COMMAND ----------

async def run_landing(folder, today=None):
    today = today or date.today()
    sources = load_sources(folder)
    errors = validate(sources)
    if errors:
        raise ValueError("Fix these first:\n" + "\n".join(errors))

    run_id = str(uuid.uuid4())
    failed = []
    for source in sources:
        name = source["name"]
        if not source.get("enabled", True):
            print(f"{name}: skipped")
            continue

        days = [None]                                       # no dates: one full load
        if source.get("load_by") == "date":
            days, gave_up = dates_to_load(source, today)
            failed += [f"{name} {day} (gave up)" for day in gave_up]

        for day in days:
            log = await ingest(source, run_id, today, day)
            save_log(log)
            label = f"{name} {day}" if day else name
            print(f"{label}: {log['status']}, {log['calls']} calls, {log['rows']} rows")
            if log["error"]:
                print(f"    {log['error']}")
                failed.append(label)

    if failed:
        raise RuntimeError(f"{len(failed)} load(s) failed: {', '.join(failed)}")

# COMMAND ----------

dbutils.widgets.text("today", "")            # leave empty for the real date
chosen = dbutils.widgets.get("today")

await run_landing(f"{CONFIG}/landing", today=date.fromisoformat(chosen) if chosen else None)
```

## 02\_bronze

```python
from pyspark.sql.types import ArrayType, StructType

LANDING = f"{VOLUMES}/landing"
CHECKPOINTS = f"{VOLUMES}/checkpoints/bronze"
LOG_TABLE = f"{SCHEMA}.bronze_log"
LOG_SCHEMA = """
    run_id string, source string, status string, error string,
    rows_written long, started_at timestamp, ended_at timestamp
"""
spark.sql(f"CREATE VOLUME IF NOT EXISTS {SCHEMA}.checkpoints")
spark.sql(f"CREATE TABLE IF NOT EXISTS {LOG_TABLE} ({LOG_SCHEMA})")

def read_new_files(name):
    return (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")      # understand nested objects
        .option("primitivesAsString", "true")               # but keep simple values as text
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/{name}")
        .load(f"{LANDING}/{name}"))

# COMMAND ----------

def flatten(df, source, run_id):
    # 1. Find the rows: "body.data" for wrapped responses, otherwise "body"
    path = "body"
    if source.get("records_at"):
        path = f"body.{source['records_at']}"

    # 2. A list becomes one table row per item. A single object is already one row.
    is_list = isinstance(df.select(path).schema[0].dataType, ArrayType)
    df = df.selectExpr("*", "_metadata.file_path AS _file", f"{'explode' if is_list else ''}({path}) AS item")

    # 3. Every attribute becomes a column. Nothing is chosen, renamed or cleaned.
    columns = []
    if "params" in df.columns:
        columns += [f"params.`{p}` AS `param_{p}`" for p in df.select("params.*").columns]
    is_object = isinstance(df.select("item").schema[0].dataType, StructType)
    columns += ["item.*"] if is_object else ["item AS value"]

    # 4. Our own tracking columns start with an underscore
    columns += [
        "to_timestamp(fetched_at) AS _fetched_at",
        "to_date(regexp_extract(_file, 'load_date=([0-9-]+)', 1)) AS _load_date",
        "_file AS _source_file",
        f"'{run_id}' AS _run_id",
    ]
    if "_rescued_data" in df.columns:
        columns += ["_rescued_data"]          # anything that did not fit a column
    return df.selectExpr(*columns)

# COMMAND ----------

def start_load(source, run_id):
    name = source["name"]
    query = (flatten(read_new_files(name), source, run_id)
        .writeStream
        .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
        .option("mergeSchema", "true")                      # let the table gain new columns
        .trigger(availableNow=True)
        .toTable(f"{SCHEMA}.bronze_{name}"))
    query.awaitTermination()

def load_bronze(source, run_id):
    try:
        start_load(source, run_id)
    except Exception as error:
        if "UNKNOWN_FIELD" not in str(error) and "UnknownFieldException" not in str(error):
            raise
        print(f"{source['name']}: new column found, restarting")
        start_load(source, run_id)                          # the second try knows the new column

    table = f"{SCHEMA}.bronze_{source['name']}"
    return spark.table(table).where(f"_run_id = '{run_id}'").count()

def run_bronze(folder):
    run_id = str(uuid.uuid4())
    failed = []
    for source in load_sources(folder):
        name = source["name"]
        if not source.get("enabled", True):
            print(f"{name}: skipped")
            continue
        log = {
            "run_id": run_id, "source": name, "status": "failed", "error": None,
            "rows_written": None, "started_at": datetime.now(timezone.utc), "ended_at": None,
        }
        try:
            log["rows_written"] = load_bronze(source, run_id)
            log["status"] = "success"
        except Exception as error:
            log["error"] = f"{type(error).__name__}: {error}"[:500]
            failed.append(name)
        log["ended_at"] = datetime.now(timezone.utc)
        save_log(log)
        print(f"{name}: {log['status']}, {log['rows_written']} new rows")
        if log["error"]:
            print(f"    {log['error']}")

    if failed:
        raise RuntimeError(f"{len(failed)} source(s) failed: {', '.join(failed)}")

# COMMAND ----------

run_bronze(f"{CONFIG}/landing")
```

## 03\_silver

```python
LOG_TABLE = f"{SCHEMA}.silver_log"
LOG_SCHEMA = """
    run_id string, table_name string, status string, error string,
    rows_read long, rows_rejected long, rows_loaded long,
    started_at timestamp, ended_at timestamp
"""

spark.sql(f"CREATE TABLE IF NOT EXISTS {LOG_TABLE} ({LOG_SCHEMA})")

# Which bronze runs has each silver table already used?
spark.sql(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.silver_progress
              (table_name string, bronze_run_id string)""")

# One shared home for every rejected row
spark.sql(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.silver_quarantine
              (table_name string, problems string, original_row string,
               source_file string, bronze_run_id string)""")

def new_bronze_runs(table):
    rows = spark.sql(f"""
        SELECT DISTINCT _run_id FROM {SCHEMA}.{table['source']}
        WHERE _run_id NOT IN (SELECT bronze_run_id FROM {SCHEMA}.silver_progress
                              WHERE table_name = '{table['name']}')
    """).collect()
    return [row["_run_id"] for row in rows]

# COMMAND ----------

def check_rows(df, table):
    # 1. Rename and convert. try_cast gives NULL instead of an error for a bad value.
    typed, problems = [], []
    for name, column in table["columns"].items():
        raw = ".".join(f"`{part}`" for part in column["from"].split("."))      # parameter.name works too
        converted = f"try_cast({raw} AS {column['type']})"
        typed.append(f"{converted} AS `{name}`")
        problems.append(f"CASE WHEN {raw} IS NOT NULL AND {converted} IS NULL "
                        f"THEN '{name} is not a valid {column['type']}' END")

    df = df.selectExpr(
        *typed, "_fetched_at", "_source_file", "_run_id", "_load_date",
        "to_json(struct(*)) AS _original",
        f"concat_ws('; ', {', '.join(problems)}) AS _type_problems",
    )

    # 2. Every key must be filled in, and every rule must be true.
    checks = [f"CASE WHEN `{key}` IS NULL THEN '{key} is missing' END" for key in table["keys"]]
    for rule_name, rule in table.get("rules", {}).items():
        checks.append(f"CASE WHEN NOT coalesce(({rule}), false) THEN 'failed rule: {rule_name}' END")

    return df.selectExpr("*", f"concat_ws('; ', nullif(_type_problems, ''), {', '.join(checks)}) AS _problems")

def save_rejected(checked, table, run_list):
    name = table["name"]
    spark.sql(f"""DELETE FROM {SCHEMA}.silver_quarantine
                  WHERE table_name = '{name}' AND bronze_run_id IN ({run_list})""")
    (checked.where("_problems <> ''")
        .selectExpr(f"'{name}' AS table_name", "_problems AS problems", "_original AS original_row",
                    "_source_file AS source_file", "_run_id AS bronze_run_id")
        .write.mode("append").saveAsTable(f"{SCHEMA}.silver_quarantine"))

# COMMAND ----------

def prepare_table(table):
    target = f"{SCHEMA}.silver_{table['name']}"
    columns = {name: column["type"] for name, column in table["columns"].items()}
    ddl = ", ".join(f"`{name}` {kind}" for name, kind in columns.items())
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target} ({ddl}, _fetched_at timestamp, _source_file string)")

    existing = spark.table(target).columns
    for name, kind in columns.items():
        if name not in existing:                            # a column was added to the YAML
            spark.sql(f"ALTER TABLE {target} ADD COLUMNS (`{name}` {kind})")
    return target

def merge_good_rows(checked, table):
    target = prepare_table(table)
    keys = ", ".join(f"`{key}`" for key in table["keys"])
    columns = [f"`{name}`" for name in table["columns"]] + ["_fetched_at", "_source_file"]

    newest = (checked.where("_problems = ''")
        .selectExpr("*", f"""row_number() OVER (PARTITION BY {keys}
                             ORDER BY _fetched_at DESC, _source_file DESC) AS _rank""")
        .where("_rank = 1")                                 # one row per key: the latest
        .selectExpr(*columns))
    newest.createOrReplaceTempView("new_rows")

    same_key = " AND ".join(f"t.`{key}` = s.`{key}`" for key in table["keys"])
    updates = ", ".join(f"t.{c} = s.{c}" for c in columns)
    spark.sql(f"""
        MERGE INTO {target} t USING new_rows s ON {same_key}
        WHEN MATCHED AND s._fetched_at >= t._fetched_at THEN UPDATE SET {updates}
        WHEN NOT MATCHED THEN INSERT ({', '.join(columns)})
                              VALUES ({', '.join('s.' + c for c in columns)})
    """)
    return newest.count()

# COMMAND ----------

def prepare_history_table(table):
    target = prepare_table(table)
    existing = spark.table(target).columns
    for name, kind in {"valid_from": "date", "valid_to": "date", "is_current": "boolean"}.items():
        if name not in existing:
            spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({name} {kind})")
    return target

def apply_snapshot(snapshot, target, table, day):
    keys = [f"`{key}`" for key in table["keys"]]
    columns = [f"`{name}`" for name in table["columns"]] + ["_fetched_at", "_source_file"]
    others = [f"`{name}`" for name in table["columns"] if name not in table["keys"]]
    same_key = " AND ".join(f"t.{key} = s.{key}" for key in keys)
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in others) or "false"

    # Every key we were sent, even in rejected rows: a bad row is not a missing row
    snapshot.selectExpr(*keys).createOrReplaceTempView("seen_keys")
    (snapshot.where("_problems = ''")
        .selectExpr("*", f"row_number() OVER (PARTITION BY {', '.join(keys)} ORDER BY _fetched_at DESC) AS _rank")
        .where("_rank = 1")
        .selectExpr(*columns)
        .createOrReplaceTempView("new_rows"))

    # 1. Which current rows are out of date?
    key_list = ", ".join(f"t.{key}" for key in keys)
    to_close = f"""SELECT {key_list} FROM {target} t JOIN new_rows s ON {same_key}
                   WHERE t.is_current AND ({changed})"""
    if table.get("full_snapshot", False):
        to_close += f""" UNION
                   SELECT {key_list} FROM {target} t LEFT ANTI JOIN seen_keys s ON {same_key}
                   WHERE t.is_current"""

    # 2. Close them
    spark.sql(f"""
        MERGE INTO {target} t USING ({to_close}) s ON {same_key} AND t.is_current
        WHEN MATCHED THEN UPDATE SET t.is_current = false, t.valid_to = date'{day}'
    """)

    # 3. Add a new version for every key that now has no current row
    new_versions = spark.sql(f"""
        SELECT s.*, date'{day}' AS valid_from, CAST(NULL AS date) AS valid_to, true AS is_current
        FROM new_rows s LEFT ANTI JOIN (SELECT * FROM {target} WHERE is_current) t ON {same_key}
    """)
    count = new_versions.count()
    new_versions.write.mode("append").saveAsTable(target)
    return count

def load_history(checked, table):
    target = prepare_history_table(table)
    last = spark.sql(f"""SELECT max(greatest(valid_from, coalesce(valid_to, valid_from))) AS day
                         FROM {target}""").first()["day"]

    snapshots = (checked.select("_load_date", "_source_file").distinct()
                 .orderBy("_load_date", "_source_file").collect())       # oldest first
    count = 0
    for snap in snapshots:
        day = snap["_load_date"]
        if last is not None and day < last:
            print(f"{table['name']}: snapshot {day} is older than the history, ignored")
            continue
        rows = checked.where(f"_source_file = '{snap['_source_file']}'")
        count += apply_snapshot(rows, target, table, day)
    return count

LOADERS = {"latest": merge_good_rows, "history": load_history}

# COMMAND ----------

def load_silver(table):
    runs = new_bronze_runs(table)
    if not runs:
        return 0, 0, 0

    run_list = ", ".join(f"'{run}'" for run in runs)
    bronze = spark.table(f"{SCHEMA}.{table['source']}").where(f"_run_id IN ({run_list})")
    checked = check_rows(bronze, table)

    save_rejected(checked, table, run_list)
    loaded = LOADERS[table.get("load", "latest")](checked, table)

    # Only now, when everything worked, remember that these runs are done
    done = [(table["name"], run) for run in runs]
    (spark.createDataFrame(done, "table_name string, bronze_run_id string")
        .write.mode("append").saveAsTable(f"{SCHEMA}.silver_progress"))
    return checked.count(), checked.where("_problems <> ''").count(), loaded

def run_silver(file_path):
    tables = load_tables(file_path)
    errors = validate_tables(tables)
    if errors:
        raise ValueError("Fix these first:\n" + "\n".join(errors))

    run_id = str(uuid.uuid4())
    failed = []
    for table in tables:
        log = {
            "run_id": run_id, "table_name": table["name"], "status": "failed", "error": None,
            "rows_read": None, "rows_rejected": None, "rows_loaded": None,
            "started_at": datetime.now(timezone.utc), "ended_at": None,
        }
        try:
            log["rows_read"], log["rows_rejected"], log["rows_loaded"] = load_silver(table)
            log["status"] = "success"
        except Exception as error:
            log["error"] = f"{type(error).__name__}: {error}"[:500]
            failed.append(table["name"])

        log["ended_at"] = datetime.now(timezone.utc)
        save_log(log)
        print(f"{table['name']}: {log['status']}, read {log['rows_read']}, "
              f"rejected {log['rows_rejected']}, loaded {log['rows_loaded']}")
        if log["error"]:
            print(f"    {log['error']}")

    if failed:
        raise RuntimeError(f"{len(failed)} table(s) failed: {', '.join(failed)}")

# COMMAND ----------

run_silver(f"{CONFIG}/silver.yml")
```

## 04\_gold

```python
LOG_TABLE = f"{SCHEMA}.gold_log"
LOG_SCHEMA = """
    run_id string, table_name string, status string, error string,
    rows long, started_at timestamp, ended_at timestamp
"""
spark.sql(f"CREATE TABLE IF NOT EXISTS {LOG_TABLE} ({LOG_SCHEMA})")

def build_table(table):
    target = f"{SCHEMA}.gold_{table['name']}"
    staging = f"{target}_staging"

    # 1. Build it somewhere nobody is looking
    query = table["query"].replace("{schema}", SCHEMA)
    spark.sql(f"CREATE OR REPLACE TABLE {staging} AS {query}")
    rows = spark.table(staging).count()

    # 2. Test it
    problems = [] if rows else ["the table is empty"]
    for test_name, test in table.get("tests", {}).items():
        test = test.replace("{this}", staging).replace("{schema}", SCHEMA)
        bad_rows = spark.sql(test).count()
        if bad_rows:
            problems.append(f"{test_name} found {bad_rows} bad row(s)")
    if problems:
        raise ValueError(f"not published: {'; '.join(problems)}. Look in {staging}")

    # 3. Publish it
    spark.sql(f"CREATE OR REPLACE TABLE {target} AS SELECT * FROM {staging}")
    spark.sql(f"DROP TABLE {staging}")
    return rows

def run_gold(file_path):
    tables = load_tables(file_path)
    run_id = str(uuid.uuid4())
    failed = []
    for table in tables:
        log = {
            "run_id": run_id, "table_name": table["name"], "status": "failed", "error": None,
            "rows": None, "started_at": datetime.now(timezone.utc), "ended_at": None,
        }
        try:
            log["rows"] = build_table(table)
            log["status"] = "success"
        except Exception as error:
            log["error"] = f"{type(error).__name__}: {error}"[:500]
            failed.append(table["name"])

        log["ended_at"] = datetime.now(timezone.utc)
        save_log(log)
        print(f"{table['name']}: {log['status']}, {log['rows']} rows")
        if log["error"]:
            print(f"    {log['error']}")

    if failed:
        raise RuntimeError(f"{len(failed)} table(s) failed: {', '.join(failed)}")

# COMMAND ----------

run_gold(f"{CONFIG}/gold.yml")
```

## 05\_check

```python
LOGS = {
    "landing": ("landing_log", "concat_ws(' ', source, load_date)"),
    "bronze": ("bronze_log", "source"),
    "silver": ("silver_log", "table_name"),
    "gold": ("gold_log", "table_name"),
}

def check_run(since):
    parts = [
        f"""SELECT '{layer}' AS layer, {item} AS item, status, error, started_at
            FROM {SCHEMA}.{log} WHERE started_at >= to_timestamp('{since}')"""
        for layer, (log, item) in LOGS.items()
    ]
    # If something was retried, only its latest attempt counts
    report = spark.sql(f"""
        SELECT layer, item, status, error FROM (
            SELECT *, row_number() OVER (PARTITION BY layer, item ORDER BY started_at DESC) AS latest
            FROM ({' UNION ALL '.join(parts)})
        ) WHERE latest = 1
    """)
    rows = report.collect()

    problems = [f"{r['layer']} > {r['item']}: {r['error']}" for r in rows if r["status"] == "failed"]

    ran = {r["layer"] for r in rows}
    problems += [f"{layer}: nothing was logged, so it never started properly" for layer in LOGS if layer not in ran]

    gave_up = spark.sql(f"""
        SELECT source, load_date FROM {SCHEMA}.landing_log WHERE load_date IS NOT NULL
        GROUP BY source, load_date
        HAVING count_if(status = 'success') = 0 AND count_if(status = 'failed') >= 5
    """).collect()
    problems += [f"landing > {r['source']} {r['load_date']}: gave up, needs a person" for r in gave_up]
    return report, problems

# COMMAND ----------

dbutils.widgets.text("since", "")
since = dbutils.widgets.get("since") or f"{date.today()}T00:00:00"

report, problems = check_run(since)
display(report)
if problems:
    raise RuntimeError("Problems found:\n" + "\n".join(problems))
print("All good")
```

## checks.py

```python
"""Reads and validates metadata. Plain Python, so it can be tested without Databricks."""
import re
from datetime import date
from pathlib import Path

import yaml

SETTINGS = {"name", "type", "enabled", "url", "query", "auth", "records_at", "for_each", "load_by",
            "start_date", "reload_days", "allow_empty", "empty_statuses", "max_concurrent",
            "calls_per_minute", "row_limit", "paging"}
REQUIRED = {"api": ["url"], "sql": ["query"]}
AUTH_REQUIRED = {
    "none": [],
    "basic": ["username_secret", "password_secret"],
    "api_key": ["header", "key_secret"],
    "oauth": ["token_url", "id_secret", "key_secret"],
}
PAGING_REQUIRED = {"page_number": ["page_param", "size_param", "size"], "next_link": ["link_at"]}


def load_sources(folder):
    """One file per source system. Each file has its own defaults."""
    sources = []
    for file in sorted(Path(folder).glob("*.yml")):
        config = yaml.safe_load(file.read_text())
        defaults = config.get("defaults", {})
        sources += [{**defaults, **source} for source in config["sources"]]
    return sources


def load_tables(file_path):
    return yaml.safe_load(Path(file_path).read_text())["tables"]


def check_block(block, required, what):
    kind = block.get("type")
    if kind not in required:
        return [f"unknown {what} type '{kind}'"]
    return [f"{what} setting '{s}' is missing" for s in required[kind] if s not in block]


def validate(sources):
    errors, names = [], []
    for number, source in enumerate(sources, start=1):
        label = source.get("name", f"source number {number}")
        found = [f"unknown setting '{item}'" for item in source if item not in SETTINGS]

        if not re.fullmatch(r"[a-z][a-z0-9_]*", str(source.get("name", ""))):
            found.append("'name' must be lowercase letters, numbers and underscores")
        if source.get("name") in names:
            found.append("'name' is not unique")

        found += check_block(source, REQUIRED, "source")
        found += check_block(source.get("auth", {"type": "none"}), AUTH_REQUIRED, "auth")
        if "paging" in source:
            found += check_block(source["paging"], PAGING_REQUIRED, "paging")

        if "for_each" in source and source["for_each"].get("source") not in names:
            found.append(f"parent '{source['for_each'].get('source')}' must be listed above it")

        if source.get("load_by") == "date":
            if not isinstance(source.get("start_date"), date):
                found.append("'start_date' must be a date like 2026-12-21")
            if "{date" not in source.get("url", ""):
                found.append("'url' must contain {date}")

        errors += [f"{label}: {problem}" for problem in found]
        names.append(source.get("name"))
    return errors


def validate_tables(tables):
    errors = []
    for table in tables:
        name = table.get("name", "?")
        for setting in ("name", "source", "columns", "keys"):
            if setting not in table:
                errors.append(f"{name}: '{setting}' is missing")
        if table.get("load", "latest") not in {"latest", "history"}:
            errors.append(f"{name}: unknown load '{table['load']}'")
        for key in table.get("keys", []):
            if key not in table.get("columns", {}):
                errors.append(f"{name}: key '{key}' is not one of its columns")
        for column, details in table.get("columns", {}).items():
            if set(details) != {"from", "type"}:
                errors.append(f"{name}: column '{column}' needs exactly 'from' and 'type'")
    return errors
```

## tests/test\_metadata.py

```python
from pathlib import Path

from checks import load_sources, load_tables, validate, validate_tables

CONFIG = Path(__file__).parents[1] / "config"


def test_landing_metadata_is_valid():
    assert validate(load_sources(CONFIG / "landing")) == []


def test_silver_metadata_is_valid():
    assert validate_tables(load_tables(CONFIG / "silver.yml")) == []


def test_every_silver_table_has_a_landing_source():
    landed = {f"bronze_{s['name']}" for s in load_sources(CONFIG / "landing")}
    for table in load_tables(CONFIG / "silver.yml"):
        assert table["source"] in landed, f"{table['name']} reads {table['source']}, which nothing loads"


def test_a_typo_is_caught():
    bad = [{"name": "x", "type": "api", "ulr": "https://a.test"}]
    assert validate(bad) == ["x: unknown setting 'ulr'", "x: source setting 'url' is missing"]
```

## pytest.ini

```ini
[pytest]
pythonpath = .
```

## databricks.yml

Replace everything in angle brackets, the email addresses and the group name.

```yaml
bundle:
  name: metadata_framework

include:
  - resources/*.yml

variables:
  schema:
    description: Catalog and schema for this environment
  secret_scope:
    description: Secret scope backed by this environment's Key Vault
  email:
    description: Who is told when the job fails

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://<dev-workspace>.azuredatabricks.net
    variables:
      schema: dev.ingestion
      secret_scope: ingestion-dev
      email: you@example.com

  prod:
    mode: production
    git:
      branch: main
    workspace:
      host: https://<prod-workspace>.azuredatabricks.net
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}
    run_as:
      service_principal_name: <application-id>
    permissions:
      - group_name: data-engineers
        level: CAN_VIEW
    variables:
      schema: prod.ingestion
      secret_scope: ingestion-prod
      email: data-team@example.com
```

## resources/job.yml

Notebooks here end in `.py`. If yours were created in Databricks, they may end in `.ipynb`.

```yaml
resources:
  jobs:
    metadata_framework:
      name: metadata_framework
      max_concurrent_runs: 1

      parameters:
        - {name: schema, default: "${var.schema}"}
        - {name: secret_scope, default: "${var.secret_scope}"}
        - {name: root, default: "${workspace.file_path}"}
        - {name: since, default: "{{job.start_time.iso_datetime}}"}

      schedule:
        quartz_cron_expression: "0 10 6 * * ?"      # 06:10 every day
        timezone_id: Europe/London

      email_notifications:
        on_failure: ["${var.email}"]

      tasks:
        - task_key: landing
          notebook_task: {notebook_path: ../notebooks/01_landing.py}
        - task_key: bronze
          depends_on: [{task_key: landing}]
          run_if: ALL_DONE
          notebook_task: {notebook_path: ../notebooks/02_bronze.py}
        - task_key: silver
          depends_on: [{task_key: bronze}]
          run_if: ALL_DONE
          notebook_task: {notebook_path: ../notebooks/03_silver.py}
        - task_key: gold
          depends_on: [{task_key: silver}]
          run_if: ALL_DONE
          notebook_task: {notebook_path: ../notebooks/04_gold.py}
        - task_key: check
          depends_on: [{task_key: gold}]
          run_if: ALL_DONE
          notebook_task: {notebook_path: ../notebooks/05_check.py}
```

## .github/workflows/test\_and\_deploy.yml

```yaml
name: Test and deploy
on:
  pull_request:
  push:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: {python-version: "3.12"}
      - run: pip install pyyaml pytest
      - run: pytest

  deploy:
    needs: test
    if: github.ref == 'refs/heads/main' && github.event_name == 'push'
    runs-on: ubuntu-latest
    environment: prod
    concurrency: prod
    permissions:
      id-token: write
      contents: read
    env:
      DATABRICKS_AUTH_TYPE: github-oidc
      DATABRICKS_HOST: ${{ vars.DATABRICKS_HOST }}
      DATABRICKS_CLIENT_ID: ${{ secrets.DATABRICKS_CLIENT_ID }}
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle deploy -t prod
```

## AGENTS.md

````text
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
````

## CLAUDE.md

```text
@AGENTS.md
```

## .claude/skills/add-api-source/SKILL.md

```text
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
```

## .claude/skills/fix-failed-load/SKILL.md

````text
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
````

## .claude/skills/simplify-change/SKILL.md

```text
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
```
