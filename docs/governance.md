# Data Governance Standard

Scope: the mining OT lakehouse project (synthetic data). The structure follows what an industrial
data team would formalize; items marked *proposed* are policy suggestions, not measured results.

## 1. Data classification
All data is synthetic and contains no personal information. In a real deployment, telemetry would be
classified *Internal*, and maintenance and production records *Confidential*.

## 2. Roles and responsibilities
| Role | Responsibility in this project |
|---|---|
| Data Owner (operations / asset management) | Accountable for the meaning of tags, valid ranges and alarm limits; approves changes to `dq_rules.yaml` |
| Data Steward (site reliability or process engineer) | Maintains the tag catalogue and mapping; reviews rule hits and decides whether a flagged value is a real process event |
| Data Engineer | Builds and operates pipelines; keeps `data_dictionary.yaml` in sync; fixes mapping failures |
| BI Analyst | Builds reports on Gold views only; reports data issues to the steward |
| Data Scientist | Uses `dq_status = GOOD` data for model training; documents model parameters in `twin_model_params` |

## 3. Standards
- **Time:** all timestamps are UTC; site local time is derived (`hour_start_local`) for shifts and display only.
- **Units:** canonical units are fixed per quantity (degC, kPa, mm/s, A, kW, m3/h, m3/s). Conversions live in the mapping table, never in report logic.
- **Keys:** `*_key` is a surrogate integer key; `*_uid` is the readable business key (`SUD-PMP01`, `SUD-PMP01.VIBRATION`).
- **Tag naming:** every raw tag must map to exactly one standard tag. The pipeline fails if a raw tag cannot be mapped (coverage assertion), so unmapped tags can never silently disappear.
- **Layers:** Bronze keeps data as delivered (append-only); Silver standardizes and flags; Gold is modelled for analytics. Every layer can be rebuilt from the previous one.

## 4. Data quality management
- Rules R001-R005, parameters and valid ranges are documented in [dq_rules.md](dq_rules.md) and versioned in `config/dq_rules.yaml`.
- Principle: **flag, never delete**. Consumers choose their strictness: dashboards may include `SUSPECT`, model training uses `GOOD` only.
- Quality is measured per tag and day in `fact_dq_daily` (completeness and usable share).
- *Proposed* service levels: daily completeness of at least 98 percent per tag, investigated by the steward when below 95 percent; a rule that flags more than 1 percent of a tag's rows triggers a review of the rule or the sensor.
- Rule effectiveness is validated against injected ground truth (stuck-sensor detection and false alarms), see the README.

## 5. Change management
1. Changes to `assets.yaml`, `dq_rules.yaml` or `data_dictionary.yaml` go through a pull request.
2. Run `uv run python -m src.docs.generate_docs --strict`; an undocumented column fails the check.
3. Re-run the pipeline and compare row counts per layer (Bronze, Silver, SQL Server). Counts must reconcile.
4. Model changes: retrain, store parameters in `twin_model_params`, re-run the evaluation against ground truth.

## 6. Access control and secrets
- Reports connect with a read-only SQL login (`pbi_reader`) limited to the `gold` schema.
- Passwords live in `.env` (git-ignored); `.env.example` documents the variables. No credentials are committed.

## 7. Known limitations
- Synthetic data: noise and fault physics are simpler than a real plant.
- Digital twin thresholds were set once and not tuned on a held-out data set.
- Data retention and archiving are not implemented (*proposed*: keep Bronze indefinitely, rebuild Silver on demand).
