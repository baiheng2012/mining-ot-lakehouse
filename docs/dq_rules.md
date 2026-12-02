# Data Quality Rules

Generated from `config/dq_rules.yaml`. Principle: **flag, never delete**; every row is kept with the reason it is not usable.

## Row-level rules

| ID | Rule | Condition | Action |
|---|---|---|---|
| R001 | Bad quality | Source quality is Bad, the value is NULL/NaN, or equals a sentinel value (-9999). | Value set to NULL, status BAD. |
| R002 | Out of physical range | Standardized value is outside the valid range of the tag (valid_ranges). | Status BAD, value_clean NULL. |
| R003 | Isolated spike | Value deviates from the mean of its two neighbours by more than the relative deviation and the neighbours agree with each other (a step change is not a spike). | Status BAD, value_clean NULL. |
| R004 | Stuck sensor | A non-zero value stays identical for at least the configured duration. | Whole run flagged, status BAD. |
| R005 | Questionable quality | Source quality flag is Questionable. | Status SUSPECT, value kept. |

## Other processing steps

| Step | Behaviour |
|---|---|
| Unmapped tags | Rows whose raw tag has no mapping are moved to a quarantine table. |
| De-duplication | One row per tag and event time; the first arrival wins. |
| Late arrivals | Rows arriving later than the threshold are flagged is_late_arrival; no data is dropped. |

## Parameters

| Parameter | Value |
|---|---|
| Sentinel values | [-9999.0] |
| Late arrival threshold | 60 s |
| Spike: relative deviation | 0.5 |
| Spike: neighbour agreement ratio | 0.3 |
| Stuck: minimum duration | 30 min |
| Stuck: ignore zero | True |

## Valid ranges (canonical units)

| Equipment type | Tag | Min | Max |
|---|---|---|---|
| PUMP | MOTOR_CURRENT | 0 | 110 |
| PUMP | DISCHARGE_PRESSURE | 0 | 700 |
| PUMP | FLOW | 0 | 300 |
| PUMP | VIBRATION | 0 | 15 |
| PUMP | BEARING_TEMP | 0 | 120 |
| FAN | MOTOR_CURRENT | 0 | 170 |
| FAN | AIRFLOW | 0 | 220 |
| FAN | VIBRATION | 0 | 15 |
| FAN | BEARING_TEMP | 0 | 120 |
| CRUSHER | MOTOR_POWER | 0 | 1100 |
| CRUSHER | VIBRATION | 0 | 20 |
| CRUSHER | BEARING_TEMP | 0 | 140 |
| CRUSHER | OIL_PRESSURE | 0 | 350 |
