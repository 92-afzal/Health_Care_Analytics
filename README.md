# HL7 v2 → Analytics-Ready Database & Power BI Dashboard

This project demonstrates an end-to-end HL7 v2 analytics pipeline:
- Export HL7 v2 messages (ADT^A01, ORU^R01)
- Parse and normalize messages into PostgreSQL
- Reconcile generated vs parsed messages using MSH-10
- Apply data quality rules
- Visualize interface health, observations, and data quality in Power BI

---

## Tech Stack
- **HL7 v2** (ADT^A01, ORU^R01)
- **Python** (custom HL7 parser)
- **PostgreSQL**
- **Power BI**

---

## Architecture

![Architecture](assets/hl7_architecture.png)

## Database Tables

### Parsed Tables
- `hl7.parsed_patients`
- `hl7.parsed_encounters`
- `hl7.parsed_observations`

### Data Quality
- `hl7.dq_issues`

---

## Export HL7 Messages

```sql
COPY (
  SELECT hl7_text || E'\n'
  FROM hl7.outbound_messages
  WHERE message_type='ADT^A01'
  ORDER BY outbound_id
) TO 'C:/Program Files/PostgreSQL/17/data/adt.hl7';

COPY (
  SELECT hl7_text || E'\n'
  FROM hl7.outbound_messages
  WHERE message_type='ORU^R01'
  ORDER BY outbound_id
) TO 'C:/Program Files/PostgreSQL/17/data/oru.hl7';
```

---

## Parsing & Loading

Run the Python parser:

```bash
python src/parse_and_load_hl7.py
```

Key detail:
- **MSH-10 (Message Control ID)** is used for reconciliation.
- When splitting MSH by `|`, MSH-10 is **index 9**.

---

## Reconciliation Queries

```sql
-- ADT reconciliation
SELECT
  (SELECT COUNT(*) FROM hl7.outbound_messages WHERE message_type='ADT^A01') AS generated_adt,
  (SELECT COUNT(DISTINCT source_control_id)
   FROM hl7.parsed_encounters
   WHERE source_control_id LIKE 'ADT-%') AS parsed_adt;

-- ORU reconciliation
SELECT
  (SELECT COUNT(*) FROM hl7.outbound_messages WHERE message_type='ORU^R01') AS generated_oru,
  (SELECT COUNT(DISTINCT source_control_id)
   FROM hl7.parsed_observations) AS parsed_oru;
```

---

## Data Quality Rule Example

```sql
INSERT INTO hl7.dq_issues (
  entity_type, entity_key, rule_id, severity,
  field_name, description, observed_value
)
SELECT
  'OBSERVATION',
  observation_id::text,
  'OBS_OUTSIDE_ENCOUNTER_WINDOW',
  'warn',
  'observation_time',
  'Observation timestamp outside encounter bounds',
  observation_time::text
FROM hl7.parsed_observations
WHERE observation_time < encounter_start
   OR observation_time > encounter_end;
```

---

## Power BI Dashboards

### Page 1 – Interface Health
![Interface Health](assets/dashboard_page1.png)

### Page 2 – Observation Analytics
![Observation Analytics](assets/dashboard_page2.png)

### Page 3 – Data Quality
![Data Quality](assets/dashboard_page3.png)

---

## Key Takeaways
- HL7 v2 parsing requires careful handling of segment indexing
- Message-level reconciliation is essential in healthcare interfaces
- ORU messages generate both encounters and observations
- Data quality monitoring is as important as ingestion

---

## Author
Built as a portfolio project to demonstrate healthcare data engineering and analytics skills.
