from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Iterator, Optional, List, Tuple

import psycopg2


# -----------------------------
# 1) CONFIG
# -----------------------------

# Postgres connection string (edit password if needed)
DB = "dbname=hl7_analytics user=postgres password=**** host=localhost port=5432"

# HL7 batch files you exported
ADT_PATH = Path(r"D:\HL7_analysis\LH7_db_project\data\outbound\adt.hl7")
ORU_PATH = Path(r"D:\HL7_analysis\LH7_db_project\data\outbound\oru.hl7")


# -----------------------------
# 2) HL7 MESSAGE READER
# -----------------------------

def iter_messages(path: Path) -> Iterator[str]:
    """
    Yield raw HL7 messages from a batch file.

    Your file format is special:
    - Inside the text, segments are separated by the literal characters "\\r"
      (backslash + r), not real carriage returns.
    - Messages can be separated by newlines, but we shouldn't rely on that.

    So we:
    1) Read the whole file as text
    2) Split by occurrences of "MSH|" (HL7 message header)
    3) Yield each chunk as one message
    """
    text = path.read_text(encoding="utf-8", errors="replace")

    # Remove BOM if present (rare, but can break MSH detection)
    text = text.replace("\ufeff", "")

    # Split by MSH| occurrences while keeping MSH| on each message
    parts = text.split("MSH|")

    # The first part is whatever comes before the first MSH| (usually empty)
    for i in range(1, len(parts)):
        msg = "MSH|" + parts[i]

        # Strip only outer whitespace/newlines
        msg = msg.strip()

        if msg:
            yield msg


# -----------------------------
# 3) PARSING HELPERS
# -----------------------------

def ts_parse(s: str) -> Optional[datetime]:
    """
    Parse HL7 timestamps:
      YYYYMMDD
      YYYYMMDDHHMMSS
    """
    s = (s or "").strip()
    if not s:
        return None

    for fmt in ("%Y%m%d%H%M%S", "%Y%m%d"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            pass
    return None


def date_parse(s: str):
    """Return a date (YYYYMMDD) from HL7 string, or None."""
    dt = ts_parse(s)
    return dt.date() if dt else None


def get_field(fields: List[str], idx: int) -> str:
    """Safe list access for HL7 fields."""
    return fields[idx] if idx < len(fields) else ""


def comp(field: str, idx: int) -> str:
    """Get component idx from a composite field split by ^."""
    parts = (field or "").split("^")
    return parts[idx] if idx < len(parts) else ""


# -----------------------------
# 4) PARSE ONE MESSAGE INTO SEGMENTS
# -----------------------------

def parse_message(raw: str) -> dict:
    """
    Convert one raw HL7 message into segment field arrays.

    Your messages contain literal '\\r' separators, so we convert:
      '\\r'  -> real '\r'
    Then we split segments on '\r' (and also handle '\n' just in case).
    """
    # Remove BOM if it sneaks in
    raw = raw.replace("\ufeff", "")

    # Convert literal backslash-r sequences into real carriage returns
    raw = raw.replace("\\r", "\r")

    # Normalize any newline-based separators to carriage returns too
    raw = raw.replace("\r\n", "\r").replace("\n", "\r")

    segments = [s for s in raw.split("\r") if s.strip()]

    out = {"MSH": None, "PID": None, "PV1": None, "ORC": [], "OBX": []}

    for seg in segments:
        fields = seg.split("|")
        if not fields:
            continue

        seg_id = fields[0].strip()

        if seg_id == "MSH":
            out["MSH"] = fields
        elif seg_id == "PID":
            out["PID"] = fields
        elif seg_id == "PV1":
            out["PV1"] = fields
        elif seg_id == "ORC":
            out["ORC"].append(fields)
        elif seg_id == "OBX":
            out["OBX"].append(fields)

    return out


# -----------------------------
# 5) MAP SEGMENTS -> DB ROWS
# -----------------------------

def map_patient(pid: List[str], control_id: str) -> Tuple:
    """
    Insert into hl7.parsed_patients:
      (mrn, assigning_authority, last_name, first_name, birth_date, sex, source_control_id)
    """
    pid3 = get_field(pid, 3)         # PID-3
    mrn = comp(pid3, 0)              # PID-3.1
    assigning = comp(pid3, 3)        # PID-3.4

    name = get_field(pid, 5)         # PID-5
    last = comp(name, 0)             # PID-5.1
    first = comp(name, 1)            # PID-5.2

    dob = date_parse(get_field(pid, 7))  # PID-7
    sex = get_field(pid, 8)              # PID-8

    return (mrn, assigning, last, first, dob, sex, control_id)


def map_encounter(pv1: List[str], pid: List[str], control_id: str) -> Tuple:
    """
    Insert into hl7.parsed_encounters:
      (visit_number, patient_mrn, patient_assigning_authority,
       patient_class, facility, admit_time, discharge_time, source_control_id)
    """
    pid3 = get_field(pid, 3)
    mrn = comp(pid3, 0)
    assigning = comp(pid3, 3)

    patient_class = get_field(pv1, 2)      # PV1-2
    facility = get_field(pv1, 3)           # PV1-3
    visit_number = get_field(pv1, 19)      # PV1-19
    admit = ts_parse(get_field(pv1, 44))   # PV1-44
    discharge = ts_parse(get_field(pv1, 45))  # PV1-45

    return (visit_number, mrn, assigning, patient_class, facility, admit, discharge, control_id)


def map_obx_rows(obx_list: List[List[str]], pv1: List[str], pid: List[str], control_id: str) -> List[Tuple]:
    """
    Insert into hl7.parsed_observations:
      (visit_number, patient_mrn, patient_assigning_authority, observation_time,
       value_type, code, description, code_system,
       value_text, value_numeric, units, result_status, source_control_id)
    """
    pid3 = get_field(pid, 3)
    mrn = comp(pid3, 0)
    assigning = comp(pid3, 3)
    visit_number = get_field(pv1, 19)

    rows: List[Tuple] = []

    for obx in obx_list:
        value_type = get_field(obx, 2)      # OBX-2

        obx3 = get_field(obx, 3)            # OBX-3
        code = comp(obx3, 0)
        desc = comp(obx3, 1)
        system = comp(obx3, 2)

        value_text = get_field(obx, 5)      # OBX-5
        units = get_field(obx, 6)           # OBX-6
        result_status = get_field(obx, 11)  # OBX-11
        obs_time = ts_parse(get_field(obx, 14))  # OBX-14

        value_numeric = None
        if value_type == "NM":
            try:
                value_numeric = float(value_text)
            except Exception:
                value_numeric = None

        rows.append(
            (visit_number, mrn, assigning, obs_time,
             value_type, code, desc, system,
             value_text, value_numeric, units, result_status, control_id)
        )

    return rows


# -----------------------------
# 6) DB WRITE (BATCHED)
# -----------------------------

def _flush(cur, patient_rows, encounter_rows, obs_rows) -> None:
    """Bulk-insert one batch into Postgres."""
    if patient_rows:
        cur.executemany(
            """
            INSERT INTO hl7.parsed_patients
              (mrn, assigning_authority, last_name, first_name, birth_date, sex, source_control_id)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (source_control_id, mrn, assigning_authority) DO NOTHING
            """,
            patient_rows
        )

    if encounter_rows:
        cur.executemany(
            """
            INSERT INTO hl7.parsed_encounters
              (visit_number, patient_mrn, patient_assigning_authority,
               patient_class, facility, admit_time, discharge_time, source_control_id)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (source_control_id, visit_number) DO NOTHING
            """,
            encounter_rows
        )

    if obs_rows:
        cur.executemany(
            """
            INSERT INTO hl7.parsed_observations
              (visit_number, patient_mrn, patient_assigning_authority, observation_time,
               value_type, code, description, code_system,
               value_text, value_numeric, units, result_status, source_control_id)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            obs_rows
        )


def load_file(path: Path, kind: str) -> None:
    """
    Read + parse + insert a batch file.

    kind="ADT": insert patients + encounters
    kind="ORU": insert patients + encounters + observations
    """
    conn = psycopg2.connect(DB)
    conn.autocommit = False
    cur = conn.cursor()

    patient_rows = []
    encounter_rows = []
    obs_rows = []

    parsed = 0
    skipped = 0
    total_obx = 0

    # Commit sizes
    commit_every = 1000 if kind == "ADT" else 200

    print(f"[{kind}] Reading: {path}")
    print(f"[{kind}] Size bytes: {path.stat().st_size}")

    for raw_msg in iter_messages(path):
        msg = parse_message(raw_msg)

        msh, pid, pv1 = msg["MSH"], msg["PID"], msg["PV1"]
        if not (msh and pid and pv1):
            skipped += 1
            continue

        control_id = get_field(msh, 9)  # MSH-10
        if parsed == 0:
            print(f"[{kind}] First control_id: {control_id}")

        patient_rows.append(map_patient(pid, control_id))
        encounter_rows.append(map_encounter(pv1, pid, control_id))

        if kind == "ORU":
            obx_rows = map_obx_rows(msg["OBX"], pv1, pid, control_id)
            obs_rows.extend(obx_rows)
            total_obx += len(obx_rows)

        parsed += 1

        if parsed % commit_every == 0:
            _flush(cur, patient_rows, encounter_rows, obs_rows)
            conn.commit()
            patient_rows.clear()
            encounter_rows.clear()
            obs_rows.clear()
            print(f"[{kind}] committed {parsed} messages...")

    # Final flush
    if patient_rows or encounter_rows or obs_rows:
        _flush(cur, patient_rows, encounter_rows, obs_rows)
        conn.commit()

    cur.close()
    conn.close()

    print(f"[{kind}] DONE. parsed={parsed}, skipped={skipped}, obx_rows={total_obx}")


# -----------------------------
# 7) MAIN
# -----------------------------

if __name__ == "__main__":
    print("Loading ADT...")
    load_file(ADT_PATH, "ADT")

    print("\nLoading ORU...")
    load_file(ORU_PATH, "ORU")

    print("\nAll done.")
