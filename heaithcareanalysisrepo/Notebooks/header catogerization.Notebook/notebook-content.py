# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b340f2f0-fb9a-4493-9c6e-752b6a23ef55",
# META       "default_lakehouse_name": "lk_patients",
# META       "default_lakehouse_workspace_id": "c72218a8-b7b6-4a42-bc69-202ae2815b10",
# META       "known_lakehouses": [
# META         {
# META           "id": "b340f2f0-fb9a-4493-9c6e-752b6a23ef55"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "62a5dc52-cd64-4f6a-9dab-3978cf8ab24b",
# META       "known_warehouses": [
# META         {
# META           "id": "62a5dc52-cd64-4f6a-9dab-3978cf8ab24b",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import os, re
from datetime import datetime
import pandas as pd
from notebookutils import mssparkutils
from pyspark.sql.types import StructType, ArrayType
from openpyxl import load_workbook
from openpyxl.styles import PatternFill, Font, Alignment
from openpyxl.utils import get_column_letter




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Not supported

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ===================== PARAMETERS =====================
SOURCE_FOLDER   = "Files"                    # folder in the default lakehouse to scan
RECURSIVE       = True                           # include sub-folders

OUTPUT_FOLDER   = "Files/data_classification"    # where the Excel file is written
OUTPUT_FILE     = "column_classification.xlsx"
ADD_TIMESTAMP   = False                          # True -> column_classification_20261125_1205.xlsx

OUTPUT_TABLE    = "column_classification"        # Delta table name; set to None to skip

# In a health dataset (a file with at least one PHI column), PII columns such as
# name or address also count as PHI under HIPAA. Set False to keep them as PII.
UPGRADE_PII_IN_HEALTH_FILES = True

JSON_SAMPLING_RATIO = 0.1                        # share of JSON rows Spark samples to find the schema

# Manual overrides beat the automatic rules. The key is either a column name or
# "file_name::column_name". Matching ignores case.
MANUAL_OVERRIDES = {
    # "ref_code": "Confidential",
    # "employees.csv::grade": "Confidential",
}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

LOCAL_ROOT = "/lakehouse/default"
assert os.path.exists(LOCAL_ROOT), (
    "No default lakehouse is attached. Open the Lakehouse explorer on the left, "
    "add your lakehouse, then re-run."
)

def to_relative(path: str) -> str:
    """'abfss://...Lakehouse/Files/a/b.csv' or 'Files/a/b.csv' -> 'Files/a/b.csv'."""
    if path.startswith(("Files/", "Tables/")) or path in ("Files", "Tables"):
        return path
    m = re.search(r"/(Files|Tables)(/|$)", path)
    if not m:
        raise ValueError(f"Cannot map path to the lakehouse: {path}")
    return path[m.start() + 1:]

def to_local(path: str) -> str:
    """Local mount path that pandas and openpyxl can open."""
    return f"{LOCAL_ROOT}/{to_relative(path)}"

SCAN_TIME = datetime.now()
print("Default lakehouse mounted at", LOCAL_ROOT)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def T(*words):
    """Whole-token match. A trailing 's' is optional, so it also catches plurals."""
    return r"_(?:" + "|".join(words) + r")s?_"

def S(*words):
    """Substring match, for words often written without a separator (e.g. 'firstname')."""
    return "(?:" + "|".join(words) + ")"

RULES = [
    # ----------------------------- PHI -----------------------------
    ("PHI", "Patient / medical record",
        T("patient", "mrn", "medical_record", "health_record", "chart_no", "chart_number", "ehr", "emr")),
    ("PHI", "Diagnosis / condition",
        T("diagnosis", "diagnoses", "diag", "dx", "icd", "icd9", "icd10", "disease", "disorder",
          "illness", "symptom", "comorbidity", "medical_condition", "health_condition", "chief_complaint")),
    ("PHI", "Procedure / treatment / encounter",
        T("procedure", "cpt", "hcpcs", "treatment", "therapy", "surgery", "clinical", "encounter",
          "admission", "admit", "discharge", "inpatient", "outpatient", "visit_reason")),
    ("PHI", "Medication / prescription",
        T("medication", "medicine", "drug", "rx", "prescription", "prescribed", "dosage", "dose",
          "ndc", "pharmacy")),
    ("PHI", "Lab / vitals / allergy",
        T("lab", "lab_result", "test_result", "blood_type", "blood_group", "bmi", "blood_pressure",
          "heart_rate", "pulse", "glucose", "cholesterol", "vital", "vitals", "allergy", "allergies",
          "immunization", "vaccine", "vaccination")),
    ("PHI", "Health insurance",
        T("health_plan", "health_insurance", "medicaid", "medicare", "beneficiary", "subscriber_id",
          "insurance_member_id")),
    ("PHI", "Sensitive health",
        T("mental_health", "psychiatric", "genetic", "genomic", "dna", "hiv", "pregnancy",
          "pregnant", "disability")),

    # ----------------------------- PII -----------------------------
    ("PII", "Person name",
        T("first_name", "last_name", "middle_name", "full_name", "given_name", "family_name",
          "surname", "maiden_name", "fname", "lname", "nickname", "customer_name", "cust_name",
          "employee_name", "emp_name", "person_name", "contact_name", "member_name",
          "guardian_name", "father_name", "mother_name", "spouse_name", "nominee_name")
        + "|" + S("firstname", "lastname", "fullname", "surname") + "|^_name_$"),
    ("PII", "Contact details",
        T("email", "e_mail", "mail_id", "phone", "mobile", "telephone", "tel", "fax",
          "contact_number", "contact_no", "whatsapp") + "|" + S("email", "phone")),
    ("PII", "Address / location",
        r"(?<!_email)(?<!_mail)(?<!_ip)(?<!_mac)" + T("address", "addr") + "|" +
        T("street", "address_line", "zip", "zipcode", "zip_code", "postal",
          "postal_code", "postcode", "pincode", "pin_code", "latitude", "longitude", "lat",
          "lon", "lng", "gps")),
    ("PII", "Government / national ID",
        T("ssn", "social_security", "sin", "nin", "national_id", "aadhaar", "aadhar", "uidai",
          "pan", "pan_number", "pan_no", "passport", "driving_license", "driving_licence",
          "driver_license", "dl_no", "dl_number", "voter_id", "tax_id", "tin", "itin", "nric",
          "birth_certificate") + "|" + S("aadhaar", "aadhar", "passport", "ssn")),
    ("PII", "Birth date / demographics",
        T("dob", "date_of_birth", "birth_date", "birthdate", "birthday", "birth", "age", "gender",
          "sex", "marital_status", "nationality", "citizenship", "race", "ethnicity", "religion",
          "caste", "sexual_orientation")),
    ("PII", "Online / personal identifiers",
        T("ip", "ip_address", "ipv4", "ipv6", "mac_address", "device_id", "imei", "cookie_id",
          "username", "user_name", "login", "login_id", "user_id", "customer_id", "cust_id",
          "employee_id", "emp_id", "person_id", "member_id", "linkedin", "twitter", "facebook",
          "instagram")),
    ("PII", "Biometric / vehicle",
        T("fingerprint", "biometric", "face_id", "retina", "iris", "voiceprint", "signature",
          "photo", "license_plate", "vehicle_number", "vin")),

    # -------------------------- Confidential --------------------------
    ("Confidential", "Credentials / secrets",
        T("password", "passwd", "pwd", "secret", "api_key", "apikey", "access_key", "secret_key",
          "private_key", "token", "access_token", "refresh_token", "otp", "pin", "cvv", "cvc",
          "security_answer", "security_question", "connection_string", "conn_str")
        + "|" + S("password", "secret", "apikey")),
    ("Confidential", "Bank / card / payment",
        T("account_number", "account_no", "acct", "acct_no", "acc_no", "account_num", "iban",
          "swift", "bic", "ifsc", "routing", "routing_number", "sort_code", "bank", "bank_account",
          "credit_card", "debit_card", "card_number", "card_no", "cc_number", "card_expiry",
          "upi", "upi_id")),
    ("Confidential", "Compensation / HR",
        T("salary", "wage", "compensation", "bonus", "commission", "incentive", "ctc", "payroll",
          "pay_rate", "hourly_rate", "income", "net_pay", "gross_pay", "stock_option",
          "performance_rating", "appraisal", "disciplinary", "termination_reason",
          "background_check")),
    ("Confidential", "Financial performance",
        T("revenue", "profit", "margin", "cost", "cogs", "ebitda", "budget", "forecast",
          "balance", "credit_score", "credit_limit", "loan", "debt", "emi", "valuation",
          "transaction_amount")),
    ("Confidential", "Legal / proprietary",
        T("contract_value", "nda", "litigation", "trade_secret", "confidential", "internal_only",
          "proprietary")),
]

# Free-text columns can hold anything, so they get a review note (their category is unchanged).
FREE_TEXT = re.compile(T("note", "notes", "comment", "remark", "description", "desc", "free_text",
                         "narrative", "memo", "feedback", "message", "body"))

COMPILED_RULES = [(cat, name, re.compile(rx)) for cat, name, rx in RULES]
CATEGORY_RANK = {"PHI": 4, "PII": 3, "Confidential": 2, "Simple": 1}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def normalize(col) -> str:
    s = str(col).strip()
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)       # camelCase  -> camel_Case
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s)    # SSNNumber  -> SSN_Number
    s = re.sub(r"[^A-Za-z0-9]+", "_", s).strip("_").lower()
    return f"_{s}_"

_overrides = {k.lower(): v for k, v in MANUAL_OVERRIDES.items()}

def classify_column(col, file_name=""):
    """Returns (category, matched_rule, other_matches, review_note)."""
    key_file = f"{file_name}::{col}".lower()
    if key_file in _overrides or str(col).lower() in _overrides:
        return _overrides.get(key_file, _overrides.get(str(col).lower())), "Manual override", "", ""

    norm = normalize(col)
    review = "Free-text field: may contain sensitive values" if FREE_TEXT.search(norm) else ""
    hits = [(cat, name) for cat, name, rx in COMPILED_RULES if rx.search(norm)]
    if not hits:
        return "Simple", "", "", review

    category = max((c for c, _ in hits), key=CATEGORY_RANK.get)
    matched  = ", ".join(sorted({n for c, n in hits if c == category}))
    others   = ", ".join(sorted({c for c, _ in hits if c != category}, key=CATEGORY_RANK.get, reverse=True))
    return category, matched, others, review

# Quick check: change these names to try your own.
_tests = ["PatientID", "diagnosis_code", "First Name", "email_address", "DOB", "Aadhaar_No",
          "pan_number", "pin_code", "card_pin", "salary_amount", "BankAccountNumber", "api_key",
          "product_name", "page_count", "order_status", "created_date", "remarks"]
display(pd.DataFrame([(t, *classify_column(t)) for t in _tests],
                     columns=["column", "category", "matched_rule", "other_matches", "review_note"]))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def _is_hidden(name):
    return name.startswith(("_", ".")) or name.endswith(".crc")

def is_delta_folder(path):
    try:
        return any(f.name.rstrip("/") == "_delta_log" for f in mssparkutils.fs.ls(path))
    except Exception:
        return False

def list_items(path, recursive=True):
    items = []
    for f in mssparkutils.fs.ls(path):
        name = f.name.rstrip("/")
        if f.isDir:
            if to_relative(f.path).rstrip("/") == OUTPUT_FOLDER.rstrip("/"):
                continue                                   # never scan our own output
            if is_delta_folder(f.path):
                items.append({"name": name, "path": f.path, "type": "delta", "size": None})
            elif recursive:
                items.extend(list_items(f.path, recursive))
        elif not _is_hidden(name):
            ext = os.path.splitext(name)[1].lower().lstrip(".")
            items.append({"name": name, "path": f.path, "type": ext or "(none)", "size": f.size})
    return items

items = list_items(SOURCE_FOLDER, RECURSIVE)
print(f"Found {len(items)} file(s) / dataset(s) under {SOURCE_FOLDER}")
display(pd.DataFrame([{**i, "path": to_relative(i["path"])} for i in items]))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

TEXT_TYPES  = {"csv", "tsv", "txt", "psv", "dat"}
EXCEL_TYPES = {"xlsx", "xlsm", "xls"}
SPARK_TYPES = {"parquet", "json", "avro", "orc", "delta"}

def sniff_separator(local_path):
    with open(local_path, "r", encoding="utf-8-sig", errors="replace") as fh:
        first = fh.readline()
    counts = {s: first.count(s) for s in [",", "\t", "|", ";"]}
    best = max(counts, key=counts.get)
    return best if counts[best] > 0 else ","

def flatten_schema(schema, prefix=""):
    """Turns nested structs (common in JSON) into dotted names: address.city, address.zip."""
    out = []
    for f in schema.fields:
        name, dt = f"{prefix}{f.name}", f.dataType
        inner = dt.elementType if isinstance(dt, ArrayType) else dt
        if isinstance(inner, StructType):
            out.extend(flatten_schema(inner, name + "."))
        else:
            out.append((name, dt.simpleString()))
    return out

def read_header(item):
    """Returns a list of (sheet_or_section, column_name, data_type)."""
    t, path = item["type"], item["path"]

    if t in TEXT_TYPES:
        local = to_local(path)
        sep = "\t" if t == "tsv" else ("|" if t == "psv" else sniff_separator(local))
        cols = pd.read_csv(local, sep=sep, nrows=0, encoding="utf-8-sig",
                           encoding_errors="replace").columns
        return [("", c, "") for c in cols]

    if t in EXCEL_TYPES:
        sheets = pd.read_excel(to_local(path), sheet_name=None, nrows=0)
        return [(sh, c, "") for sh, df in sheets.items() for c in df.columns]

    if t in SPARK_TYPES:
        if t == "json":
            df = spark.read.option("samplingRatio", JSON_SAMPLING_RATIO).json(path)
            if df.columns == ["_corrupt_record"]:          # a single JSON array or multi-line objects
                df = spark.read.option("multiLine", True).json(path)
        else:
            df = spark.read.format(t).load(path)
        return [("", n, dt) for n, dt in flatten_schema(df.schema)]

    raise ValueError(f"Unsupported file type: .{t}")

column_rows, file_rows = [], []

for i, item in enumerate(items, 1):
    rel = to_relative(item["path"])
    print(f"[{i}/{len(items)}] {rel}")
    try:
        header = read_header(item)
        status = "OK" if header else "OK (no columns found)"
    except Exception as e:
        header, status = [], f"Error: {type(e).__name__}: {str(e)[:300]}"
        print("    ", status)

    positions = {}
    for sheet, col, dtype in header:
        positions[sheet] = pos = positions.get(sheet, 0) + 1     # position restarts on each sheet
        cat, rule, others, review = classify_column(col, item["name"])
        column_rows.append({
            "file_name": item["name"], "file_path": rel, "file_type": item["type"],
            "sheet": sheet, "column_position": pos, "column_name": str(col), "data_type": dtype,
            "category": cat, "matched_rule": rule, "other_matches": others, "review_note": review,
        })
    file_rows.append({"file_name": item["name"], "file_path": rel, "file_type": item["type"],
                      "size_bytes": item["size"], "status": status})

df_cols = pd.DataFrame(column_rows, columns=[
    "file_name", "file_path", "file_type", "sheet", "column_position", "column_name",
    "data_type", "category", "matched_rule", "other_matches", "review_note"])
print(f"\nClassified {len(df_cols)} columns from {len(items)} file(s).")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if UPGRADE_PII_IN_HEALTH_FILES and not df_cols.empty:
    health_files = set(df_cols.loc[df_cols["category"] == "PHI", "file_path"])
    mask = df_cols["file_path"].isin(health_files) & (df_cols["category"] == "PII") \
           & (df_cols["matched_rule"] != "Manual override")
    df_cols.loc[mask, "other_matches"] = df_cols.loc[mask, "other_matches"].where(
        df_cols.loc[mask, "other_matches"] == "", df_cols.loc[mask, "other_matches"] + ", ") + "PII"
    df_cols.loc[mask, "matched_rule"] = df_cols.loc[mask, "matched_rule"] + " (PII in health dataset)"
    df_cols.loc[mask, "category"] = "PHI"
    print(f"Upgraded {int(mask.sum())} PII column(s) to PHI in {len(health_files)} health file(s).")

df_cols["scanned_at"] = SCAN_TIME.strftime("%Y-%m-%d %H:%M:%S")

counts = (df_cols.pivot_table(index="file_path", columns="category", values="column_name",
                              aggfunc="count", fill_value=0)
          if not df_cols.empty else pd.DataFrame())
df_files = pd.DataFrame(file_rows)
for cat in ["PHI", "PII", "Confidential", "Simple"]:
    df_files[f"{cat.lower()}_columns"] = df_files["file_path"].map(
        counts[cat] if cat in counts else {}).fillna(0).astype(int)
df_files["total_columns"] = df_files[[f"{c.lower()}_columns" for c in CATEGORY_RANK]].sum(axis=1)

def overall(r):
    for cat in ["PHI", "PII", "Confidential", "Simple"]:
        if r[f"{cat.lower()}_columns"] > 0:
            return cat
    return "Unknown"
df_files["overall_classification"] = df_files.apply(overall, axis=1)
df_files = df_files[["file_name", "file_path", "file_type", "size_bytes", "overall_classification",
                     "total_columns", "phi_columns", "pii_columns", "confidential_columns",
                     "simple_columns", "status"]]
df_files["scanned_at"] = SCAN_TIME.strftime("%Y-%m-%d %H:%M:%S")

display(df_files)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


CATEGORY_FILLS = {"PHI": "FFC7CE", "PII": "FFE0B2", "Confidential": "FFF2CC", "Simple": "E2EFDA"}

def pretty(df):
    return df.rename(columns=lambda c: c.replace("_", " ").title()
                     .replace("Phi ", "PHI ").replace("Pii ", "PII "))

def style_sheet(ws, color_column=None):
    for c in ws[1]:
        c.font = Font(bold=True, color="FFFFFF")
        c.fill = PatternFill("solid", fgColor="1F4E78")
        c.alignment = Alignment(vertical="center", wrap_text=True)
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions
    for idx, col in enumerate(ws.columns, 1):
        width = max((len(str(c.value)) for c in col if c.value is not None), default=8)
        ws.column_dimensions[get_column_letter(idx)].width = min(max(10, width + 2), 60)
    headers = [c.value for c in ws[1]]
    if color_column in headers:
        ci = headers.index(color_column) + 1
        for (cell,) in ws.iter_rows(min_row=2, min_col=ci, max_col=ci):
            if cell.value in CATEGORY_FILLS:
                cell.fill = PatternFill("solid", fgColor=CATEGORY_FILLS[cell.value])
                cell.font = Font(bold=True)

df_rules = pd.DataFrame([(c, n, rx) for c, n, rx in RULES], columns=["category", "rule", "pattern"])

file_name = OUTPUT_FILE
if ADD_TIMESTAMP:
    stem, ext = os.path.splitext(OUTPUT_FILE)
    file_name = f"{stem}_{SCAN_TIME:%Y%m%d_%H%M}{ext}"

tmp_path = f"/tmp/{file_name}"
with pd.ExcelWriter(tmp_path, engine="openpyxl") as xw:
    pretty(df_cols).to_excel(xw, sheet_name="Column_Classification", index=False)
    pretty(df_files).to_excel(xw, sheet_name="File_Summary", index=False)
    pretty(df_rules).to_excel(xw, sheet_name="Rules", index=False)

wb = load_workbook(tmp_path)
style_sheet(wb["Column_Classification"], "Category")
style_sheet(wb["File_Summary"], "Overall Classification")
style_sheet(wb["Rules"], "Category")
wb.save(tmp_path)

# Build the file in /tmp, then copy it into OneLake (more reliable than writing to the mount directly)
mssparkutils.fs.mkdirs(OUTPUT_FOLDER)
target = f"{OUTPUT_FOLDER.rstrip('/')}/{file_name}"
if mssparkutils.fs.exists(target):
    mssparkutils.fs.rm(target)
mssparkutils.fs.cp(f"file:{tmp_path}", target)
print(f"Excel written to: {target}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
