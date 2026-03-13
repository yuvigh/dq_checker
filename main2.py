# app.py
from fastapi import FastAPI, Body, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from dotenv import load_dotenv
import uvicorn, os, json, re
from typing import Dict, Any, Optional, List, Tuple

# Optional YAML support
try:
    import yaml  # pip install pyyaml (optional)
    YAML_AVAILABLE = True
except Exception:
    YAML_AVAILABLE = False

# === LLM ===
from langchain_google_genai import ChatGoogleGenerativeAI

# === Databricks SQL connector ===
# pip install databricks-sql-connector
try:
    from databricks import sql as dbsql
    DATABRICKS_AVAILABLE = True
except Exception:
    DATABRICKS_AVAILABLE = False

load_dotenv()

app = FastAPI(title="DQ Checker (Databricks) - JSON API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------------- LLM Client ----------------
llm = ChatGoogleGenerativeAI(
    model="gemini-2.5-flash",
    api_key=os.getenv("GOOGLE_API_KEY"),
    temperature=0.0,  # deterministic
)

# ---------------- Default METADATA (used only if no file provided) ----------------
DEFAULT_METADATA: Dict[str, Any] = {
    "catalog": "intelliegencedatacatalog",
    "schema": "bronze",
    "table": {
        "table_name": "snr_sales",
        "table_description": """### Overview
This table (intelliegencedatacatalog.bronze.snr_sales) appears to be a raw/staging-level sales ledger for pharmaceutical or healthcare products, recorded at market and product granularity. It contains identifiers and names for market and product, transaction timing (month-ending and week-ending dates), pricing fields (WAC_DOLLARS, AWP), volume measures (VOLUME_UNITS, PACK_UNITS, EXTENDED_UNITS), a 340B transaction indicator, and ingestion/staging metadata (STAGED_FILE_NAME, STAGED_FILE_DATE). The presence of a "bronze" schema implies these are unprocessed or lightly processed source records.

### Key Use Cases
- Market and product sales reporting: compute revenue, units sold, and trends by MARKET_ID/PRODUCT_ID and by period (week/month).
- Pricing analysis and benchmarking: compare WAC and AWP across products, markets, and time to detect price movements or anomalies.
- 340B / program-specific reporting: isolate transactions flagged by 340B_TRANSACTION_FLAG for compliance, discounting, or rebate calculations.
- Inventory and demand forecasting: use historical VOLUME_UNITS and PACK_UNITS to model demand and plan supply.
- Data lineage and ingestion validation: use STAGED_FILE_NAME and STAGED_FILE_DATE to trace source files, detect duplicated loads, and audit freshness.
- Data quality checks & reconciliation: reconcile pack vs. unit counts, validate EXTENDED_UNITS semantics, and identify missing/incorrect price or date values.

### Data Privacy/Caveats
- Commercial sensitivity: pricing and sales are likely commercially sensitive—treat data as confidential and restrict access accordingly.
- No explicit patient identifiers: column set shows no PHI/PII, but confirm that MARKET_NAME/PRODUCT_NAME values don’t implicitly contain sensitive info.
- Pricing fields are list prices: WAC/AWP are list prices and may not reflect net realized revenue after discounts, rebates, or chargebacks.
- Ambiguous columns/semantics: confirm definitions for EXTENDED_UNITS, PACK_UNITS vs. VOLUME_UNITS, and REL_ID to ensure correct aggregation and interpretation.
- Temporal granularity and alignment: month-ending and week-ending dates may overlap; define aggregation rules to avoid double-counting.
- Staging/raw data caveats: as a bronze table, expect duplicates, partial records, and inconsistent formatting—perform cleansing and standardization before analytics.
""",
        "columns": [
            {"column_name": "MARKET_ID", "data_type": "LONG", "description": "- **Summary**: A numeric identifier (market key) ... non-negative..."},
            {"column_name": "MARKET_NAME", "data_type": "STRING", "description": "- **Summary**: HUMAN readable ... max length ~100 ... not null for finalized records ..."},
            {"column_name": "PRODUCT_ID", "data_type": "LONG", "description": "- **Summary**: numeric identifier ... expected > 0 and non-null ..."},
            {"column_name": "PRODUCT_NAME", "data_type": "LONG", "description": "- **Summary**: Free-form text; NOTE: metadata lists LONG which seems inconsistent ..."},
            {"column_name": "REL_ID", "data_type": "LONG", "description": "- **Summary**: numeric ... non-negative ..."},
            {"column_name": "MONTH_ENDING_DATE", "data_type": "LONG", "description": "- **Summary:** numeric LONG date; encoding either YYYYMMDD or epoch ms; must be month end; not null ..."},
            {"column_name": "340B_TRANSACTION_FLAG", "data_type": "STRING", "description": "- **Summary**: Y/N style flag; may be NULL; blank strings invalid; normalize ..."},
            {"column_name": "WAC_DOLLARS", "data_type": "DOUBLE", "description": "- **Summary**: currency; >= 0; flag zeros; ..."},
            {"column_name": "AWP", "data_type": "DOUBLE", "description": "- **Summary**: currency; >= 0 ..."},
            {"column_name": "VOLUME_UNITS", "data_type": "DOUBLE", "description": ">= 0; integer for countables; fractions allowed for weights ..."},
            {"column_name": "PACK_UNITS", "data_type": "DOUBLE", "description": ">= 1; usually integer for EA ..."},
            {"column_name": "EXTENDED_UNITS", "data_type": "DOUBLE", "description": ">= 0; equals quantity * conversion ..."},
            {"column_name": "WEEK_ENDING_DATE", "data_type": "DATE", "description": "valid date; not future ..."},
            {"column_name": "STAGED_FILE_NAME", "data_type": "STRING", "description": "required; <= 1024; filename-like ..."},
            {"column_name": "STAGED_FILE_DATE", "data_type": "DATE", "description": "required; not future; used for lineage/freshness ..."}
        ]
    }
}

# ---------------- Rules ----------------
RULE_ORDER = [
    "not_null",
    "no_blank_strings",
    "length_validation",
    "unique_values",
    "numeric_range_validation",
    "zero_value_check",
    "no_future_dates",
    "freshness_validation",
]

RULE_TITLES = {
    "not_null": "Not NULL",
    "no_blank_strings": "No Blank Strings",
    "length_validation": "Length Validation",
    "unique_values": "Uniqueness",
    "numeric_range_validation": "Numeric Range",
    "zero_value_check": "Zero Value Check",
    "no_future_dates": "No Future Dates",
    "freshness_validation": "Freshness Check",
}

# ---------------- Metadata loading ----------------
def _load_metadata_from_file(path: str) -> Dict[str, Any]:
    if not path:
        raise ValueError("metadata_path is empty.")
    if not os.path.exists(path):
        raise FileNotFoundError(f"Metadata file not found: {path}")
    try:
        if path.lower().endswith((".yaml", ".yml")):
            if not YAML_AVAILABLE:
                raise RuntimeError("YAML metadata provided but PyYAML is not installed. Install with: pip install pyyaml")
            with open(path, "r", encoding="utf-8") as f:
                return yaml.safe_load(f) or {}
        else:
            # default: JSON
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
    except Exception as e:
        raise RuntimeError(f"Failed to parse metadata file '{path}': {e}")

def _validate_metadata(meta: Dict[str, Any]) -> None:
    """Minimal shape validation."""
    if not isinstance(meta, dict):
        raise ValueError("Metadata must be a JSON/YAML object.")
    for key in ["catalog", "schema", "table"]:
        if key not in meta:
            raise ValueError(f"Metadata missing required key: '{key}'")
    table = meta["table"]
    if not isinstance(table, dict) or "table_name" not in table or "columns" not in table:
        raise ValueError("Metadata.table must include 'table_name' and 'columns' array.")
    if not isinstance(table["columns"], list):
        raise ValueError("Metadata.table.columns must be a list.")

def _get_metadata(metadata_path: Optional[str]) -> Dict[str, Any]:
    path = metadata_path or os.getenv("METADATA_PATH")
    if path:
        meta = _load_metadata_from_file(path)
        _validate_metadata(meta)
        return meta
    # fallback to DEFAULT_METADATA if no path provided
    _validate_metadata(DEFAULT_METADATA)
    return DEFAULT_METADATA

# ---------------- Static fallback suggester ----------------
def _static_suggest(dtype: str) -> List[str]:
    dtype = (dtype or "").upper()
    rules = ["not_null", "unique_values"]
    if dtype == "STRING":
        rules += ["no_blank_strings", "length_validation"]
    if dtype in {"LONG", "DOUBLE", "INTEGER"}:
        rules += ["numeric_range_validation", "zero_value_check"]
    if dtype in {"TIMESTAMP", "DATE"}:
        rules += ["no_future_dates", "freshness_validation"]
    return rules

def _build_suggestions_static(columns: List[Dict[str, Any]]) -> Tuple[Dict[str, List[str]], Dict[str, str]]:
    suggested_by_rule = {r: [] for r in RULE_ORDER}
    dtype_by_col = {}
    for col in columns:
        name = col["column_name"]
        dtype = col.get("data_type", "")
        dtype_by_col[name] = dtype
        for r in _static_suggest(dtype):
            suggested_by_rule.setdefault(r, []).append(name)
    suggested_by_rule = {r: v for r, v in suggested_by_rule.items() if v}
    return suggested_by_rule, dtype_by_col

# ---------------- LLM-driven suggester ----------------
_LLM_RULES_DEF = """
Allowed DQ rules (use only these exact keys):
- not_null: Column should not be NULL when business rules say "required", "must", or equivalent.
- no_blank_strings: For STRING-like text, disallow empty/blank or whitespace-only values.
- length_validation: For STRING-like text with explicit length hints, enforce reasonable maximum length.
- unique_values: Use only when the description implies column-level uniqueness; do NOT assume for generic foreign keys.
- numeric_range_validation: For numeric fields with explicit constraints (e.g., >= 0, > 0, integer-only).
- zero_value_check: For numeric fields where 0 is suspicious/invalid per description.
- no_future_dates: For date/time semantics where future dates should not occur.
- freshness_validation: For lineage/reporting dates where recency is expected.
"""

def _safe_json_from_text(text: str) -> Optional[Dict[str, Any]]:
    if not text:
        return None
    try:
        return json.loads(text)
    except Exception:
        pass
    m = re.search(r"\{[\s\S]*\}", text)
    if m:
        try:
            return json.loads(m.group(0))
        except Exception:
            return None
    return None

def _sanitize_llm_mapping(raw: Dict[str, Any], valid_rules: List[str], valid_cols: List[str]) -> Dict[str, List[str]]:
    out: Dict[str, List[str]] = {}
    rule_set = set(valid_rules)
    col_set = set(valid_cols)
    mapping: Dict[str, Any] = raw.get("rule_to_columns", raw if isinstance(raw, dict) else {})
    if not isinstance(mapping, dict):
        return {}
    for r, cols in mapping.items():
        if r in rule_set and isinstance(cols, list):
            filtered = sorted({c for c in cols if c in col_set})
            if filtered:
                out[r] = filtered
    return out

def build_suggestions_llm(metadata: Dict[str, Any]) -> Tuple[Dict[str, List[str]], Dict[str, str]]:
    table_meta = {
        "catalog": metadata["catalog"],
        "schema": metadata["schema"],
        "table_name": metadata["table"]["table_name"],
        "table_description": metadata["table"].get("table_description", ""),
        "columns": [
            {
                "column_name": c["column_name"],
                "data_type": c.get("data_type", ""),
                "description": c.get("description", "")
            }
            for c in metadata["table"]["columns"]
        ]
    }
    valid_rules = RULE_ORDER[:]
    valid_cols = [c["column_name"] for c in metadata["table"]["columns"]]

    system_instructions = (
        "You are a precise data-quality rule suggester. "
        "Only use the provided columns and descriptions. "
        "Never invent column names or rules. "
        "Return ONLY strict JSON with the mapping from rule to array of column names."
    )
    json_contract = {
        "type": "object",
        "required": ["rule_to_columns"],
        "properties": {
            "rule_to_columns": {
                "type": "object",
                "additionalProperties": {
                    "type": "array",
                    "items": {"type": "string"}
                }
            }
        },
        "additionalProperties": False
    }

    prompt = f"""
{system_instructions}

{_LLM_RULES_DEF}

Constraints:
- Use ONLY these rule keys exactly: {valid_rules}
- Use ONLY these column names exactly: {valid_cols}
- Base suggestions strictly on column descriptions and business rules. If a rule is not clearly applicable, omit it.
- Return ONLY JSON. No markdown, no commentary.

Output JSON schema (example shape):
{json.dumps(json_contract, indent=2)}

INPUT METADATA:
{json.dumps(table_meta, indent=2)}
"""
    try:
        response = llm.invoke(prompt)
        content = getattr(response, "content", str(response))
        raw_json = _safe_json_from_text(content)
        suggestions = _sanitize_llm_mapping(raw_json or {}, valid_rules, valid_cols)
    except Exception:
        suggestions = {}

    if not suggestions:
        suggestions, dtype_map = _build_suggestions_static(metadata["table"]["columns"])
        return suggestions, dtype_map

    dtype_map = {c["column_name"]: c.get("data_type", "") for c in metadata["table"]["columns"]}
    return suggestions, dtype_map

# ---------------- Databricks connection helpers ----------------
def get_db_connection_error() -> Optional[str]:
    if not DATABRICKS_AVAILABLE:
        return "databricks-sql-connector is not installed. Install with: pip install databricks-sql-connector"
    if not os.getenv("DATABRICKS_SERVER_HOSTNAME") or not os.getenv("DATABRICKS_HTTP_PATH") or not os.getenv("DATABRICKS_ACCESS_TOKEN"):
        return "Missing Databricks env vars (DATABRICKS_SERVER_HOSTNAME, DATABRICKS_HTTP_PATH, DATABRICKS_ACCESS_TOKEN)."
    return None

def run_count_query(count_sql: str) -> Tuple[Optional[int], Optional[str]]:
    """
    Executes a COUNT(*) query against Databricks.
    Returns (count, error_message).
    """
    err = get_db_connection_error()
    if err:
        return None, err
    try:
        conn = dbsql.connect(
            server_hostname=os.getenv("DATABRICKS_SERVER_HOSTNAME"),
            http_path=os.getenv("DATABRICKS_HTTP_PATH"),
            access_token=os.getenv("DATABRICKS_ACCESS_TOKEN"),
        )
        with conn:
            with conn.cursor() as cur:
                cur.execute(count_sql)
                row = cur.fetchone()
                if row is None:
                    return 0, None
                # databricks-sql returns tuples
                return int(row[0]) if row[0] is not None else 0, None
    except Exception as e:
        return None, f"Execution error: {e}"

# ---------------- DQ SQL Builders ----------------
def q_ident(name: str) -> str:
    # Quote identifiers safely: `catalog`.`schema`.`table` and `col`
    # Databricks SQL uses backticks for identifiers.
    if name is None:
        return ""
    return f"`{name}`".replace(".", "`.`")

def full_table_name(metadata: Dict[str, Any]) -> str:
    return f"{q_ident(metadata['catalog'])}.{q_ident(metadata['schema'])}.{q_ident(metadata['table']['table_name'])}"

# Column-level constraints derived from descriptions
def constraints():
    return {
        "MARKET_NAME_MAX_LEN": int(os.getenv("MARKET_NAME_MAX_LEN", "100")),
        "STAGED_FILE_NAME_MAX_LEN": int(os.getenv("STAGED_FILE_NAME_MAX_LEN", "1024")),
        "FRESHNESS_DAYS": int(os.getenv("FRESHNESS_DAYS", "7")),
        "MONTH_END_ENCODING": os.getenv("MONTH_END_ENCODING", "yyyyMMdd"),  # or "epoch_ms"
    }

def make_count_sql(metadata: Dict[str, Any], rule: str, column: str, dtype: str) -> Optional[str]:
    """
    Returns a COUNT(*) SQL that counts violating rows for (rule, column).
    If rule/column combination lacks a defined check, returns None.
    """
    t = full_table_name(metadata)
    C = constraints()
    col = f"`{column}`"

    # Helper: ISNAN only for floating types; we can guard on dtype
    def isnan_expr():
        return f" OR ISNAN({col})" if (dtype or "").upper() == "DOUBLE" else ""

    if rule == "not_null":
        return f"SELECT COUNT(*) FROM {t} WHERE {col} IS NULL"

    if rule == "no_blank_strings":
        if (dtype or "").upper() != "STRING":
            # not applicable
            return None
        return f"SELECT COUNT(*) FROM {t} WHERE {col} IS NOT NULL AND TRIM({col}) = ''"

    if rule == "length_validation":
        # Supported for columns with explicit limits: MARKET_NAME, STAGED_FILE_NAME
        if column == "MARKET_NAME":
            return f"SELECT COUNT(*) FROM {t} WHERE LENGTH({col}) > {C['MARKET_NAME_MAX_LEN']}"
        if column == "STAGED_FILE_NAME":
            return f"SELECT COUNT(*) FROM {t} WHERE LENGTH({col}) > {C['STAGED_FILE_NAME_MAX_LEN']}"
        # Otherwise, no explicit limit provided
        return None

    if rule == "unique_values":
        # Count duplicate groups (distinct values with count > 1); ignore NULLs
        return (
            f"SELECT COALESCE(SUM(1),0) FROM ("
            f"  SELECT {col}, COUNT(*) AS cnt FROM {t} WHERE {col} IS NOT NULL GROUP BY {col} HAVING COUNT(*) > 1"
            f") d"
        )

    if rule == "numeric_range_validation":
        # Column-specific bounds inferred from your descriptions:
        # MARKET_ID >= 0
        if column == "MARKET_ID":
            return f"SELECT COUNT(*) FROM {t} WHERE {col} < 0"
        # PRODUCT_ID > 0 (and non-null implied by not_null rule separately)
        if column == "PRODUCT_ID":
            return f"SELECT COUNT(*) FROM {t} WHERE {col} IS NULL OR {col} <= 0"
        # REL_ID >= 0
        if column == "REL_ID":
            return f"SELECT COUNT(*) FROM {t} WHERE {col} < 0"
        # WAC_DOLLARS >= 0
        if column == "WAC_DOLLARS":
            return f"SELECT COUNT(*) FROM {t} WHERE {col} < 0{isnan_expr()}"
        # AWP >= 0
        if column == "AWP":
            return f"SELECT COUNT(*) FROM {t} WHERE {col} < 0{isnan_expr()}"
        # VOLUME_UNITS >= 0
        if column == "VOLUME_UNITS":
            return f"SELECT COUNT(*) FROM {t} WHERE {col} < 0{isnan_expr()}"
        # PACK_UNITS >= 1
        if column == "PACK_UNITS":
            return f"SELECT COUNT(*) FROM {t} WHERE {col} < 1{isnan_expr()}"
        # EXTENDED_UNITS >= 0
        if column == "EXTENDED_UNITS":
            return f"SELECT COUNT(*) FROM {t} WHERE {col} < 0{isnan_expr()}"
        # No generic bound for others
        return None

    if rule == "zero_value_check":
        # Only where zeros are suspicious/invalid
        if column in {"WAC_DOLLARS", "PACK_UNITS"}:
            return f"SELECT COUNT(*) FROM {t} WHERE {col} = 0"
        # For others, not clearly defined as suspicious in metadata
        return None

    if rule == "no_future_dates":
        # Date columns
        if (dtype or "").upper() == "DATE":
            return f"SELECT COUNT(*) FROM {t} WHERE {col} > CURRENT_DATE()"
        # MONTH_ENDING_DATE stored as LONG -> parse then test
        if column == "MONTH_ENDING_DATE":
            if C["MONTH_END_ENCODING"] == "epoch_ms":
                parsed = f"TO_DATE(TO_TIMESTAMP({col} / 1000))"
            else:
                parsed = f"TO_DATE(CAST({col} AS STRING), 'yyyyMMdd')"
            return f"SELECT COUNT(*) FROM {t} WHERE {parsed} IS NULL OR {parsed} > CURRENT_DATE()"
        return None

    if rule == "freshness_validation":
        # STAGED_FILE_DATE recency
        if column == "STAGED_FILE_DATE":
            return f"SELECT COUNT(*) FROM {t} WHERE {col} < DATEADD(day, -{C['FRESHNESS_DAYS']}, CURRENT_DATE())"
        return None

    # Unknown rule
    return None

# ---------------- Utilities ----------------
def full_table_target_str(metadata: Dict[str, Any]) -> str:
    return f"{metadata['catalog']}.{metadata['schema']}.{metadata['table']['table_name']}"

def _parse_selections_from_payload(payload: Dict[str, Any]) -> List[Tuple[str, str]]:
    """
    Supports three JSON shapes:
    1) {"selections": [{"rule": "...", "column": "..."}]}
    2) {"selected_keys": ["sel__rule__column", ...]}
    3) {"sel__rule__column": true, ...}
    """
    selections: List[Tuple[str, str]] = []

    if not payload:
        return selections

    # Shape 1
    if isinstance(payload.get("selections"), list):
        for item in payload["selections"]:
            rule = (item or {}).get("rule")
            col = (item or {}).get("column")
            if rule and col:
                selections.append((rule, col))

    # Shape 2
    if isinstance(payload.get("selected_keys"), list):
        for key in payload["selected_keys"]:
            if isinstance(key, str) and key.startswith("sel__"):
                _, rule, col = key.split("__", 2)
                selections.append((rule, col))

    # Shape 3 (form-like dict)
    for k, v in payload.items():
        if isinstance(k, str) and k.startswith("sel__") and v:
            _, rule, col = k.split("__", 2)
            selections.append((rule, col))

    # Deduplicate preserving order
    seen = set()
    uniq: List[Tuple[str, str]] = []
    for rc in selections:
        if rc not in seen:
            seen.add(rc)
            uniq.append(rc)
    return uniq

# ---------------- Routes (JSON only) ----------------
@app.get("/")
def home(metadata_path: Optional[str] = Query(default=None, description="Path to metadata JSON/YAML file")):
    """
    Returns LLM-suggested columns per rule as JSON using metadata loaded from the provided file path.
    If metadata_path is not provided, uses METADATA_PATH env var, else falls back to internal default metadata.
    """
    try:
        metadata = _get_metadata(metadata_path)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

    suggestions, dtypes = build_suggestions_llm(metadata)
    return {
        "target": full_table_target_str(metadata),
        "note": "LLM-suggested columns per rule (grounded in column descriptions).",
        "rules_order": RULE_ORDER,
        "rule_titles": RULE_TITLES,
        "suggested_columns_by_rule": suggestions,
        "dtypes_by_column": dtypes,
        "metadata_source": metadata_path or os.getenv("METADATA_PATH", "DEFAULT_METADATA"),
    }

@app.post("/run")
async def run(payload: Dict[str, Any] = Body(..., description="Payload with metadata_path and selections")):
    """
    Accepts:
    {
      "metadata_path": "/path/to/meta.json",
      "selections": [{"rule":"...", "column":"..."}]
      // or "selected_keys": ["sel__rule__column", ...]
      // or form-like {"sel__rule__column": true, ...}
    }
    """
    metadata_path = payload.get("metadata_path")
    try:
        metadata = _get_metadata(metadata_path)
    except Exception as e:
        return {
            "error": str(e),
            "hint": "Provide a valid metadata_path or set METADATA_PATH env var to a JSON/YAML file."
        }

    # Collect selected (rule, column) tuples from JSON payload
    selections: List[Tuple[str, str]] = _parse_selections_from_payload(payload)

    # Nothing selected -> JSON message
    if not selections:
        return {
            "target": full_table_target_str(metadata),
            "selections": [],
            "failures_by_column": {},
            "errors": [],
            "summary": {
                "total_checks_requested": 0,
                "total_checks_evaluated": 0,
                "total_columns_with_failures": 0,
                "all_passed": True
            },
            "message": "No checks were selected."
        }

    # Build a dtype map for quick lookup
    columns = metadata["table"]["columns"]
    dtype_map: Dict[str, str] = {c["column_name"]: c.get("data_type", "") for c in columns}

    # Aggregate failures by column: { col: [ {rule, title, violations, sql}, ... ] }
    failures_by_col: Dict[str, List[Dict[str, Any]]] = {}
    errors_list: List[Dict[str, Any]] = []

    for rule, col in selections:
        dtype = dtype_map.get(col, "")
        count_sql = make_count_sql(metadata, rule, col, dtype)

        # Skip if no SQL implementation for this (rule, column)
        if not count_sql:
            continue

        violations, err = run_count_query(count_sql)
        if err is not None or violations is None:
            errors_list.append({
                "column": col,
                "rule": rule,
                "error": err or "Unknown error"
            })
            continue

        # Keep only failures
        if violations > 0:
            failures_by_col.setdefault(col, []).append({
                "rule": rule,
                "title": RULE_TITLES.get(rule, rule),
                "violations": int(violations),
                "sql": count_sql
            })

    # Prepare summary
    evaluated = sum(
        1 for r, c in selections
        if make_count_sql(metadata, r, c, dtype_map.get(c, "")) is not None
    )
    all_passed = (evaluated > 0) and (len(failures_by_col) == 0) and (len(errors_list) == 0)

    response = {
        "target": full_table_target_str(metadata),
        "selections": [{"rule": r, "column": c} for r, c in selections],
        "failures_by_column": failures_by_col,
        "errors": errors_list,
        "summary": {
            "total_checks_requested": len(selections),
            "total_checks_evaluated": evaluated,
            "total_columns_with_failures": len(failures_by_col),
            "all_passed": all_passed
        },
        "metadata_source": metadata_path or os.getenv("METADATA_PATH", "DEFAULT_METADATA"),
    }

    if all_passed:
        response["message"] = "All selected checks passed — no violations found."

    return response

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)