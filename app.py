# from fastapi import FastAPI, Request
# from fastapi.responses import HTMLResponse
# from fastapi.middleware.cors import CORSMiddleware
# from sqlalchemy import create_engine, text
# from dotenv import load_dotenv
# import uvicorn, os
# from typing import Optional

# load_dotenv()

# app = FastAPI(title="DQ Checker (Databricks)")
# app.add_middleware(
#     CORSMiddleware,
#     allow_origins=["*"],
#     allow_credentials=True,
#     allow_methods=["*"],
#     allow_headers=["*"],
# )

# # ---------------- PRELOADED METADATA ----------------
# CATALOG = "intelliegencedatacatalog"
# SCHEMA = "silver_pharma_sales"
# TABLE = "data_profile"

# COLUMNS = [
#     {"column_name": "catalog_name", "data_type": "STRING"},
#     {"column_name": "schema_name", "data_type": "STRING"},
#     {"column_name": "table_name", "data_type": "STRING"},
#     {"column_name": "column_name", "data_type": "STRING"},
#     {"column_name": "data_type", "data_type": "STRING"},
#     {"column_name": "row_count", "data_type": "LONG"},
#     {"column_name": "non_null_count", "data_type": "LONG"},
#     {"column_name": "distinct_count", "data_type": "LONG"},
#     {"column_name": "uniqueness_ratio", "data_type": "DOUBLE"},
#     {"column_name": "null_ratio", "data_type": "DOUBLE"},
#     {"column_name": "profiling_timestamp", "data_type": "TIMESTAMP"},
# ]

# # ---------------- UI SHELL ----------------
# def page(title: str, body: str) -> HTMLResponse:
#     return HTMLResponse(f"""
#     <!doctype html>
#     <html>
#       <head>
#         <meta charset="utf-8" />
#         <title>{title}</title>
#         <style>
#           body {{ font-family: Arial; margin:40px; background:#0f172a; color:#e5e7eb }}
#           .card {{ background:#111827; border:1px solid #1f2937; padding:20px; margin-bottom:20px; border-radius:10px }}
#           .pill {{ display:inline-block; padding:6px 10px; margin:5px; border-radius:20px; background:#1e293b }}
#           .btn {{ background:#2563eb; color:white; border:none; padding:10px 16px; border-radius:8px; cursor:pointer }}
#           .remove {{ background:#7f1d1d; color:white; border:none; padding:4px 8px; border-radius:6px; cursor:pointer }}
#           table {{ width:100%; border-collapse: collapse }}
#           th,td {{ border:1px solid #1f2937; padding:10px }}
#           th {{ background:#1e293b }}
#           .PASS {{ color:#22c55e; font-weight:bold }}
#           .FAIL {{ color:#ef4444; font-weight:bold }}
#           .NOTEXEC {{ color:#9ca3af; font-weight:bold }}
#           a {{ color:#93c5fd; text-decoration:none }}
#         </style>
#         <script>
#           function removeRule(id) {{
#             document.getElementById(id).remove();
#           }}
#         </script>
#       </head>
#       <body>
#         <h1>Data Quality Checker</h1>
#         {body}
#       </body>
#     </html>
#     """)

# # ---------------- RULE SUGGESTIONS ----------------
# def suggest(dtype: str):
#     dtype = (dtype or "").upper()
#     rules = ["not_null", "unique_values"]
#     if dtype == "STRING":
#         rules += ["no_blank_strings", "length_validation"]
#     if dtype in {"LONG","DOUBLE","INTEGER"}:
#         rules += ["numeric_range_validation", "zero_value_check"]
#     if dtype == "TIMESTAMP":
#         rules += ["no_future_dates", "freshness_validation"]
#     return rules

# # ---------------- DATABRICKS ----------------
# def db_url():
#     h=os.getenv("DATABRICKS_HOST")
#     p=os.getenv("DATABRICKS_HTTP_PATH")
#     t=os.getenv("DATABRICKS_TOKEN")
#     if not all([h,p,t]): return None
#     return f"databricks+connector://token:{t}@{h}/?http_path={p}"

# def exec_sql(q: str)->Optional[int]:
#     url=db_url()
#     if not url: return None
#     try:
#         eng=create_engine(url)
#         with eng.connect() as c:
#             row=c.execute(text(q)).fetchone()
#             return int(row[0]) if row else 0
#     except:
#         return None

# # ---------------- SQL ----------------
# def q(n): return f"`{n}`"
# def fqtn(): return f"{q(CATALOG)}.{q(SCHEMA)}.{q(TABLE)}"

# def gen_sql(col,rule):
#     ft=fqtn(); c=q(col)
#     if rule=="not_null":
#         return f"SELECT COUNT(*) FROM {ft} WHERE {c} IS NULL"
#     if rule=="no_blank_strings":
#         return f"SELECT COUNT(*) FROM {ft} WHERE {c} IS NOT NULL AND TRIM({c}) = ''"
#     if rule=="length_validation":
#         return f"SELECT COUNT(*) FROM {ft} WHERE {c} IS NOT NULL AND LENGTH({c}) > 255"
#     if rule=="unique_values":
#         return f"""SELECT COALESCE(SUM(cnt),0) FROM (SELECT COUNT(*) cnt FROM {ft} GROUP BY {c} HAVING COUNT(*)>1)"""
#     if rule=="numeric_range_validation":
#         return f"SELECT COUNT(*) FROM {ft} WHERE {c} IS NOT NULL AND TRY_CAST({c} AS DOUBLE) < 0"
#     if rule=="zero_value_check":
#         return f"SELECT COUNT(*) FROM {ft} WHERE {c} IS NOT NULL AND TRY_CAST({c} AS DOUBLE)=0"
#     if rule=="no_future_dates":
#         return f"SELECT COUNT(*) FROM {ft} WHERE TRY_CAST({c} AS TIMESTAMP)>current_timestamp()"
#     if rule=="freshness_validation":
#         return f"SELECT COUNT(*) FROM {ft} WHERE TRY_CAST({c} AS DATE)<date_sub(current_date(),30)"
#     return None

# # ---------------- ROUTES ----------------
# @app.get("/", response_class=HTMLResponse)
# def home():
#     target=f"{CATALOG}.{SCHEMA}.{TABLE}"
#     body=f"<div class='card'><b>Target Table:</b> {target}</div>"
#     body+="<form method='post' action='/run'>"
#     for c in COLUMNS:
#         col=c["column_name"]; dtype=c["data_type"]
#         body+=f"<div class='card'><h3>{col} ({dtype})</h3>"
#         for r in suggest(dtype):
#             pid=f"{col}_{r}"
#             body+=f"""
#             <div class='pill' id='{pid}'>
#               {r}
#               <input type='hidden' name='{col}__{r}' value='1'>
#               <button type='button' class='remove' onclick="removeRule('{pid}')">Remove</button>
#             </div>
#             """
#         body+="</div>"
#     body+="<button class='btn'>Run Checks</button></form>"
#     return page("DQ Checks", body)

# @app.post("/run", response_class=HTMLResponse)
# async def run(request: Request):
#     form=await request.form()
#     rows=""
#     for c in COLUMNS:
#         col=c["column_name"]
#         for k in form.keys():
#             if k.startswith(col+"__"):
#                 rule=k.split("__")[1]
#                 sql=gen_sql(col,rule)
#                 vio=exec_sql(sql) if sql else None
#                 status="NOTEXEC" if vio is None else ("PASS" if vio==0 else "FAIL")
#                 rows+=f"<tr><td>{col}</td><td>{rule}</td><td class='{status}'>{status}</td><td>{'' if vio is None else vio}</td></tr>"
#     body=f"""
#     <div class='card'>
#     <table>
#     <tr><th>Column</th><th>Rule</th><th>Status</th><th>Violations</th></tr>
#     {rows}
#     </table>
#     </div>
#     <a href='/'>← Run Again</a>
#     """
#     return page("Results", body)

# if __name__=="__main__":
#     uvicorn.run(app,host="0.0.0.0",port=8000)


# from fastapi import FastAPI, Request
# from fastapi.responses import HTMLResponse
# from fastapi.middleware.cors import CORSMiddleware
# from sqlalchemy import create_engine, text
# from dotenv import load_dotenv
# import uvicorn, os
# from typing import Dict, Any, Optional, List

# load_dotenv()

# app = FastAPI(title="DQ Checker (Databricks)")
# app.add_middleware(
#     CORSMiddleware,
#     allow_origins=["*"],
#     allow_credentials=True,
#     allow_methods=["*"],
#     allow_headers=["*"],
# )

# # ---------------- PRELOADED METADATA (UPDATED AS REQUESTED) ----------------
# METADATA: Dict[str, Any] = {
#     "catalog": "intelliegencedatacatalog",
#     "schema": "silver_pharma_sales",
#     "table_name": "data_profile",
#     "table_description": (
#         "What this table is\n"
#         "- This table is a metadata-driven data quality catalog for a specific data asset set "
#         "(intelliegencedatacatalog.silver_pharma_sales.data_profile). It stores profiling results that describe the content "
#         "and health of columns in the pharma sales Silver layer tables, so business and data teams can quickly understand data "
#         "completeness, uniqueness and other key characteristics without examining raw data.\n\n"
#         "What the data contains (plain language for each column)\n"
#         "- catalog_name: the catalog where the profiled table lives — helps locate the asset in your data platform.\n"
#         "- schema_name: the schema or logical grouping (e.g., silver_pharma_sales) that organizes the table.\n"
#         "- table_name: the name of the profiled table in that schema.\n"
#         "- column_name: the specific column within the table that was profiled.\n"
#         "- data_type: the column’s data type (e.g., string, integer, date), useful for validation and conversion decisions.\n"
#         "- row_count: total number of rows in the table at profiling time — shows dataset size.\n"
#         "- non_null_count: how many rows contain a non-empty value in this column — used to detect missing data.\n"
#         "- distinct_count: number of unique values observed in the column — useful for cardinality checks (e.g., customer IDs vs. product categories).\n"
#         "- uniqueness_ratio: fraction of rows with unique values (distinct_count / row_count) — indicates whether the column is an identifier or largely repeated.\n"
#         "- null_ratio: fraction of rows that are null or missing in the column (1 − non_null_count / row_count) — direct measure of data completeness.\n"
#         "- profiling_timestamp: when the profile was captured — lets you track changes in data quality over time.\n\n"
#         "Why this is useful for the business\n"
#         "- Fast data health checks: identify incomplete or unexpectedly sparse columns before reporting or modeling.\n"
#         "- Data governance and lineage: know which tables/columns have acceptable quality for production use or regulatory reporting.\n"
#         "- Root-cause and monitoring: detect sudden shifts in row counts, uniqueness or null rates that could signal upstream pipeline problems.\n"
#         "- Prioritization: focus cleansing and enrichment efforts on high-value columns (e.g., keys, revenue fields) that show quality issues.\n"
#         "- Auditability: historical profiling timestamps provide an audit trail to demonstrate when data met or failed quality thresholds.\n\n"
#         "Typical next steps for teams\n"
#         "- Use these metrics to set SLAs or quality gates for ingestion and transformation jobs.\n"
#         "- Alert on large changes to null_ratio or row_count.\n"
#         "- Combine with automated lineage and business glossary to map quality issues to business impact (e.g., missing sales by region).\n\n"
#         "If you want, I can produce a short example interpretation for a given row from this table "
#         "(e.g., what to do if null_ratio is 0.35 and uniqueness_ratio is 0.01)."
#     ),
#     "columns": [
#         {
#             "column_name": "catalog_name",
#             "data_type": "STRING",
#             "description": (
#                 "Business description\n"
#                 "- Meaning: The human-readable name of the product catalog or source catalog that classifies the set of "
#                 "pharmaceutical items referenced by the sales/profile record. This identifies which product catalog or "
#                 "publishing source the record derives from (e.g., a national product catalog, internal product master, or vendor catalog).\n\n"
#                 "Expected format and rules\n"
#                 "- Data type: STRING; non-empty, trimmed (no leading/trailing spaces).\n"
#                 "- Recommended normalization: consistent casing (e.g., UPPERCASE) and standardized delimiters "
#                 "(hyphens or underscores) to enable reliable grouping/joining.\n"
#                 "- Allowed characters: letters, numbers, spaces, hyphens, and underscores; avoid special punctuation.\n"
#                 "- Max length: keep ≤ 255 characters.\n"
#                 "- Examples: \"RX_PRODUCT_CATALOG_US\", \"ConsumerHealth-Vitamins-2025\", \"VendorX_ProductList\"."
#             ),
#         },
#         {
#             "column_name": "schema_name",
#             "data_type": "STRING",
#             "description": (
#                 "Business description\n"
#                 "- The logical name of the database schema (or dataset) that owns the profile record. It identifies the namespace/grouping "
#                 "of tables or views to which the data profile applies and is used for filtering, access control, lineage and cataloging.\n\n"
#                 "Expected format\n"
#                 "- A single string matching the schema/dataset identifier used in the source system (e.g., database schema or BigQuery dataset).\n"
#                 "- Typically lowercase, no spaces; use alphanumeric characters, underscores or hyphens as separators (e.g., \"public\", \"sales\", "
#                 "\"pharma_sales\", \"dev_pharma\").\n"
#                 "- Should not include the table name or fully qualified path (unless your environment uses a combined identifier)."
#             ),
#         },
#         {
#             "column_name": "table_name",
#             "data_type": "STRING",
#             "description": (
#                 "Business description\n"
#                 "- Identifies the source table that this data-profile row describes. Each value names the table being profiled so downstream "
#                 "consumers can map profile metrics back to the actual data asset.\n\n"
#                 "Expected format\n"
#                 "- Prefer a fully-qualified BigQuery identifier: project.dataset.table (e.g., intelliegencedatacatalog.silver_pharma_sales.prescriptions).\n"
#                 "- Acceptable shorter forms: dataset.table (silver_pharma_sales.prescriptions) or just table (prescriptions) if context is implicit.\n"
#                 "- Use lowercase letters, digits, underscores and dots (no spaces). Stored as a STRING; should be non-null and, for a given profiling run, "
#                 "unique per table."
#             ),
#         },
#         {
#             "column_name": "column_name",
#             "data_type": "STRING",
#             "description": (
#                 "Business description\n"
#                 "- Identifies the name of a column in the profiled pharma sales dataset. Each row of data_profile describes metrics for one column; "
#                 "this field holds that column’s identifier.\n\n"
#                 "Expected format\n"
#                 "- Text string representing the column identifier, e.g. \"product_id\", \"sale_date\", \"units_sold\", \"region\".\n"
#                 "- Recommended style: lowercase snake_case (letters, digits and underscores only), start with a letter, no spaces or punctuation.\n"
#                 "- Max practical length: 255 characters. Value is typically non-null and unique within a given table profile."
#             ),
#         },
#         {
#             "column_name": "data_type",
#             "data_type": "STRING",
#             "description": (
#                 "Business description\n"
#                 "- \"data_type\" records the inferred or declared data type for a field discovered during data profiling of the pharma sales dataset. "
#                 "It identifies how values in that field should be interpreted, validated, stored, and transformed (e.g., for reporting, aggregation, or ETL).\n\n"
#                 "Expected format\n"
#                 "- Stored as a short string (preferably uppercase canonical names). Typical values and meanings:\n"
#                 "  - STRING — free text values (any characters). Example: \"Acme Pharma\", \"N/A\".\n"
#                 "  - INTEGER — whole numbers. Example: \"42\".\n"
#                 "  - FLOAT / DECIMAL / NUMERIC — numeric values with fractional part. Example: \"1234.56\".\n"
#                 "  - DATE — calendar date, expected ISO-like format YYYY-MM-DD. Example: \"2023-07-15\".\n"
#                 "  - TIMESTAMP / DATETIME — date + time, expected ISO 8601 (e.g., \"2023-07-15T13:45:00Z\" or \"2023-07-15 13:45:00\").\n"
#                 "  - BOOLEAN — true/false values (commonly \"true\"/\"false\", \"1\"/\"0\", or \"Y\"/\"N\").\n"
#                 "  - NULL / UNKNOWN — no type could be determined or values are all null.\n\n"
#                 "Usage notes\n"
#                 "- Use these canonical names consistently in downstream schema mapping and validation rules.\n"
#                 "- When profiling, prefer ISO formats for DATE/TIMESTAMP and explicit numeric formats for DECIMAL/INTEGER to avoid ambiguity."
#             ),
#         },
#         {
#             "column_name": "row_count",
#             "data_type": "LONG",
#             "description": (
#                 "Business description\n"
#                 "- Meaning: The total number of records (rows) present in the profiled dataset or partition for a given profiling run. "
#                 "This metric represents the dataset’s size at the time of profiling and is used for completeness checks, trend monitoring, and detecting "
#                 "unexpected increases or drops in record volume.\n\n"
#                 "Expected format and constraints\n"
#                 "- Data type: 64-bit integer (LONG)\n"
#                 "- Value: non-negative whole number (0, 1, 2, …); no decimals\n"
#                 "- Typical range: 0 up to the maximum of a 64-bit integer\n"
#                 "- Nullability: should normally be populated for every profile record; null only if profiling failed or count is unavailable\n\n"
#                 "Example\n"
#                 "- 0 (empty dataset), 12543 (twelve thousand five hundred forty-three rows)"
#             ),
#         },
#         {
#             "column_name": "non_null_count",
#             "data_type": "LONG",
#             "description": (
#                 "Meaning\n"
#                 "- The non_null_count is the number of observed (non-missing) values for a specific column in a single data-profile record. "
#                 "It indicates how many rows contained a value (not NULL) for that column in the dataset or profiling snapshot.\n\n"
#                 "Expected format and constraints\n"
#                 "- Data type: LONG (integer).\n"
#                 "- Value: non-negative whole number (0 .. total_rows). No decimals. Typically recalculated each profiling run and stored as an integer count.\n\n"
#                 "Business use\n"
#                 "- Used to measure completeness for a column (e.g., completeness % = non_null_count / total_row_count × 100). Helps prioritize data-cleaning and "
#                 "monitor trends in missingness over time.\n"
#                 "- Example: if total_row_count = 10,000 and non_null_count = 9,750, then 97.5% of rows have a value for that column."
#             ),
#         },
#         {
#             "column_name": "distinct_count",
#             "data_type": "LONG",
#             "description": (
#                 "Meaning\n"
#                 "- The number of distinct (unique) values observed for a particular field in the profiled pharma_sales dataset. It is used to indicate "
#                 "cardinality (e.g., whether a column is an identifier, categorical, or mostly constant) and to support data-quality checks and deduplication.\n\n"
#                 "Expected format and constraints\n"
#                 "- Data type: LONG (non‑negative integer).\n"
#                 "- Semantics: counts unique non‑null values (0 if all values are null); value ≤ total row count for the profiled table or partition.\n"
#                 "- Typical examples: drug_id distinct_count = 10000, country distinct_count = 12, status distinct_count = 3.\n\n"
#                 "Notes\n"
#                 "- If profiling is run on a sample rather than the full table, the distinct_count reflects the sample. Missing or null profiling results "
#                 "may be represented as NULL."
#             ),
#         },
#         {
#             "column_name": "uniqueness_ratio",
#             "data_type": "DOUBLE",
#             "description": (
#                 "Column: uniqueness_ratio (DOUBLE)\n\n"
#                 "Business description:\n"
#                 "- What it means: The fraction of distinct (unique) non-null values present in this column. It indicates how many values are unique versus repeated across the dataset "
#                 "and is used as a data-quality / cardinality metric.\n"
#                 "- How it is calculated: uniqueness_ratio = count(distinct non-null values) / count(non-null rows).\n"
#                 "- Interpretation: ranges 0.0–1.0. 1.0 = every non-null value is unique (possible identifier/key); 0.0 = all non-null values are identical (no variation). "
#                 "Intermediate values show the degree of repetition (low values imply low cardinality, high values imply high cardinality).\n"
#                 "- Expected format and constraints: stored as a DOUBLE between 0 and 1 (inclusive). Typically shown to a few decimal places (e.g., 0.000–1.000). "
#                 "Null may be used if there are no non-null rows to evaluate.\n"
#                 "- Business use: helps identify candidate key columns, detect low-variability categorical fields, and prioritize columns for deduplication or normalization."
#             ),
#         },
#         {
#             "column_name": "null_ratio",
#             "data_type": "DOUBLE",
#             "description": (
#                 "Business description:\n"
#                 "- null_ratio is the fraction of missing (NULL) values for a given column in the pharma_sales data profile.\n"
#                 "- It is stored as a DOUBLE representing a decimal proportion between 0.0 and 1.0 (0.0 = no missing values, 1.0 = every value is missing).\n"
#                 "- Typical usage: data quality and completeness monitoring; computed as null_count / total_row_count.\n"
#                 "- Presentation: e.g., 0.00, 0.27, 1.00 (can be multiplied by 100 to show percent)."
#             ),
#         },
#         {
#             "column_name": "profiling_timestamp",
#             "data_type": "TIMESTAMP",
#             "description": (
#                 "- Business meaning: The profiling_timestamp records the exact moment a data-profiling run captured metrics for this row "
#                 "(i.e., when the data quality / profiling snapshot was taken). Use it to determine the recency of the profile and to compare profile changes over time.\n\n"
#                 "- Expected format: a SQL TIMESTAMP representing an absolute point in time. Common representations you will see:\n"
#                 "  - ISO 8601 / UTC: 2026-02-27T15:04:05Z\n"
#                 "  - SQL style with fractional seconds: 2026-02-27 15:04:05.123456\n"
#                 "  - (In systems like BigQuery a TIMESTAMP is an instant in time and may be displayed as \"YYYY-MM-DD HH:MM:SS[.ffffff] UTC\").\n\n"
#                 "- Notes: This is the profiling job time, not the business transaction time of the underlying sales data."
#             ),
#         },
#     ],
# }

# CATALOG = METADATA["catalog"]
# SCHEMA = METADATA["schema"]
# TABLE = METADATA["table_name"]
# COLUMNS = METADATA["columns"]
# TABLE_DESC = METADATA.get("table_description", "")

# # ---------------- UI SHELL ----------------
# def page(title: str, body: str) -> HTMLResponse:
#     return HTMLResponse(f"""
#     <!doctype html>
#     <html lang="en">
#       <head>
#         <meta charset="utf-8" />
#         <title>{title}</title>
#         <meta name="viewport" content="width=device-width, initial-scale=1" />
#         <style>
#           :root {{
#             --bg:#0b1220; --panel:#0f172a; --card:#111827; --b:#1f2937; --fg:#e5e7eb;
#             --muted:#9ca3af; --accent:#60a5fa; --accent-2:#34d399; --danger:#f87171; --warn:#fbbf24; --ok:#34d399;
#           }}
#           * {{ box-sizing:border-box; }}
#           body {{
#             margin:0; background:linear-gradient(180deg, #0b1220 0%, #0a0f1a 100%);
#             color:var(--fg); font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, Helvetica, Arial;
#           }}
#           header {{ padding:24px; background:var(--panel); border-bottom:1px solid var(--b); }}
#           h1 {{ margin:0; font-weight:700; font-size:22px; }}
#           .sub {{ color:var(--muted); margin-top:6px; }}
#           main {{ padding:24px; max-width: 1200px; margin: 0 auto; }}
#           .card {{
#             background:var(--card); border:1px solid var(--b); border-radius:12px;
#             padding:16px; margin-bottom:16px;
#           }}
#           .target {{
#             display:inline-block; padding:4px 10px; border-radius:999px; border:1px solid var(--b);
#             background:#0b1324; color:var(--accent-2); font-weight:600; font-size:12px;
#           }}
#           .desc {{ white-space:pre-wrap; color:#cbd5e1; font-size:13px; }}
#           .row {{ display:flex; gap:12px; flex-wrap:wrap; }}
#           .pill {{
#             display:inline-flex; align-items:center; gap:8px;
#             background:#0e1b31; border:1px solid #1e2a44; color:#cfe0ff;
#             padding:8px 10px; border-radius:999px; margin:6px 8px 0 0; font-size:13px;
#           }}
#           .pill .rule {{ font-weight:600; color:#93c5fd; }}
#           .pill .type {{ color:#cbd5e1; font-size:11px; letter-spacing:.2px; border-left:1px solid #1f2a45; padding-left:8px; }}
#           .remove {{
#             cursor:pointer; background:transparent; color:var(--danger);
#             border:1px solid #3b1f25; border-radius:999px; padding:4px 8px; font-size:12px;
#           }}
#           .remove:hover {{ background:#3b1f251a; }}
#           .btn {{
#             background:linear-gradient(90deg, #2563eb, #0ea5e9); color:white; border:none; border-radius:10px;
#             padding:10px 16px; cursor:pointer; font-weight:700; letter-spacing:.2px;
#           }}
#           .btn:hover {{ filter:brightness(1.08); }}
#           table {{ border-collapse: collapse; width:100%; background:transparent; }}
#           th,td {{ border-bottom:1px solid var(--b); padding:10px; text-align:left; vertical-align:top; }}
#           th {{ color:#cbd5e1; font-weight:700; background:#0d1629; position:sticky; top:0; }}
#           .PASS {{ color:var(--ok); font-weight:800; }}
#           .FAIL {{ color:var(--danger); font-weight:800; }}
#           .NOTEXEC, .SKIP {{ color:var(--muted); font-weight:800; }}
#           .muted {{ color:var(--muted); }}
#           .col-card h3 {{ margin:0 0 6px 0; font-size:16px; }}
#           .rule-wrap {{ display:flex; flex-wrap:wrap; }}
#           .footer {{ color:var(--muted); font-size:12px; margin-top:14px; }}
#           a.link {{ color:#93c5fd; text-decoration:none; }}
#           a.link:hover {{ text-decoration:underline; }}
#           details {{ margin-top:8px; }}
#           summary {{ cursor:pointer; color:#93c5fd; }}
#         </style>
#         <script>
#           // Remove a rule pill from the DOM (so it's not submitted)
#           function removeRule(id) {{
#             const pill = document.getElementById(id);
#             if (pill) pill.remove();
#           }}
#         </script>
#       </head>
#       <body>
#         <header>
#           <h1>Data Quality Checker</h1>
#           <div class="sub">Click <b>Remove</b> to exclude any rule. Everything else stays selected by default.</div>
#         </header>
#         <main>
#           {body}
#         </main>
#       </body>
#     </html>
#     """)

# # ---------------- Suggestions (baseline logic) ----------------
# def suggest(dtype: str) -> List[str]:
#     dtype = (dtype or "").upper()
#     rules = ["not_null", "unique_values"]
#     if dtype == "STRING":
#         rules += ["no_blank_strings", "length_validation"]
#     if dtype in {"LONG", "DOUBLE", "INTEGER"}:
#         rules += ["numeric_range_validation", "zero_value_check"]
#     if dtype == "TIMESTAMP":
#         rules += ["no_future_dates", "freshness_validation"]
#     return rules

# # ---------------- Databricks (env-based) ----------------
# def db_url():
#     h=os.getenv("DATABRICKS_HOST")
#     p=os.getenv("DATABRICKS_HTTP_PATH")
#     t=os.getenv("DATABRICKS_TOKEN")
#     if not all([h,p,t]): return None
#     return f"databricks+connector://token:{t}@{h}/?http_path={p}"

# def exec_sql(q: str)->Optional[int]:
#     url=db_url()
#     if not url: return None
#     try:
#         eng=create_engine(url)
#         with eng.connect() as c:
#             row=c.execute(text(q)).fetchone()
#             return int(row[0]) if row else 0
#     except: return None

# # ---------------- SQL (Spark/Databricks-safe) ----------------
# def q(n): return f"`{n}`"
# def fqtn(): return f"{q(CATALOG)}.{q(SCHEMA)}.{q(TABLE)}"

# def gen_sql(col: str, rule: str) -> Optional[str]:
#     ft=fqtn(); c=q(col)

#     # Completeness
#     if rule=="not_null":
#         return f"SELECT COUNT(*) AS violation_count FROM {ft} WHERE {c} IS NULL"

#     if rule=="no_blank_strings":
#         return f"SELECT COUNT(*) AS violation_count FROM {ft} WHERE {c} IS NOT NULL AND TRIM({c}) = ''"

#     if rule=="length_validation":
#         return f"SELECT COUNT(*) AS violation_count FROM {ft} WHERE {c} IS NOT NULL AND LENGTH({c}) > 255"

#     # Uniqueness (violating rows)
#     if rule=="unique_values":
#         return f"""
#             SELECT COALESCE(SUM(cnt), 0) AS violation_count
#             FROM (
#               SELECT COUNT(*) AS cnt
#               FROM {ft}
#               GROUP BY {c}
#               HAVING COUNT(*) > 1
#             ) AS g
#         """.strip()

#     # Numeric
#     if rule=="numeric_range_validation":
#         return f"""
#             SELECT COUNT(*) AS violation_count
#             FROM {ft}
#             WHERE {c} IS NOT NULL
#               AND TRY_CAST({c} AS DOUBLE) IS NOT NULL
#               AND TRY_CAST({c} AS DOUBLE) < 0
#         """.strip()

#     if rule=="zero_value_check":
#         return f"""
#             SELECT COUNT(*) AS violation_count
#             FROM {ft}
#             WHERE {c} IS NOT NULL
#               AND TRY_CAST({c} AS DOUBLE) = 0
#         """.strip()

#     # Timeliness
#     if rule=="no_future_dates":
#         return f"""
#             SELECT COUNT(*) AS violation_count
#             FROM {ft}
#             WHERE TRY_CAST({c} AS TIMESTAMP) IS NOT NULL
#               AND TRY_CAST({c} AS TIMESTAMP) > current_timestamp()
#         """.strip()

#     if rule=="freshness_validation":
#         return f"""
#             SELECT COUNT(*) AS violation_count
#             FROM {ft}
#             WHERE TRY_CAST({c} AS DATE) IS NOT NULL
#               AND TRY_CAST({c} AS DATE) < date_sub(current_date(), 30)
#         """.strip()

#     return None

# # ---------------- Routes ----------------
# @app.get("/", response_class=HTMLResponse)
# def home():
#     target = f"{CATALOG}.{SCHEMA}.{TABLE}"

#     # Table overview card including description and a collapsible long text
#     overview = f"""
#     <div class="card">
#       <div><span class="target">Target</span> <span style="margin-left:8px">{target}</span></div>
#       <details>
#         <summary>View table description</summary>
#         <div class="desc" style="margin-top:8px">{TABLE_DESC}</div>
#       </details>
#     </div>
#     """

#     body = overview + "/run"

#     for col in COLUMNS:
#         col_name = col["column_name"]
#         dtype = col.get("data_type","")
#         rules = suggest(dtype)
#         col_desc = col.get("description", "")

#         body += f'<div class="card col-card">'
#         body += f"<h3>{col_name} <span class='muted'>({dtype})</span></h3>"

#         if col_desc:
#             body += f"<details><summary>Column description</summary><div class='desc'>{col_desc}</div></details>"

#         body += '<div class="rule-wrap">'

#         # Each rule pill includes a hidden input (so it's submitted) and a Remove button (delete pill => not submitted)
#         for r in rules:
#             pill_id = f"pill__{col_name}__{r}"
#             input_name = f"{col_name}__{r}"
#             body += f"""
#             <div class="pill" id="{pill_id}">
#               <span class="rule">{r}</span>
#               <span class="type">selected</span>
#               <input type="hidden" name="{input_name}" value="keep" />
#               <button type="button" class="remove" onclick="removeRule('{pill_id}')">Remove</button>
#             </div>
#             """
#         body += "</div></div>"

#     body += """
#       <div style="display:flex; gap:12px; margin-top:10px">
#         <button class="btn" type="submit">Run Checks</button>
#         /Reset</a>
#       </div>
#       <div class="footer">Tip: Removed rules won't be submitted or executed. Databricks connection is read from environment variables.</div>
#     </form>
#     """
#     return page("DQ Checks", body)

# @app.post("/run", response_class=HTMLResponse)
# async def run(request: Request):
#     form = await request.form()
#     rows = ""

#     for col in COLUMNS:
#         col_name = col["column_name"]
#         # Every remaining pill posts as {col}__{rule} = "keep"
#         selected_names = [k for k in form.keys() if k.startswith(col_name + "__")]
#         for name in selected_names:
#             rule = name.split("__", 1)[1]
#             sql = gen_sql(col_name, rule)
#             vio = exec_sql(sql) if sql else None
#             status = "NOTEXEC" if vio is None else ("PASS" if vio == 0 else "FAIL")
#             vio_txt = "" if vio is None else str(vio)
#             rows += f"<tr><td>{col_name}</td><td>{rule}</td><td class='{status}'>{status}</td><td>{vio_txt}</td></tr>"

#     table_html = f"""
#     <div class="card">
#       <table>
#         <thead>
#           <tr><th>Column</th><th>Rule</th><th>Status</th><th>Violations</th></tr>
#         </thead>
#         <tbody>{rows}</tbody>
#       </table>
#     </div>
#     <div>/Back</a></div>
#     """
#     return page("Results", table_html)

# if __name__ == "__main__":
#     uvicorn.run(app, host="0.0.0.0", port=8000)


from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
import uvicorn, os
from typing import Optional, Dict, List

load_dotenv()

app = FastAPI(title="DQ Checker")

# ---------------- METADATA ----------------
CATALOG = "intelliegencedatacatalog"
SCHEMA = "silver_pharma_sales"
TABLE = "data_profile"

COLUMNS = [
    ("catalog_name","STRING"),
    ("schema_name","STRING"),
    ("table_name","STRING"),
    ("column_name","STRING"),
    ("data_type","STRING"),
    ("row_count","LONG"),
    ("non_null_count","LONG"),
    ("distinct_count","LONG"),
    ("uniqueness_ratio","DOUBLE"),
    ("null_ratio","DOUBLE"),
    ("profiling_timestamp","TIMESTAMP"),
]

# ---------------- RULE SUGGESTION ----------------
def suggest_rules(dtype: str):
    dtype=dtype.upper()
    rules=["not_null","unique_values"]
    if dtype=="STRING": rules+=["no_blank_strings","length_validation"]
    if dtype in {"LONG","DOUBLE"}: rules+=["numeric_range_validation","zero_value_check"]
    if dtype=="TIMESTAMP": rules+=["no_future_dates","freshness_validation"]
    return rules

# Build Rule → Columns mapping
RULE_MAP: Dict[str,List[str]] = {}
for col,dtype in COLUMNS:
    for r in suggest_rules(dtype):
        RULE_MAP.setdefault(r,[]).append(col)

# ---------------- DB ----------------
def db_url():
    h=os.getenv("DATABRICKS_HOST")
    p=os.getenv("DATABRICKS_HTTP_PATH")
    t=os.getenv("DATABRICKS_TOKEN")
    if not all([h,p,t]): return None
    return f"databricks+connector://token:{t}@{h}/?http_path={p}"

def exec_sql(q:str)->Optional[int]:
    url=db_url()
    if not url: return None
    try:
        eng=create_engine(url)
        with eng.connect() as c:
            row=c.execute(text(q)).fetchone()
            return int(row[0]) if row else 0
    except: return None

# ---------------- SQL ----------------
def q(n): return f"`{n}`"
def fqtn(): return f"{q(CATALOG)}.{q(SCHEMA)}.{q(TABLE)}"

def gen_sql(col,rule):
    ft=fqtn(); c=q(col)
    if rule=="not_null": return f"SELECT COUNT(*) FROM {ft} WHERE {c} IS NULL"
    if rule=="no_blank_strings": return f"SELECT COUNT(*) FROM {ft} WHERE TRIM({c})=''"
    if rule=="length_validation": return f"SELECT COUNT(*) FROM {ft} WHERE LENGTH({c})>255"
    if rule=="unique_values": return f"SELECT COUNT(*) FROM (SELECT {c},COUNT(*) c FROM {ft} GROUP BY {c} HAVING c>1)"
    if rule=="numeric_range_validation": return f"SELECT COUNT(*) FROM {ft} WHERE TRY_CAST({c} AS DOUBLE)<0"
    if rule=="zero_value_check": return f"SELECT COUNT(*) FROM {ft} WHERE TRY_CAST({c} AS DOUBLE)=0"
    if rule=="no_future_dates": return f"SELECT COUNT(*) FROM {ft} WHERE TRY_CAST({c} AS TIMESTAMP)>current_timestamp()"
    if rule=="freshness_validation": return f"SELECT COUNT(*) FROM {ft} WHERE TRY_CAST({c} AS DATE)<date_sub(current_date(),30)"
    return None

# ---------------- UI ----------------
def page(title,body):
    return HTMLResponse(f"""
    <html><head><title>{title}</title>
    <style>
    body{{font-family:Arial;margin:40px;background:#0f172a;color:#e5e7eb}}
    .card{{background:#111827;padding:20px;margin-bottom:20px;border-radius:10px}}
    .btn{{background:#2563eb;color:white;border:none;padding:10px 16px;border-radius:8px}}
    table{{width:100%;border-collapse:collapse}}
    th,td{{border:1px solid #1f2937;padding:10px}}
    th{{background:#1e293b}}
    .PASS{{color:#22c55e;font-weight:bold}}
    .FAIL{{color:#ef4444;font-weight:bold}}
    .NOTEXEC{{color:#9ca3af;font-weight:bold}}
    </style></head><body>
    <h1>DQ Checker</h1>{body}</body></html>
    """)

# ---------------- ROUTES ----------------
@app.get("/", response_class=HTMLResponse)
def home():
    body="<form method='post' action='/run'>"
    for rule,cols in RULE_MAP.items():
        body+=f"<div class='card'><h3>{rule.upper().replace('_',' ')}</h3>"
        for c in cols:
            body+=f"<label><input type='checkbox' name='{rule}__{c}' checked> {c}</label><br>"
        body+="</div>"
    body+="<button class='btn'>Run Selected Checks</button></form>"
    return page("DQ Rules",body)

@app.post("/run", response_class=HTMLResponse)
async def run(request:Request):
    form=await request.form()
    rows=""
    for key in form.keys():
        rule,col=key.split("__")
        sql=gen_sql(col,rule)
        vio=exec_sql(sql) if sql else None
        status="NOTEXEC" if vio is None else ("PASS" if vio==0 else "FAIL")
        rows+=f"<tr><td>{rule}</td><td>{col}</td><td class='{status}'>{status}</td><td>{'' if vio is None else vio}</td></tr>"
    body=f"<div class='card'><table><tr><th>Rule</th><th>Column</th><th>Status</th><th>Violations</th></tr>{rows}</table></div><a href='/'>← Back</a>"
    return page("Results",body)

if __name__=="__main__":
    uvicorn.run(app,host="0.0.0.0",port=8000)