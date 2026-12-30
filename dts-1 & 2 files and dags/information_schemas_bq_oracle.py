from datetime import datetime, timezone
import logging
import os
import tempfile
import zipfile
import pandas as pd

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.models.param import Param
from airflow.operators.email import EmailOperator
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.utils.dates import days_ago

# =====================================================================
# 1. CONFIGURATION & DEFAULTS
# =====================================================================
DEFAULT_EMAIL_RECIPIENTS = ["anurag.mukati@verizon.com"]
ALWAYS_INCLUDE_DEFAULT_EMAIL = True

DEFAULT_BQ_PROJECT = "vz-it-pr-h6zv-npido-0"
DEFAULT_BQ_CONN_ID = "sa-vz-it-h6zv-npido-0-app"

# "airflow_conn" -> Airflow Admin Connection | "direct_creds" -> Direct credentials
ORACLE_AUTH_MODE = "airflow_conn"
DEFAULT_ORACLE_CONN_ID = "NAR_MO_USER_PROD"

# Direct Oracle fallback (only used if ORACLE_AUTH_MODE == "direct_creds")
ORACLE_DIRECT_HOST = "f1btpan-scan.ebiz.verizon.com"
ORACLE_DIRECT_PORT = 1521
ORACLE_DIRECT_SERVICE_NAME = "narprod"
ORACLE_DIRECT_SID = None
ORACLE_DIRECT_USER = "NAR_MO_USER_PROD"
ORACLE_HARDCODED_PASSWORD = "your_hardcoded_password_here"

# =====================================================================
# 2. DAG DOCUMENTATION (Airflow UI Docs / document.md)
# =====================================================================
DAG_DOC_MD = f"""
# Information Schema Query DAG (BigQuery & Oracle)

Runs SQL queries against **BigQuery**, **Oracle**, or **both**, zips the CSV output(s), and emails them.

## Supported Config Parameters

| Parameter | Description | Default |
| :--- | :--- | :--- |
| `bq_sql` | Full BigQuery SQL query (include any `WHERE` clause in the query) | `null` |
| `oracle_sql` | Full Oracle SQL query (include any `WHERE` clause in the query) | `null` |
| `sa` | Airflow GCP Connection ID for BigQuery | `{DEFAULT_BQ_CONN_ID}` |
| `pr` | BigQuery Project ID | `{DEFAULT_BQ_PROJECT}` |
| `oracle_conn_id` | Airflow Connection ID for Oracle | `{DEFAULT_ORACLE_CONN_ID}` |
| `email` | Extra recipient(s) (string or list). Default email is always included. | `[]` |

---

## Sample Trigger Configs

### 1. Both BigQuery & Oracle
```json
{{
  "bq_sql": "SELECT table_schema, table_name, column_name, data_type FROM `{DEFAULT_BQ_PROJECT}`.`region-us`.INFORMATION_SCHEMA.COLUMNS WHERE table_schema = 'my_dataset' AND table_name = 'my_table'",
  "oracle_sql": "SELECT OWNER, TABLE_NAME, COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS WHERE OWNER = 'MY_SCHEMA' AND TABLE_NAME = 'MY_TABLE'",
  "sa": "{DEFAULT_BQ_CONN_ID}",
  "pr": "{DEFAULT_BQ_PROJECT}",
  "oracle_conn_id": "{DEFAULT_ORACLE_CONN_ID}",
  "email": ["user@verizon.com"]
}}
```

### 2. BigQuery Only
```json
{{
  "bq_sql": "SELECT table_schema, table_name, column_name, data_type FROM `{DEFAULT_BQ_PROJECT}`.`region-us`.INFORMATION_SCHEMA.COLUMNS WHERE table_name = 'MY_TABLE'",
  "oracle_sql": null,
  "email": "user@verizon.com"
}}
```

### 3. Oracle Only
```json
{{
  "bq_sql": null,
  "oracle_sql": "SELECT OWNER, TABLE_NAME, COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS WHERE OWNER = 'MY_SCHEMA' AND TABLE_NAME LIKE 'CUST_%'",
  "email": "user@verizon.com"
}}
```
"""


# =====================================================================
# 3. HELPER FUNCTIONS
# =====================================================================
def resolve_email_recipients(raw_emails):
    user_emails = []
    if isinstance(raw_emails, str):
        user_emails = [e.strip() for e in raw_emails.split(",") if e.strip()]
    elif isinstance(raw_emails, list):
        for item in raw_emails:
            if isinstance(item, str):
                user_emails.extend([e.strip() for e in item.split(",") if e.strip()])

    if not user_emails:
        combined = list(DEFAULT_EMAIL_RECIPIENTS)
    elif ALWAYS_INCLUDE_DEFAULT_EMAIL:
        combined = list(DEFAULT_EMAIL_RECIPIENTS) + user_emails
    else:
        combined = user_emails

    seen = set()
    final_emails = []
    for addr in combined:
        if addr.lower() not in seen:
            seen.add(addr.lower())
            final_emails.append(addr)
    return final_emails


def _clean_sql(sql: str) -> str:
    """Strips leading/trailing whitespace and trailing semicolons."""
    return sql.strip().rstrip(";").strip()


def _connect_with_driver(user, password, host, port=1521, service_name=None, sid=None, dsn=None):
    try:
        import oracledb as ora_driver
        is_oracledb = True
    except ImportError:
        try:
            import cx_Oracle as ora_driver
            is_oracledb = False
        except ImportError as exc:
            raise ImportError(
                "Neither 'oracledb' nor 'cx_Oracle' is installed on the Airflow worker."
            ) from exc

    if not dsn:
        if service_name:
            dsn = (
                f"{host}:{port}/{service_name}"
                if is_oracledb
                else ora_driver.makedsn(host, port, service_name=service_name)
            )
        elif sid:
            dsn = ora_driver.makedsn(host, port, sid=sid)
        else:
            raise ValueError("Provide either 'service_name', 'sid', or 'dsn' for Oracle connection.")

    return ora_driver.connect(user=user, password=password, dsn=dsn)


def get_oracle_connection(oracle_conn_id=DEFAULT_ORACLE_CONN_ID):
    if ORACLE_AUTH_MODE == "airflow_conn":
        airflow_conn = BaseHook.get_connection(oracle_conn_id)
        extra = airflow_conn.extra_dejson or {}

        host = airflow_conn.host or ORACLE_DIRECT_HOST
        port = airflow_conn.port or ORACLE_DIRECT_PORT
        dsn = extra.get("dsn")
        sid = extra.get("sid")
        service_name = extra.get("service_name") or (None if sid else airflow_conn.schema)

        # Only apply direct fallback if neither dsn, sid, nor service_name came from the Airflow connection
        if not any([dsn, sid, service_name]):
            service_name = ORACLE_DIRECT_SERVICE_NAME
            sid = ORACLE_DIRECT_SID

        logging.info(
            f"Oracle conn '{oracle_conn_id}' -> host={host}, port={port}, "
            f"service_name={service_name}, sid={sid}, has_dsn={bool(dsn)}"
        )

        return _connect_with_driver(
            user=airflow_conn.login,
            password=airflow_conn.password,
            host=host,
            port=port,
            service_name=service_name,
            sid=sid,
            dsn=dsn,
        )


# =====================================================================
# 4. QUERY RUNNERS
# =====================================================================
def run_bq_query(bq_conn_id, bq_sql):
    query = _clean_sql(bq_sql)
    logging.info(f"Running BigQuery query: {query}")

    bq_hook = BigQueryHook(gcp_conn_id=bq_conn_id, use_legacy_sql=False)
    return bq_hook.get_pandas_df(sql=query, dialect="standard", location="US")


def run_oracle_query(oracle_conn_id, oracle_sql):
    query = _clean_sql(oracle_sql)
    logging.info(f"Running Oracle query: {query}")

    conn = get_oracle_connection(oracle_conn_id=oracle_conn_id)
    cursor = conn.cursor()
    try:
        cursor.execute(query)
        columns = [col[0] for col in cursor.description]
        rows = cursor.fetchall()
        return pd.DataFrame(rows, columns=columns)
    finally:
        cursor.close()
        conn.close()


# =====================================================================
# 5. MAIN TASK CALLABLE
# =====================================================================
def run_queries_and_email(**context):
    merged_cfg = dict(context.get("params") or {})
    dag_conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    merged_cfg.update(dag_conf)

    # BigQuery inputs
    bq_sql = merged_cfg.get("bq_sql")
    bq_conn_id = merged_cfg.get("sa") or DEFAULT_BQ_CONN_ID

    # Oracle inputs
    oracle_sql = merged_cfg.get("oracle_sql")
    oracle_conn_id = merged_cfg.get("oracle_conn_id") or DEFAULT_ORACLE_CONN_ID

    if not bq_sql and not oracle_sql:
        raise ValueError("Provide at least one query: 'bq_sql' or 'oracle_sql'.")

    recipients = resolve_email_recipients(merged_cfg.get("email"))
    summary_lines = []
    files_to_zip = []

    with tempfile.TemporaryDirectory() as tmpdir:
        # 1. Execute BigQuery
        if bq_sql:
            bq_df = run_bq_query(bq_conn_id=bq_conn_id, bq_sql=bq_sql)
            bq_csv = os.path.join(tmpdir, "bq_result.csv")
            bq_df.to_csv(bq_csv, index=False)
            files_to_zip.append((bq_csv, "bq_result.csv"))
            summary_lines.append(
                f"<li><strong>BigQuery:</strong> {len(bq_df)} rows returned</li>"
            )

        # 2. Execute Oracle
        if oracle_sql:
            ora_df = run_oracle_query(oracle_conn_id=oracle_conn_id, oracle_sql=oracle_sql)
            ora_csv = os.path.join(tmpdir, "oracle_result.csv")
            ora_df.to_csv(ora_csv, index=False)
            files_to_zip.append((ora_csv, "oracle_result.csv"))
            summary_lines.append(
                f"<li><strong>Oracle:</strong> {len(ora_df)} rows returned</li>"
            )

        # 3. Package into single ZIP
        zip_path = os.path.join(tmpdir, "information_schema_results.zip")
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zipf:
            for file_path, arcname in files_to_zip:
                zipf.write(file_path, arcname=arcname)

        run_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        html_body = f"""
        <p>Information Schema query execution completed at <strong>{run_ts}</strong>.</p>
        <ul>
            {"".join(summary_lines)}
        </ul>
        <p>Please find the attached ZIP containing the CSV result(s).</p>
        """

        email_operator = EmailOperator(
            task_id="send_result_email",
            to=recipients,
            subject="Information Schema Query Results (BQ & Oracle)",
            html_content=html_body,
            files=[zip_path],
        )
        email_operator.execute(context=context)


# =====================================================================
# 6. DAG DEFINITION (WITH doc_md & NULL SQL DEFAULTS)
# =====================================================================
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
}

with DAG(
    dag_id="information_schemas_bq_oracle",
    default_args=default_args,
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    doc_md=DAG_DOC_MD,
    tags=["information_schema", "bigquery", "oracle"],
    params={
        "bq_sql": Param(
            default=None,
            type=["null", "string"],
            title="BigQuery SQL (Optional)",
            description="Full BigQuery SELECT statement including any WHERE clause.",
        ),
        "oracle_sql": Param(
            default=None,
            type=["null", "string"],
            title="Oracle SQL (Optional)",
            description="Full Oracle SELECT statement including any WHERE clause.",
        ),
        "sa": Param(
            default=DEFAULT_BQ_CONN_ID,
            type="string",
            title="BigQuery Connection ID",
        ),
        "pr": Param(
            default=DEFAULT_BQ_PROJECT,
            type="string",
            title="BigQuery Project ID",
        ),
        "oracle_conn_id": Param(
            default=DEFAULT_ORACLE_CONN_ID,
            type="string",
            title="Oracle Connection ID",
        ),
        "email": Param(
            default=["niraj.kacholia@verizon.com"],
            type=["null", "array", "string"],
            title="Email Recipients",
            description=f"Optional extra recipients. Default {DEFAULT_EMAIL_RECIPIENTS} is always included.",
        ),
    },
) as dag:

    run_and_email_task = PythonOperator(
        task_id="run_queries_and_send_email",
        python_callable=run_queries_and_email,
    )

