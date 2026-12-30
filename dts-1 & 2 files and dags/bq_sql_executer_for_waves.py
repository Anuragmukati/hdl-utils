from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.utils.email import send_email
from airflow.utils.dates import days_ago
from urllib.parse import urlparse


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

with DAG(
    dag_id='bq_sql_executer_for_waves',
    default_args=default_args,
    description='Executes SQL files from GCS or a raw SQL string on BQ in parallel, prints Job IDs, and emails outputs.',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    max_active_tasks=10, 
    params={
        "sa": Param(
            default="sa-vz-it-ib6v-coasdo-0-app",
            type="string",
            title="Service Account / GCP Connection ID",
            description="The Airflow connection ID representing the SA to access GCS and BigQuery."
        ),
        "pr": Param(
            default="vz-it-pr-ib6v-coasdo-0",
            type="string",
            title="Target GCP Project ID",
            description="The GCP Project ID where the BigQuery queries will be billed and executed."
        ),
        "email": Param(
            default="anurag.mukati@verizon.com",
            type="string",
            title="Recipient Email",
            description="The email address that will receive the execution summary report."
        ),
        "sql_paths": Param(
            default=[],
            type=["array", "null"],
            title="GCS SQL File Paths (Optional)",
            description="A list of full GCS paths (gs://bucket/path/file.sql). Leave empty if using Direct SQL."
        ),
        "raw_sql": Param(
            default="",
            type=["string", "null"],
            format="textarea",
            title="Direct Multiline SQL Query (Optional)",
            description="Paste your multi-line raw SQL query here if no GCS file paths are provided."
        )
    }
) as dag:

    @task
    def parse_metadata(params):
        sa = params.get("sa")
        pr = params.get("pr")
        email = params.get("email")
        
        if not sa or not pr:
            raise ValueError("Configuration must include 'sa' and 'pr'.")
            
        return {
            "sa": sa,
            "pr": pr,
            "email": email
        }

    @task
    def generate_query_tasks(params):
        sql_paths = params.get("sql_paths")
        raw_sql = params.get("raw_sql")
        
        query_tasks = []
        
        if sql_paths and isinstance(sql_paths, list):
            for path in sql_paths:
                if path and isinstance(path, str) and path.strip():
                    query_tasks.append({"type": "gcs", "content": path.strip(), "display_name": path.strip()})
                    
        if raw_sql and isinstance(raw_sql, str) and raw_sql.strip():
            query_tasks.append({"type": "raw", "content": raw_sql.strip(), "display_name": "Direct Multiline Query"})
            
        if not query_tasks:
            raise ValueError("Validation Failed: You must provide either at least one GCS path OR a raw SQL query.")
            
        return query_tasks

    @task
    def execute_bq_sql(query_info: dict, config: dict):
        sa = config["sa"]
        pr = config["pr"]
        q_type = query_info["type"]
        q_content = query_info["content"]
        display_name = query_info["display_name"]
        
        job_id = "UNKNOWN"
        try:
            if q_type == "gcs":
                parsed_url = urlparse(q_content)
                bucket_name = parsed_url.netloc
                object_name = parsed_url.path.lstrip('/')
                
                gcs_hook = GCSHook(gcp_conn_id=sa)
                sql_bytes = gcs_hook.download(
                    bucket_name=bucket_name,
                    object_name=object_name
                )
                sql_script = sql_bytes.decode('utf-8')
            else:
                sql_script = q_content
            
            bq_hook = BigQueryHook(gcp_conn_id=sa, use_legacy_sql=False)
            client = bq_hook.get_client(project_id=pr)
            
            # Start the query
            query_job = client.query(sql_script)
            job_id = query_job.job_id
            print(f"--- [BIGQUERY JOB STARTED] ---")
            print(f"Source: {display_name}")
            print(f"Job ID: {job_id}")
            print(f"------------------------------")
            
            results_iterator = query_job.result()
            
            # FIX: Safely pull schema from the iterator instead of the job
            bq_schema = getattr(results_iterator, "schema", None)
            columns = [field.name for field in bq_schema] if bq_schema else []
            
            data_rows = []
            
            # FIX: Safely pull total_rows from the iterator instead of the job
            total_rows = getattr(results_iterator, "total_rows", 0)
            if total_rows is None:
                total_rows = 0
                
            dml_affected = getattr(query_job, "num_dml_affected_rows", None)
            
            if columns and total_rows > 0:
                for idx, row in enumerate(results_iterator):
                    if idx >= 10:
                        break
                    data_rows.append([str(val) if val is not None else "NULL" for val in row])
            
            return {
                "source": display_name, 
                "status": "SUCCESS", 
                "job_id": job_id,
                "columns": columns,
                "data": data_rows,
                "total_rows": total_rows,
                "dml_affected": dml_affected,
                "error": None
            }
            
        except Exception as e:
            error_msg = str(e)
            print(f"Failed to execute {display_name} (Job ID: {job_id}): {error_msg}")
            return {
                "source": display_name, 
                "status": "FAILED", 
                "job_id": job_id,
                "columns": [],
                "data": [],
                "total_rows": 0,
                "dml_affected": None,
                "error": error_msg
            }
    @task
    def send_summary_email(results: list, config: dict):
        recipient_email = config["email"]
        
        successes = [r for r in results if r["status"] == "SUCCESS"]
        failures = [r for r in results if r["status"] == "FAILED"]
        
        html_content = "<h2>BigQuery SQL Execution Summary</h2>"
        html_content += f"<p><b>Total Queries Processed:</b> {len(results)}</p>"
        html_content += f"<p><b>Successful:</b> {len(successes)}</p>"
        html_content += f"<p><b>Failed:</b> <span style='color:red;'>{len(failures)}</span></p>"
        html_content += "<hr>"
        
        if failures:
            html_content += "<h3>❌ Failed Queries & Reasons:</h3>"
            html_content += "<table border='1' cellpadding='5' cellspacing='0' style='border-collapse: collapse; width:100%; border: 1px solid #ddd;'>"
            html_content += "<tr style='background-color: #f2f2f2; text-align: left;'><th>Query Source</th><th>BigQuery Job ID</th><th>Error Message</th></tr>"
            for fail in failures:
                safe_error = fail["error"].replace("<", "&lt;").replace(">", "&gt;")
                html_content += f"<tr><td><b>{fail['source']}</b></td><td><code>{fail['job_id']}</code></td><td style='color:red;'>{safe_error}</td></tr>"
            html_content += "</table><br><hr>"
            
        if successes:
            html_content += "<h3>✅ Successfully Executed Queries & Data Previews:</h3>"
            
            for idx, success in enumerate(successes):
                html_content += f"<div style='margin-bottom: 25px; padding: 15px; background-color: #fafafa; border-left: 4px solid #4CAF50;'>"
                html_content += f"<p style='margin: 0 0 4px 0;'><b>Source {idx+1}:</b> <code>{success['source']}</code></p>"
                html_content += f"<p style='margin: 0 0 10px 0; color: #555;'><b>BigQuery Job ID:</b> <code>{success['job_id']}</code></p>"
                
                if success['dml_affected'] is not None and success['dml_affected'] > 0:
                    html_content += f"<p style='color: green; margin: 0 0 5px 0;'>✨ Rows affected by DML: <b>{success['dml_affected']}</b></p>"
                
                if success['columns'] and success['data']:
                    html_content += f"<p style='margin: 0 0 5px 0; font-size: 13px; color: #555;'>Showing first {len(success['data'])} of {success['total_rows']} rows found:</p>"
                    
                    html_content += "<table border='1' cellpadding='4' cellspacing='0' style='border-collapse: collapse; font-size: 12px; font-family: Arial, sans-serif; background-color: #fff; border: 1px solid #ccc;'>"
                    
                    html_content += "<tr style='background-color: #e6e6e6; text-align: left; font-weight: bold;'>"
                    for col in success['columns']:
                        html_content += f"<th>{col}</th>"
                    html_content += "</tr>"
                    
                    for row in success['data']:
                        html_content += "<tr>"
                        for val in row:
                            html_content += f"<td>{val}</td>"
                        html_content += "</tr>"
                    html_content += "</table>"
                else:
                    if not success['dml_affected']:
                        html_content += "<p style='color: #777; font-style: italic; margin: 0;'>Query executed successfully, but returned no tabular records.</p>"
                
                html_content += "</div>"
            
        send_email(
            to=[recipient_email],
            subject=f"BigQuery Execution Report: {len(successes)} Passed, {len(failures)} Failed",
            html_content=html_content
        )

    metadata_config = parse_metadata()
    query_tasks_list = generate_query_tasks()
    
    execution_results = execute_bq_sql.partial(config=metadata_config).expand(query_info=query_tasks_list)
    
    send_summary_email(execution_results, metadata_config)
