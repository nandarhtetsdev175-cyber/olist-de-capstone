"""
olist_capstone_dag.py · Capstone DAG: the ETL as gated Airflow tasks
==================================================================
    gate1_raw -> gate2_staging
      -> [load_dim_customer, load_dim_product, load_dim_seller,
          load_dim_payment_type, load_dim_date]           (5 in parallel)
      -> [load_fact_order_items, load_fact_payments, load_fact_reviews]
                                                       (3 in parallel)
      -> finalize -> summarize -> email_success

  gate1_raw      the 8 CSV files exist, not empty, schema       (writes no data)
  gate2_staging  CSV -> transform -> Gate 2 -> staging.*     (one transaction)
  load_dim_*     staging -> one dimension each, in parallel      (one transaction each)
  load_fact_*    staging + dims -> one fact each, in parallel    (Gate 3, one transaction)
  finalize       all facts green -> move the watermark           (last transaction)
  summarize      reads etl_log + quarantine for this run
  email_success  one email with those numbers

Each task runs scripts/capstone/etl_pipeline.py --step <step> with the same {{ run_id }}:
the script turns it into one UUID, so etl_log / dq_results / quarantine
of one DAG run line up, and the later tasks find the plan gate2_staging wrote.
If a fact fails, clear only that task and finalize: staging is still there.

Retries: none. A failed DQ gate fails again on retry.

Email (smtp_default connection, e.g. Mailpit at http://localhost:8025):
  * failure alert  the task that failed; the email quotes the reason the script
                   wrote to etl_log
  * success email  rows staged, quarantined, inserted per fact

Try the data-quality gates: Trigger DAG w/ config ->
    items_file = data/corrupted/five_bad_prices.csv

Needs:
  * the project folder mounted at /opt/airflow/project (docker-compose.yaml volumes)
  * Airflow connections olist_dw (host.docker.internal) and smtp_default
  * pandas, psycopg2, python-dotenv in the Airflow image
"""
import os
import uuid
from pathlib import Path

import pendulum
from airflow.sdk import DAG, Param, task
from airflow.timetables.trigger import CronTriggerTimetable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.standard.operators.bash import BashOperator

# ---- paths and settings ----------------------------------------------------
SCRIPT = os.getenv("ETL_SCRIPT", "/opt/airflow/project/scripts/etl_pipeline.py")
PROJECT = Path(os.getenv("ETL_PROJECT", "/opt/airflow/project"))  # cwd for data/... paths
CONN = "olist_dw"
STEP_NAME = "capstone_etl"                       # etl_log.step_name = capstone_etl.<step>
DIMS = ["customer", "product", "seller", "payment_type", "date"]
FACTS = ["order_items", "payments", "reviews"]
STEP_OF_TASK = {"gate1_raw": "gate1", "gate2_staging": "staging",
                **{f"load_dim_{d}": f"dim_{d}" for d in DIMS},
                **{f"load_fact_{f}": f"fact_{f}" for f in FACTS},
                "finalize": "finalize"}

EMAIL_TO = "team@example.com"
EMAIL_FROM = "airflow@example.com"

# Jinja, rendered by Airflow at run time (plain strings, not f-strings)
CMD = "python " + SCRIPT + " --run-id '{{ run_id }}' --step "
ITEMS = ("{% if params.items_file and params.items_file | trim %}"
         " --items '{{ params.items_file | trim }}'{% endif %}")
# incremental-load demo: a folder holding orders/order_items/order_payments/order_reviews CSVs
TESTDIR = ("{% if params.test_dir and params.test_dir | trim %}"
           " --orders '{{ params.test_dir | trim }}/orders.csv'"
           " --items '{{ params.test_dir | trim }}/order_items.csv'"
           " --payments '{{ params.test_dir | trim }}/order_payments.csv'"
           " --reviews '{{ params.test_dir | trim }}/order_reviews.csv'"
           "{% endif %}")

# DB settings come from the Airflow connection, not from .env (localhost is wrong in a
# container). The script reads OLIST_DB_HOST first; load_dotenv() never overrides these.
DB_ENV = {
    "OLIST_DB_HOST": "{{ conn.olist_dw.host }}",
    "DB_PORT": "{{ conn.olist_dw.port }}",
    "DB_NAME": "{{ conn.olist_dw.schema }}",
    "DB_USER": "{{ conn.olist_dw.login }}",
    "DB_PASSWORD": "{{ conn.olist_dw.password }}",
}


def etl_run_uuid(airflow_run_id: str) -> str:
    """The same UUID etl_pipeline.py's to_run_id() makes from Airflow's run_id."""
    try:
        return str(uuid.UUID(airflow_run_id))
    except ValueError:
        return str(uuid.uuid5(uuid.NAMESPACE_URL, f"olist-capstone/{airflow_run_id}"))


# ---- failure alert -----------------------------------------------------------
def alert_on_failure(context):
    """Email the reason the script wrote to etl_log, not just 'exit code 1'."""
    ti = context["ti"]
    run_id = context["run_id"]
    step = STEP_OF_TASK.get(ti.task_id)
    reason = "see the task log in Airflow"
    if step:
        try:
            row = PostgresHook(postgres_conn_id=CONN).get_first("""
                SELECT message FROM staging.etl_log
                WHERE run_id = %s::uuid AND step_name = %s AND status = 'FAILED'
                ORDER BY finished_at DESC LIMIT 1
            """, parameters=(etl_run_uuid(run_id), f"{STEP_NAME}.{step}"))
            if row and row[0]:
                reason = row[0]
        except Exception as e:                       # the alert must still go out
            reason = f"(could not read etl_log: {e})"

    SmtpNotifier(
        to=EMAIL_TO,
        from_email=EMAIL_FROM,
        subject=f"[olist capstone ETL] FAILED at {ti.task_id}",
        html_content=(
            f"<h3>olist_capstone_etl failed at {ti.task_id}</h3>"
            f"<p><b>Run:</b> {run_id}<br>"
            f"<b>Reason:</b> {reason}</p>"
            "<p>dq_results and quarantine are kept, the watermark did not move.<br>"
            "Fix the cause, then clear only this task and its downstream.</p>"
        ),
    )(context)


with DAG(
    dag_id="olist_capstone_etl",
    description="Olist 8 CSV -> staging.* -> star schema (5 dims, 3 facts), 3 quality gates",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Yangon"),
    schedule=CronTriggerTimetable("0 10 * * *", timezone="Asia/Yangon"),   # every day 10:00 Yangon
    catchup=False,                          # the watermark picks the window, not the run date
    max_active_runs=1,                      # one watermark: never two runs at the same time
    params={
        "items_file": Param(
            None, type=["null", "string"],       # null = optional: the form may stay empty
            description="Leave EMPTY for the normal data. To test the gates, a CSV FILE "
                        "from the project root, e.g. data/corrupted/five_bad_prices.csv",
        ),
        "test_dir": Param(
            None, type=["null", "string"],
            description="Leave EMPTY for the normal data. For the INCREMENT demo, a folder "
                        "holding orders.csv / order_items.csv / order_payments.csv / "
                        "order_reviews.csv, e.g. data/test_increment",
        ),
    },
    default_args={"retries": 0, "on_failure_callback": alert_on_failure},
    tags=["capstone", "olist"],
) as dag:

    # ---- the script, one step per task ---------------------------------
    gate1 = BashOperator(
        task_id="gate1_raw",
        bash_command=CMD + "gate1" + ITEMS + TESTDIR,
        cwd=str(PROJECT), env=DB_ENV, append_env=True,
    )
    gate2 = BashOperator(
        task_id="gate2_staging",
        bash_command=CMD + "staging" + ITEMS + TESTDIR,
        cwd=str(PROJECT), env=DB_ENV, append_env=True,
    )
    load_dims = [
        BashOperator(
            task_id=f"load_dim_{d}",
            bash_command=CMD + f"dim_{d}",                # reads staging, not the CSV files
            cwd=str(PROJECT), env=DB_ENV, append_env=True,
        )
        for d in DIMS
    ]
    load_facts = [
        BashOperator(
            task_id=f"load_fact_{f}",
            bash_command=CMD + f"fact_{f}",               # reads staging, not the CSV files
            cwd=str(PROJECT), env=DB_ENV, append_env=True,
        )
        for f in FACTS
    ]
    finalize = BashOperator(
        task_id="finalize",
        bash_command=CMD + "finalize",                    # moves the watermark, last
        cwd=str(PROJECT), env=DB_ENV, append_env=True,
    )

    # ---- what did this run load? ------------------------------------------------
    @task
    def summarize(run_id=None) -> dict:
        hook = PostgresHook(postgres_conn_id=CONN)
        rid = etl_run_uuid(run_id)
        steps = {name: (loaded, rejected, message) for name, loaded, rejected, message in
                 hook.get_records("""
                     SELECT DISTINCT ON (step_name) step_name, rows_loaded, rows_rejected, message
                     FROM staging.etl_log
                     WHERE run_id = %s::uuid AND status = 'SUCCESS'
                     ORDER BY step_name, finished_at DESC
                 """, parameters=(rid,))}
        quarantined = {}
        for qtable, label in [("orders_quarantine", "orders"),
                              ("order_items_quarantine", "items"),
                              ("order_payments_quarantine", "payments"),
                              ("order_reviews_quarantine", "reviews")]:
            quarantined[label] = hook.get_first(
                f"SELECT COUNT(*) FROM staging.{qtable} WHERE run_id = %s::uuid",
                parameters=(rid,))[0]
        staged = steps.get(f"{STEP_NAME}.staging", (0, 0, ""))
        facts = {f: steps.get(f"{STEP_NAME}.fact_{f}", (0, 0, ""))[0] for f in FACTS}
        result = {
            "etl_run_id": rid,
            "rows_staged": staged[0] or 0,
            "fact_inserted": facts,
            "quarantined": quarantined,
            "watermark": steps.get(f"{STEP_NAME}.finalize", (0, 0, ""))[2] or "",
        }
        print(result)
        return result

    summary = summarize()

    # ---- success email --------------------------------------------------------------
    email_success = EmailOperator(
        task_id="email_success",
        to=EMAIL_TO,
        from_email=EMAIL_FROM,
        subject="[olist capstone ETL] SUCCESS · {{ ds }}",
        html_content="""
            {% set r = ti.xcom_pull(task_ids='summarize') %}
            <h3>olist_capstone_etl passed all 3 gates</h3>
            <p><b>Run:</b> {{ run_id }} (etl_log run_id {{ r['etl_run_id'] }})<br>
               <b>Items file:</b> {{ params.items_file or 'data/raw (default)' }}</p>
            <table border="1" cellpadding="4" cellspacing="0">
              <tr><td>Rows staged (orders+items+payments+reviews)</td><td>{{ r['rows_staged'] }}</td></tr>
              <tr><td>fact_order_items inserted</td><td>{{ r['fact_inserted']['order_items'] }}</td></tr>
              <tr><td>fact_payments inserted</td><td>{{ r['fact_inserted']['payments'] }}</td></tr>
              <tr><td>fact_reviews inserted</td><td>{{ r['fact_inserted']['reviews'] }}</td></tr>
              <tr><td>Quarantined orders / items / payments / reviews</td>
                  <td>{{ r['quarantined']['orders'] }} / {{ r['quarantined']['items'] }} /
                      {{ r['quarantined']['payments'] }} / {{ r['quarantined']['reviews'] }}</td></tr>
            </table>
            <p>{{ r['watermark'] }}</p>
            {% if r['quarantined'].values() | sum %}
              <p style="color:#b45309"><b>Some rows were quarantined:</b>
              staging.*_quarantine WHERE run_id = '{{ r['etl_run_id'] }}'</p>
            {% endif %}
        """,
        on_failure_callback=None,           # a failed email should not send an email
    )

    gate1 >> gate2 >> load_dims
    for fact in load_facts:                 # list >> list is not allowed: wire each pair
        load_dims >> fact
    load_facts >> finalize >> summary >> email_success
