"""
test_email.py · Week 11 · send a test email from Airflow
=========================================================
One task: send_test_email (EmailOperator) sends one email.

Needs (no real email is sent, Mailpit catches everything):
  * a mailpit service in docker-compose.yaml, inbox at http://localhost:8025
        mailpit:
          image: axllent/mailpit
          ports:
            - "8025:8025"
  * an Airflow connection smtp_default (Admin -> Connections)
        Type: Email / SMTP   Host: mailpit   Port: 1025   Login/Password: empty
        Extra: {"disable_ssl": true, "disable_tls": true,
                "from_email": "airflow@example.com"}
  * the smtp provider in the image. Check:
        docker compose exec airflow-worker pip show apache-airflow-providers-smtp

Try it:
  Trigger the DAG -> one email ("It works") in Mailpit
"""
from airflow.sdk import dag
from airflow.providers.smtp.operators.smtp import EmailOperator

TO = "team@example.com"          # any address: Mailpit catches it


@dag(
    schedule=None,                       # trigger by hand
    catchup=False,
    tags=["olist", "test", "email"],
    default_args={"retries": 0},
)
def test_email():

    EmailOperator(
        task_id="send_test_email",
        to=TO,
        from_email="airflow@example.com",
        subject="Airflow test from olist-de-capstone",
        html_content=(
            "<h3>It works</h3>"
            "<p>Sent by DAG {{ dag.dag_id }}, run {{ run_id }}.</p>"
        ),
    )


test_email()