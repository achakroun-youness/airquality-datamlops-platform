"""
Module d'alertes unifie (equipe EAYY) :
  1. Enregistre chaque alerte dans PostgreSQL (`platform_alerts`, visible dans Adminer & Grafana).
  2. Envoie vers Slack ou Discord si `ALERT_WEBHOOK_URL` est configure dans `.env`.
  3. Envoie un email SMTP si `ALERT_EMAIL_TO` et `SMTP_*` sont configures dans `.env`.
"""
from __future__ import annotations

import logging
import os
import smtplib
from email.message import EmailMessage

import requests
from sqlalchemy import create_engine, text

log = logging.getLogger(__name__)

DDL_ALERTS = """
CREATE TABLE IF NOT EXISTS platform_alerts (
    id SERIAL PRIMARY KEY,
    alert_time TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC'),
    source VARCHAR(100) NOT NULL,
    severity VARCHAR(16) NOT NULL,
    title VARCHAR(200) NOT NULL,
    message TEXT NOT NULL,
    details TEXT
)
"""


def _save_alert_pg(source: str, severity: str, title: str, message: str, details: str | None) -> None:
    pg_user = os.getenv("POSTGRES_USER")
    pg_pass = os.getenv("POSTGRES_PASSWORD")
    pg_db = os.getenv("POSTGRES_DB")
    if not (pg_user and pg_pass and pg_db):
        log.warning("Variables POSTGRES_* absentes : alerte non enregistree en base.")
        return

    pg_host = os.getenv("POSTGRES_HOST", "postgres_db")
    pg_port = os.getenv("POSTGRES_PORT", "5432")
    url = f"postgresql+psycopg2://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}"
    engine = create_engine(url)
    try:
        with engine.begin() as conn:
            conn.execute(text(DDL_ALERTS))
            conn.execute(
                text(
                    """
                    INSERT INTO platform_alerts (source, severity, title, message, details)
                    VALUES (:source, :severity, :title, :message, :details)
                    """
                ),
                {
                    "source": source[:100],
                    "severity": severity[:16],
                    "title": title[:200],
                    "message": message,
                    "details": details,
                },
            )
    except Exception as err:
        log.warning("Impossible d'enregistrer l'alerte dans PostgreSQL : %s", err)
    finally:
        engine.dispose()


def _send_webhook(severity: str, title: str, message: str, details: str | None) -> None:
    webhook_url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not webhook_url:
        return

    body = message if not details else f"{message}\nDetails: {details}"
    try:
        if "ntfy.sh/" in webhook_url:
            priority = "high" if severity == "CRITICAL" else "default"
            tags = "rotating_light" if severity == "CRITICAL" else ("warning" if severity == "WARNING" else "information_source")
            resp = requests.post(
                webhook_url,
                data=body.encode("utf-8"),
                headers={
                    "Title": f"[EAYY {severity}] {title}",
                    "Priority": priority,
                    "Tags": tags,
                },
                timeout=10,
            )
        else:
            full_text = f"[{severity}] {title}\n{body}"
            payload = {"content": full_text} if "discord.com/api/webhooks" in webhook_url else {"text": full_text}
            resp = requests.post(webhook_url, json=payload, timeout=10)
        resp.raise_for_status()
        log.info("Alerte webhook envoyee (%s).", resp.status_code)
    except Exception as err:
        log.warning("Envoi webhook impossible : %s", err)


def _send_email(severity: str, title: str, message: str, details: str | None) -> None:
    to_addr = os.getenv("ALERT_EMAIL_TO", "").strip()
    smtp_host = os.getenv("SMTP_HOST", "").strip()
    smtp_user = os.getenv("SMTP_USER", "").strip()
    smtp_pass = os.getenv("SMTP_PASSWORD", "").strip()
    smtp_port = int(os.getenv("SMTP_PORT", "587") or 587)
    if not (to_addr and smtp_host and smtp_user and smtp_pass):
        return

    msg = EmailMessage()
    msg["Subject"] = f"[EAYY {severity}] {title}"
    msg["From"] = smtp_user
    msg["To"] = to_addr
    body = f"{message}\n"
    if details:
        body += f"\nDetails :\n{details}\n"
    msg.set_content(body)

    try:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=10) as server:
            server.starttls()
            server.login(smtp_user, smtp_pass)
            server.send_message(msg)
        log.info("Alerte email envoyee a %s.", to_addr)
    except Exception as err:
        log.warning("Envoi email SMTP impossible : %s", err)


def envoyer_alerte(
    source: str,
    severity: str,
    title: str,
    message: str,
    details: str | None = None,
) -> None:
    """Enregistre et diffuse une alerte (PostgreSQL + Webhook Slack/Discord + SMTP)."""
    log.error("ALERTE [%s] (%s) %s — %s", severity, source, title, message)
    _save_alert_pg(source, severity, title, message, details)
    _send_webhook(severity, title, message, details)
    _send_email(severity, title, message, details)


def alerte_echec_airflow(context: dict) -> None:
    """Callback `on_failure_callback` partage par tous les DAGs Airflow."""
    ti = context["task_instance"]
    exc = context.get("exception")
    dag_id = ti.dag_id
    task_id = ti.task_id
    run_id = context.get("run_id", "")
    ds = context.get("ds", "")

    title = f"Echec Airflow : {dag_id}.{task_id}"
    message = f"La tache '{task_id}' du DAG '{dag_id}' a echoue (date={ds}, run_id={run_id})."
    details = str(exc)[:1000] if exc else None
    envoyer_alerte(source=f"airflow:{dag_id}", severity="CRITICAL", title=title, message=message, details=details)
