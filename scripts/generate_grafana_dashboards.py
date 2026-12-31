"""Génère les 3 tableaux de bord Grafana (AQ-25) au format du dashboard existant.

Usage : python scripts/generate_grafana_dashboards.py docker/grafana/dashboards
"""
import json
import sys

OUT = sys.argv[1]
PG = {"type": "grafana-postgresql-datasource", "uid": "eayy-pg"}
AF = {"type": "grafana-postgresql-datasource", "uid": "airflow-pg"}
_id = [0]


def nid():
    _id[0] += 1
    return _id[0]


def target(sql, ds=PG, fmt="table", ref="A"):
    return {"refId": ref, "datasource": ds, "rawQuery": True, "editorMode": "code",
            "format": fmt, "rawSql": " ".join(sql.split())}


def steps(*pairs):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for c, v in pairs]}


def stat(title, sql, x, y, w=6, h=4, unit=None, decimals=1, thr=None, desc="", ds=PG, color="background",
         fields=""):
    fd = {"decimals": decimals, "thresholds": thr or steps(("blue", None))}
    if unit:
        fd["unit"] = unit
    return {"id": nid(), "type": "stat", "title": title, "datasource": ds, "description": desc,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, ds)],
            "fieldConfig": {"defaults": fd, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": fields, "values": False},
                        "colorMode": color, "graphMode": "none", "textMode": "value"}}


def ts(title, sql, x, y, w=12, h=8, unit=None, thr=None, desc="", ds=PG, bars=False, decimals=None,
       threshold_line=False, minv=None, maxv=None, fmt="time_series"):
    custom = {"drawStyle": "bars" if bars else "line", "fillOpacity": 50 if bars else 8,
              "lineWidth": 2, "showPoints": "auto", "spanNulls": True}
    if threshold_line:
        custom["thresholdsStyle"] = {"mode": "line+area" if threshold_line == "area" else "line"}
    fd = {"custom": custom}
    if unit:
        fd["unit"] = unit
    if thr:
        fd["thresholds"] = thr
    if decimals is not None:
        fd["decimals"] = decimals
    if minv is not None:
        fd["min"] = minv
    if maxv is not None:
        fd["max"] = maxv
    return {"id": nid(), "type": "timeseries", "title": title, "datasource": ds, "description": desc,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, ds, fmt)],
            "fieldConfig": {"defaults": fd, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi", "sort": "desc"}}}


def table(title, sql, x, y, w=12, h=8, desc="", ds=PG, overrides=None, mappings=None):
    return {"id": nid(), "type": "table", "title": title, "datasource": ds, "description": desc,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, ds)],
            "fieldConfig": {"defaults": {"mappings": mappings or []}, "overrides": overrides or []},
            "options": {"showHeader": True, "cellHeight": "sm"}}


def bg_color(col):
    return {"matcher": {"id": "byName", "options": col},
            "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background"}}]}


def unit_override(col, unit, decimals=None):
    props = [{"id": "unit", "value": unit}]
    if decimals is not None:
        props.append({"id": "decimals", "value": decimals})
    return {"matcher": {"id": "byName", "options": col}, "properties": props}


def row(title, y):
    return {"id": nid(), "type": "row", "title": title, "collapsed": False,
            "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []}


def dashboard(uid, title, tags, panels, time_from, refresh, templating=None, desc=""):
    return {"uid": uid, "title": title, "description": desc, "tags": tags, "timezone": "browser",
            "refresh": refresh, "schemaVersion": 39, "time": {"from": time_from, "to": "now"},
            "editable": True, "templating": {"list": templating or []}, "panels": panels}


STATE_MAP = [{"type": "value", "options": {
    "success": {"color": "green", "index": 0}, "failed": {"color": "red", "index": 1},
    "running": {"color": "blue", "index": 2}, "queued": {"color": "blue", "index": 3},
    "up_for_retry": {"color": "orange", "index": 4}, "upstream_failed": {"color": "red", "index": 5},
    "skipped": {"color": "text", "index": 6}, "true": {"text": "oui", "color": "green", "index": 7},
    "false": {"text": "non", "color": "text", "index": 8}}}]

# ======================================================================
# 1) Qualité de l'air en temps réel
# ======================================================================
_id[0] = 0
SITE = "sensor_id IN ($site)"
WHO = {"pm2_5": 35, "pm10": 50, "no2": 90, "o3": 120}
p = [
    stat("PM2.5 moyen — dernière heure", f"""SELECT AVG(pm2_5) AS pm2_5 FROM air_quality_measurements
         WHERE timestamp > (NOW() AT TIME ZONE 'UTC') - INTERVAL '1 hour' AND {SITE}""",
         0, 0, unit="conμgm3", thr=steps(("green", None), ("yellow", 15), ("red", 35)),
         desc="Moyenne sur les sites sélectionnés. Vert < 15 (ligne directrice OMS 24 h), rouge ≥ 35 (seuil d'anomalie)."),
    stat("PM10 moyen — dernière heure", f"""SELECT AVG(pm10) AS pm10 FROM air_quality_measurements
         WHERE timestamp > (NOW() AT TIME ZONE 'UTC') - INTERVAL '1 hour' AND {SITE}""",
         6, 0, unit="conμgm3", thr=steps(("green", None), ("yellow", 45), ("red", 50)),
         desc="Rouge ≥ 50 µg/m³ (seuil d'anomalie)."),
    stat("Anomalies — dernière heure", f"""SELECT COUNT(*) FILTER (WHERE is_anomaly) AS anomalies
         FROM air_quality_measurements
         WHERE timestamp > (NOW() AT TIME ZONE 'UTC') - INTERVAL '1 hour' AND {SITE}""",
         12, 0, decimals=0, thr=steps(("green", None), ("orange", 1), ("red", 10)),
         desc="Mesures au-dessus d'un seuil OMS (pm2_5>35, pm10>50, no2>90, o3>120)."),
    stat("Sites en anomalie (dernière mesure)", f"""SELECT COUNT(*) FILTER (WHERE is_anomaly) AS sites FROM (
         SELECT DISTINCT ON (sensor_id) sensor_id, is_anomaly FROM air_quality_measurements
         WHERE {SITE} ORDER BY sensor_id, timestamp DESC) d""",
         18, 0, decimals=0, thr=steps(("green", None), ("orange", 1), ("red", 3))),
]
y = 4
for i, (pol, lab) in enumerate([("pm2_5", "PM2.5"), ("pm10", "PM10"), ("no2", "NO₂"), ("o3", "O₃")]):
    p.append(ts(f"{lab} par site (µg/m³) — seuil {WHO[pol]}", f"""SELECT timestamp AS time, sensor_id AS metric, {pol} AS value
               FROM air_quality_measurements WHERE $__timeFilter(timestamp) AND {SITE} ORDER BY 1""",
                (i % 2) * 12, y + (i // 2) * 8, unit="conμgm3", threshold_line=True,
                thr=steps(("transparent", None), ("red", WHO[pol])),
                desc=f"Ligne rouge : seuil d'anomalie {WHO[pol]} µg/m³ utilisé par l'ETL Spark."))
y += 16
p.append({
    "id": nid(), "type": "geomap", "title": "Carte : PM2.5 de la dernière mesure par site", "datasource": PG,
    "gridPos": {"x": 0, "y": y, "w": 10, "h": 11},
    "targets": [target(f"""SELECT DISTINCT ON (sensor_id) sensor_id AS site, latitude, longitude, pm2_5,
        CASE WHEN is_anomaly THEN 'anomalie' ELSE 'normal' END AS etat
        FROM air_quality_measurements WHERE {SITE} ORDER BY sensor_id, timestamp DESC""")],
    "fieldConfig": {"defaults": {"unit": "conμgm3", "thresholds": steps(("green", None), ("yellow", 15), ("red", 35))},
                    "overrides": []},
    "options": {"view": {"id": "coords", "lat": 31.6, "lon": -7.8, "zoom": 5}, "controls": {"showZoom": True},
                "basemap": {"type": "osm-standard", "name": "OpenStreetMap"},
                "layers": [{"type": "markers", "name": "PM2.5", "location": {"mode": "coords", "latitude": "latitude",
                            "longitude": "longitude"},
                            "config": {"showLegend": True, "style": {
                                "size": {"field": "pm2_5", "min": 6, "max": 22, "fixed": 10},
                                "color": {"field": "pm2_5", "fixed": "green"},
                                "text": {"field": "site", "mode": "field"},
                                "textConfig": {"fontSize": 10, "offsetY": -16}}}}]}})
p.append(table("Dernière mesure par site", f"""SELECT DISTINCT ON (sensor_id) sensor_id AS site, timestamp AS mesure,
    pm2_5, pm10, no2, o3, temperature AS temp_c, humidity AS humidite_pct,
    CASE WHEN is_anomaly THEN 'ANOMALIE' ELSE 'normal' END AS etat, anomaly_rules AS regles
    FROM air_quality_measurements WHERE {SITE} ORDER BY sensor_id, timestamp DESC""",
               10, y, w=14, h=11,
               mappings=[{"type": "value", "options": {"ANOMALIE": {"color": "red", "index": 0},
                                                         "normal": {"color": "green", "index": 1}}}],
               overrides=[bg_color("etat")]))
y += 11
p.append(table("Anomalies sur la période", f"""SELECT timestamp AS mesure, sensor_id AS site, pm2_5, pm10, no2, o3,
    anomaly_rules AS regles FROM air_quality_measurements
    WHERE is_anomaly AND $__timeFilter(timestamp) AND {SITE} ORDER BY timestamp DESC LIMIT 200""",
               0, y, w=14, h=9, desc="200 plus récentes."))
p.append({"id": nid(), "type": "barchart", "title": "Taux d'anomalies par site sur la période (%)", "datasource": PG,
          "gridPos": {"x": 14, "y": y, "w": 10, "h": 9},
          "targets": [target(f"""SELECT sensor_id AS site, ROUND(100 * AVG(is_anomaly::int)::numeric, 1) AS anomalies_pct
              FROM air_quality_measurements WHERE $__timeFilter(timestamp) AND {SITE}
              GROUP BY sensor_id ORDER BY 2 DESC""")],
          "fieldConfig": {"defaults": {"unit": "percent", "thresholds": steps(("green", None), ("orange", 5), ("red", 15)),
                                       "color": {"mode": "thresholds"}}, "overrides": []},
          "options": {"orientation": "horizontal", "xField": "site", "showValue": "always"}})

site_var = {"name": "site", "label": "Site", "type": "query", "datasource": PG,
            "query": "SELECT DISTINCT sensor_id FROM air_quality_measurements ORDER BY 1",
            "definition": "SELECT DISTINCT sensor_id FROM air_quality_measurements ORDER BY 1",
            "multi": True, "includeAll": True, "refresh": 2, "sort": 1,
            "current": {"selected": True, "text": ["All"], "value": ["$__all"]}}
d1 = dashboard("aq-temps-reel", "AQ - Qualite de l'air en temps reel", ["airquality", "temps-reel"], p,
               "now-6h", "30s", [site_var],
               "Surveillance en temps réel des 10 sites : niveaux par polluant, seuils OMS, carte et anomalies.")

# ======================================================================
# 2) Performance des modèles
# ======================================================================
_id[0] = 0
R = "model_training_runs"
p = [
    stat("Version en production", f"""SELECT 'v' || deployed_version AS version FROM {R}
         WHERE promoted ORDER BY trained_at DESC LIMIT 1""", 0, 0, decimals=0, color="none", fields="/^version$/",
         desc="Dernière version promue par le DAG (alias MLflow 'production')."),
    stat("F1 du modèle en production", f"""SELECT f1 FROM {R} WHERE promoted ORDER BY trained_at DESC LIMIT 1""",
         6, 0, decimals=3, thr=steps(("red", None), ("orange", 0.7), ("green", 0.85)),
         desc="F1 mesuré sur le jeu de test (20 %) au moment de l'entraînement."),
    stat("Entraînements sur la période", f"SELECT COUNT(*) AS entrainements FROM {R} WHERE $__timeFilter(trained_at)",
         12, 0, decimals=0),
    stat("Promotions sur la période", f"SELECT COUNT(*) FILTER (WHERE promoted) AS promotions FROM {R} WHERE $__timeFilter(trained_at)",
         18, 0, decimals=0),
    ts("Métriques du challenger à chaque entraînement", f"""SELECT trained_at AS time, f1, precision_score AS precision,
       recall AS rappel, roc_auc, accuracy FROM {R} WHERE $__timeFilter(trained_at) ORDER BY 1""",
       0, 4, unit="percentunit", decimals=3, minv=0, maxv=1,
       desc="Mesurées sur 20 % des données du jour (split stratifié)."),
    ts("Challenger vs champion (F1)", f"""SELECT trained_at AS time, f1 AS challenger, champion_f1 AS champion
       FROM {R} WHERE $__timeFilter(trained_at) ORDER BY 1""",
       12, 4, unit="percentunit", decimals=3,
       desc="Le challenger n'est promu que s'il dépasse le F1 du champion (opérateur MLflowChampionChallengerOperator)."),
    table("Historique des entraînements", f"""SELECT trained_at AS date, mlflow_run_id AS run_mlflow, n_rows AS lignes,
          ROUND(f1::numeric, 4) AS f1, ROUND(precision_score::numeric, 4) AS precision,
          ROUND(recall::numeric, 4) AS rappel, ROUND(roc_auc::numeric, 4) AS roc_auc,
          champion_version AS champion, ROUND(champion_f1::numeric, 4) AS f1_champion,
          promoted::text AS promu, deployed_version AS version_deployee
          FROM {R} WHERE $__timeFilter(trained_at) ORDER BY trained_at DESC""",
          0, 12, w=24, h=8, mappings=STATE_MAP, overrides=[bg_color("promu")]),
    row("Dérive des données (data drift)", 20),
    {"id": nid(), "type": "bargauge", "title": "Dérive : écart de la moyenne des dernières 24 h vs les 7 jours précédents",
     "datasource": PG, "gridPos": {"x": 0, "y": 21, "w": 12, "h": 8},
     "description": "|moyenne 24 h − moyenne de référence| / écart-type de référence, par feature du modèle. "
                    "Orange ≥ 0,5 écart-type, rouge ≥ 1 : la distribution d'entrée s'éloigne de celle d'entraînement.",
     "targets": [target("""WITH ref AS (
            SELECT AVG(pm2_5) a1, STDDEV(pm2_5) s1, AVG(pm10) a2, STDDEV(pm10) s2, AVG(no2) a3, STDDEV(no2) s3,
                   AVG(o3) a4, STDDEV(o3) s4, AVG(temperature) a5, STDDEV(temperature) s5,
                   AVG(humidity) a6, STDDEV(humidity) s6
            FROM air_quality_measurements
            WHERE timestamp BETWEEN (NOW() AT TIME ZONE 'UTC') - INTERVAL '8 days'
                                AND (NOW() AT TIME ZONE 'UTC') - INTERVAL '1 day'),
         cur AS (
            SELECT AVG(pm2_5) a1, AVG(pm10) a2, AVG(no2) a3, AVG(o3) a4, AVG(temperature) a5, AVG(humidity) a6
            FROM air_quality_measurements WHERE timestamp > (NOW() AT TIME ZONE 'UTC') - INTERVAL '1 day')
         SELECT ABS(cur.a1 - ref.a1) / NULLIF(ref.s1, 0) AS pm2_5, ABS(cur.a2 - ref.a2) / NULLIF(ref.s2, 0) AS pm10,
                ABS(cur.a3 - ref.a3) / NULLIF(ref.s3, 0) AS no2, ABS(cur.a4 - ref.a4) / NULLIF(ref.s4, 0) AS o3,
                ABS(cur.a5 - ref.a5) / NULLIF(ref.s5, 0) AS temperature,
                ABS(cur.a6 - ref.a6) / NULLIF(ref.s6, 0) AS humidity
         FROM cur, ref""")],
     "fieldConfig": {"defaults": {"decimals": 2, "min": 0, "max": 2,
                                  "thresholds": steps(("green", None), ("orange", 0.5), ("red", 1))},
                     "overrides": []},
     "options": {"orientation": "horizontal", "displayMode": "gradient", "showUnfilled": True,
                 "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}}},
    ts("Moyenne journalière des features (écarts-types par rapport à la période)", """WITH s AS (
            SELECT AVG(pm2_5) a1, STDDEV(pm2_5) s1, AVG(pm10) a2, STDDEV(pm10) s2, AVG(no2) a3, STDDEV(no2) s3,
                   AVG(o3) a4, STDDEV(o3) s4
            FROM air_quality_measurements WHERE $__timeFilter(timestamp))
         SELECT date_trunc('day', m.timestamp) AS time,
                (AVG(m.pm2_5) - s.a1) / NULLIF(s.s1, 0) AS pm2_5, (AVG(m.pm10) - s.a2) / NULLIF(s.s2, 0) AS pm10,
                (AVG(m.no2) - s.a3) / NULLIF(s.s3, 0) AS no2, (AVG(m.o3) - s.a4) / NULLIF(s.s4, 0) AS o3
         FROM air_quality_measurements m, s WHERE $__timeFilter(m.timestamp)
         GROUP BY 1, s.a1, s.s1, s.a2, s.s2, s.a3, s.s3, s.a4, s.s4 ORDER BY 1""",
       12, 21, decimals=2, desc="0 = moyenne de la période ; une courbe qui s'écarte durablement signale une dérive."),
    ts("Taux d'anomalies par jour (dérive de l'étiquette)", """SELECT date_trunc('day', timestamp) AS time,
       AVG(is_anomaly::int) AS taux_anomalies FROM air_quality_measurements
       WHERE $__timeFilter(timestamp) GROUP BY 1 ORDER BY 1""",
       0, 29, w=24, h=7, unit="percentunit", decimals=1, bars=True,
       desc="Si la proportion d'anomalies change fortement, le modèle entraîné sur l'ancienne répartition peut se dégrader."),
]
d2 = dashboard("aq-performance-ml", "AQ - Performance des modeles", ["airquality", "mlops", "mlflow"], p,
               "now-30d", "5m", desc="Métriques des entraînements quotidiens, champion/challenger et dérive des données.")

# ======================================================================
# 3) Métriques DataOps
# ======================================================================
_id[0] = 0
DAGS = "dag_id IN ('eayy_etl_spark_pg','eayy_backfill_historique','daily_air_quality_pipeline','catalog_metadata_ingestion')"
p = [
    stat("Taux de succès des runs", f"""SELECT 100.0 * COUNT(*) FILTER (WHERE state = 'success')
         / NULLIF(COUNT(*) FILTER (WHERE state IN ('success','failed')), 0) AS succes
         FROM aq_run_metrics WHERE {DAGS} AND $__timeFilter(start_date)""",
         0, 0, unit="percent", ds=AF, thr=steps(("red", None), ("orange", 90), ("green", 98)),
         desc="Runs terminés en succès / runs terminés, tous DAGs du projet, sur la période."),
    stat("Runs en échec", f"""SELECT COUNT(*) AS echecs FROM aq_run_metrics WHERE {DAGS} AND state = 'failed'
         AND $__timeFilter(start_date)""", 6, 0, decimals=0, ds=AF,
         thr=steps(("green", None), ("orange", 1), ("red", 5))),
    stat("Durée moyenne d'un lot ETL Spark", """SELECT AVG(EXTRACT(EPOCH FROM (end_date - start_date))) AS duree_s
         FROM aq_run_metrics WHERE dag_id = 'eayy_etl_spark_pg' AND state = 'success' AND $__timeFilter(start_date)""",
         12, 0, unit="s", decimals=0, ds=AF, thr=steps(("green", None), ("orange", 300), ("red", 540)),
         desc="Orange au-delà de 5 min, rouge au-delà de 9 min : l'ETL tourne toutes les 10 min."),
    stat("Latence d'ingestion (mesure → PostgreSQL)", """SELECT AVG(EXTRACT(EPOCH FROM (processed_at - timestamp))) / 60 AS latence_min
         FROM air_quality_measurements WHERE status = 'active' AND processed_at > (NOW() AT TIME ZONE 'UTC') - INTERVAL '1 hour'""",
         18, 0, unit="m", decimals=1, thr=steps(("green", None), ("orange", 15), ("red", 30)),
         desc="Délai moyen entre l'horodatage de la mesure et son écriture en base, sur la dernière heure."),
    ts("Durée des runs par DAG", f"""SELECT start_date AS time, dag_id AS metric,
       EXTRACT(EPOCH FROM (end_date - start_date)) AS value FROM aq_run_metrics
       WHERE {DAGS} AND end_date IS NOT NULL AND $__timeFilter(start_date) ORDER BY 1""",
       0, 4, unit="s", ds=AF, desc="Temps de traitement de bout en bout de chaque exécution."),
    ts("Débit : mesures écrites en base par heure", """SELECT date_trunc('hour', processed_at) AS time,
       COUNT(*) AS mesures, COUNT(*) FILTER (WHERE is_anomaly) AS anomalies
       FROM air_quality_measurements WHERE status = 'active' AND $__timeFilter(processed_at) GROUP BY 1 ORDER BY 1""",
       12, 4, bars=True, decimals=0),
    table("Runs par DAG sur la période", f"""SELECT dag_id AS dag,
          COUNT(*) FILTER (WHERE state = 'success') AS succes, COUNT(*) FILTER (WHERE state = 'failed') AS echecs,
          COUNT(*) FILTER (WHERE state IN ('running','queued')) AS en_cours,
          ROUND(100.0 * COUNT(*) FILTER (WHERE state = 'success')
                / NULLIF(COUNT(*) FILTER (WHERE state IN ('success','failed')), 0), 1) AS succes_pct,
          ROUND(AVG(EXTRACT(EPOCH FROM (end_date - start_date)))::numeric, 1) AS duree_moy_s,
          ROUND((PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (end_date - start_date))))::numeric, 1)
              AS duree_p95_s,
          MAX(start_date) AS dernier_run
          FROM aq_run_metrics WHERE {DAGS} AND $__timeFilter(start_date) GROUP BY dag_id ORDER BY dag_id""",
          0, 12, w=24, h=7, ds=AF),
    table("Durée par tâche", f"""SELECT dag_id AS dag, task_id AS tache, COUNT(*) AS executions,
          ROUND(AVG(duration)::numeric, 1) AS duree_moy_s, ROUND(MAX(duration)::numeric, 1) AS duree_max_s,
          COUNT(*) FILTER (WHERE state = 'failed') AS echecs,
          SUM(retries) AS reprises
          FROM aq_task_metrics WHERE {DAGS} AND $__timeFilter(start_date)
          GROUP BY dag_id, task_id ORDER BY duree_moy_s DESC NULLS LAST""",
          0, 19, w=14, h=10, ds=AF),
    table("Derniers échecs de tâches", f"""SELECT end_date AS date, dag_id AS dag, task_id AS tache, state AS etat,
          try_number AS tentative, run_id FROM aq_task_metrics
          WHERE {DAGS} AND state IN ('failed','upstream_failed','up_for_retry') AND $__timeFilter(start_date)
          ORDER BY end_date DESC NULLS LAST LIMIT 30""",
          14, 19, w=10, h=10, ds=AF, mappings=STATE_MAP, overrides=[bg_color("etat")]),
    ts("Qualité des lots ETL : validité et lignes rejetées", """SELECT MIN(batch_time) AS time,
       100.0 * SUM(clean_count) / NULLIF(SUM(raw_count), 0) AS validite_pct,
       SUM(raw_count - clean_count) AS lignes_rejetees
       FROM data_quality_metrics WHERE $__timeFilter(batch_time) GROUP BY batch_id ORDER BY 1""",
       0, 29, w=24, h=7, decimals=1),
    table("Runs terminés par jour UTC", f"""SELECT day, dag_id, finished, success_pct, failure_pct, retries
          FROM aq_daily_runs WHERE {DAGS} AND day BETWEEN ($__timeFrom()::timestamptz AT TIME ZONE 'UTC')::date
          AND ($__timeTo()::timestamptz AT TIME ZONE 'UTC')::date ORDER BY day DESC, dag_id""",
          0, 36, w=13, h=8, ds=AF),
    table("Streaming par jour UTC (latences en secondes)", """SELECT day, inserted_rows, anomalies,
          avg_latency_s, p95_latency_s FROM gold.aq_daily_stream
          WHERE day BETWEEN ($__timeFrom()::timestamptz AT TIME ZONE 'UTC')::date
          AND ($__timeTo()::timestamptz AT TIME ZONE 'UTC')::date ORDER BY day DESC""",
          13, 36, w=11, h=8, ds=PG),
]
d3 = dashboard("aq-dataops", "AQ - Metriques DataOps", ["airquality", "dataops", "airflow"], p, "now-24h", "1m",
               desc="Temps de traitement et succès des pipelines Airflow, débit et latence d'ingestion.")

for name, d in [("aq_temps_reel.json", d1), ("aq_performance_ml.json", d2), ("aq_dataops.json", d3)]:
    with open(f"{OUT}/{name}", "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=2)
    print(name, len(d["panels"]), "panneaux")
