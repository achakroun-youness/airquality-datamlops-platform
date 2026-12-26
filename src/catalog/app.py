"""
Interface web du Data Catalog (AQ-24).

Lit les tables `catalog_*` remplies par `src/catalog/ingestion.py` (DAG
`catalog_metadata_ingestion`) et affiche :

    /                    jeux de données (type, lignes, fraîcheur, complétude, statut)
    /dataset/{name}      fiche : colonnes, complétude par colonne, lignée amont/aval, historique
    /lignee              graphe de lignée (SVG généré côté serveur)
    /capteurs            capteurs déclarés et observés, avec leur position
    /api/...             mêmes informations en JSON

Pages HTML générées sans dépendance externe (pas de CDN) : la démo fonctionne hors ligne.
Lancement local : uvicorn app:app --port 8090 (variables POSTGRES_* requises).
"""
from __future__ import annotations

import html
import os
from collections import defaultdict
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from sqlalchemy import create_engine, text

app = FastAPI(title="Data Catalog — Qualité de l'air", version="1.0.0")

_ENGINE = None


def engine():
    global _ENGINE
    if _ENGINE is None:
        url = "postgresql+psycopg2://{u}:{p}@{h}:{port}/{db}".format(
            u=os.environ["POSTGRES_USER"],
            p=os.environ["POSTGRES_PASSWORD"],
            h=os.getenv("POSTGRES_HOST", "postgres_db"),
            port=os.getenv("POSTGRES_PORT", "5432"),
            db=os.environ["POSTGRES_DB"],
        )
        _ENGINE = create_engine(url, pool_pre_ping=True)
    return _ENGINE


def query(sql: str, **params) -> list[dict]:
    with engine().connect() as conn:
        exists = conn.execute(text("SELECT to_regclass('public.catalog_datasets')")).scalar()
        if not exists:
            return []
        return [dict(r._mapping) for r in conn.execute(text(sql), params)]


# ---------------------------------------------------------------------------
# Mise en forme
# ---------------------------------------------------------------------------
KIND_LABELS = {
    "api_source": ("Source API", "#e8f1fb"),
    "kafka_topic": ("Topic Kafka", "#fdf0dc"),
    "pg_table": ("Table PostgreSQL", "#e6f4ea"),
    "ml_model": ("Modèle MLflow", "#f3e8fd"),
    "file": ("Fichier", "#f1f3f4"),
    "service": ("Service", "#e0f2f1"),
}
STATUS_COLORS = {
    "OK": "#1e8e3e", "WARNING": "#e37400", "CRITICAL": "#d93025",
    "ABSENT": "#d93025", "INCONNU": "#80868b", "DÉCLARÉ": "#5f6368",
    "SUCCESS": "#1e8e3e", "FAILED": "#d93025", "RUNNING": "#1a73e8", "QUEUED": "#1a73e8",
}
JOB_COLORS = {"success": "#1e8e3e", "failed": "#d93025", "running": "#1a73e8", "queued": "#1a73e8"}
SENSOR_COLORS = {"ACTIF": "#1e8e3e", "SILENCIEUX": "#e37400", "JAMAIS_VU": "#80868b"}

e = html.escape


def badge(status: str | None) -> str:
    status = status or "INCONNU"
    color = STATUS_COLORS.get(status, SENSOR_COLORS.get(status, "#80868b"))
    return f'<span class="badge" style="background:{color}">{e(status)}</span>'


def kind_badge(kind: str | None) -> str:
    label, color = KIND_LABELS.get(kind or "", (kind or "?", "#f1f3f4"))
    return f'<span class="kind" style="background:{color}">{e(label)}</span>'


def fmt_int(v) -> str:
    return "—" if v is None else f"{int(v):,}".replace(",", " ")


def fmt_pct(v) -> str:
    return "—" if v is None else f"{100 * float(v):.1f} %"


def fmt_minutes(v) -> str:
    if v is None:
        return "—"
    v = float(v)
    if v < 60:
        return f"{v:.0f} min"
    if v < 48 * 60:
        return f"{v / 60:.1f} h"
    return f"{v / 1440:.1f} j"


def fmt_dt(v) -> str:
    return "—" if v is None else v.strftime("%d/%m/%Y %H:%M") + " UTC"


def bar(v, judged: bool = True) -> str:
    """Barre de complétude ; `judged=False` pour une colonne facultative (couleur neutre)."""
    if v is None:
        return "—"
    pct = max(0.0, min(100.0, 100 * float(v)))
    color = ("#1e8e3e" if pct >= 95 else "#e37400" if pct >= 80 else "#d93025") if judged else "#8ab4f8"
    return (f'<div class="bar"><div style="width:{pct:.1f}%;background:{color}"></div></div>'
            f'<span class="small">{pct:.1f} %</span>')


CSS = """
body{font-family:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;margin:0;color:#202124;background:#f8f9fa}
header{background:#174ea6;color:#fff;padding:14px 28px;display:flex;align-items:center;gap:28px}
header h1{font-size:19px;margin:0;font-weight:600}
header a{color:#d2e3fc;text-decoration:none;font-size:15px}header a:hover{color:#fff}
main{padding:22px 28px;max-width:1400px}
h2{font-size:18px;margin:26px 0 10px}
.cards{display:flex;gap:14px;flex-wrap:wrap}
.card{background:#fff;border:1px solid #dadce0;border-radius:8px;padding:12px 18px;min-width:130px}
.card .v{font-size:26px;font-weight:600}.card .l{color:#5f6368;font-size:13px}
table{border-collapse:collapse;width:100%;background:#fff;border:1px solid #dadce0;border-radius:8px}
th,td{padding:8px 10px;border-bottom:1px solid #eceff1;text-align:left;font-size:14px;vertical-align:top}
th{background:#f1f3f4;font-weight:600;color:#3c4043}
td.num{text-align:right;font-variant-numeric:tabular-nums}
a{color:#1a73e8}
.badge{color:#fff;border-radius:10px;padding:2px 9px;font-size:12px;font-weight:600}
.kind{border-radius:4px;padding:2px 7px;font-size:12px;color:#3c4043;border:1px solid #dadce0;white-space:nowrap}
td.nw{white-space:nowrap}
.bar{display:inline-block;width:90px;height:8px;background:#eceff1;border-radius:4px;margin-right:6px;vertical-align:middle}
.bar div{height:8px;border-radius:4px}
.small{color:#5f6368;font-size:12px}
.desc{background:#fff;border:1px solid #dadce0;border-radius:8px;padding:12px 16px;line-height:1.5}
.filters a{margin-right:10px;font-size:14px}
form input{padding:6px 10px;border:1px solid #dadce0;border-radius:6px;width:260px}
.svgbox{background:#fff;border:1px solid #dadce0;border-radius:8px;overflow:auto}
.legend span{margin-right:16px;font-size:13px}
"""


def page(title: str, body: str) -> HTMLResponse:
    return HTMLResponse(f"""<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{e(title)} — Data Catalog</title><style>{CSS}</style></head><body>
<header><h1>Data Catalog · Qualité de l'air</h1>
<a href="/">Jeux de données</a><a href="/lignee">Lignée</a><a href="/capteurs">Capteurs</a>
<a href="/docs">API</a></header><main>{body}</main></body></html>""")


EMPTY = ('<div class="desc">Le catalogue est vide : lancez le DAG Airflow '
         '<b>catalog_metadata_ingestion</b> (ou <code>python -m src.catalog.ingestion</code>).</div>')


# ---------------------------------------------------------------------------
# Pages
# ---------------------------------------------------------------------------
@app.get("/health")
def health():
    return {"status": "ok", "datasets": len(query("SELECT name FROM catalog_datasets"))}


@app.get("/", response_class=HTMLResponse)
def index(kind: str | None = None, q: str | None = None):
    rows = query("SELECT * FROM catalog_datasets ORDER BY kind, name")
    if not rows:
        return page("Jeux de données", EMPTY)

    ingested = max((r["ingested_at"] for r in rows if r["ingested_at"]), default=None)
    counts = defaultdict(int)
    for r in rows:
        counts[r["quality_status"]] += 1
    cards = [("Jeux de données", len(rows)),
             ("Découverts automatiquement", sum(1 for r in rows if r["discovered"])),
             ("Statut OK", counts["OK"]),
             ("À surveiller", counts["WARNING"] + counts["CRITICAL"] + counts["ABSENT"])]
    html_cards = "".join(f'<div class="card"><div class="v">{v}</div><div class="l">{e(l)}</div></div>'
                         for l, v in cards)

    shown = [r for r in rows if (not kind or r["kind"] == kind)
             and (not q or q.lower() in (r["name"] + " " + (r["description"] or "")).lower())]
    filters = " ".join(f'<a href="/?kind={k}">{e(v[0])}</a>' for k, v in KIND_LABELS.items())
    lines = "".join(f"""<tr>
<td><a href="/dataset/{e(r['name'])}"><b>{e(r['name'])}</b></a><div class="small">{e(r['description'] or '')}</div></td>
<td>{kind_badge(r['kind'])}<div class="small">{e(r['system'] or '')}</div></td>
<td>{e(r['owner'] or '—')}</td>
<td class="num">{fmt_int(r['row_count'])}</td>
<td>{fmt_minutes(r['freshness_minutes'])}<div class="small">seuil {fmt_minutes(r['freshness_threshold_minutes'])}</div></td>
<td class="nw">{bar(r['completeness'])}</td>
<td>{badge(r['quality_status'])}</td></tr>""" for r in shown)

    body = f"""<div class="cards">{html_cards}</div>
<p class="small">Dernière ingestion : {fmt_dt(ingested)} · statut calculé à partir de la fraîcheur
(dernière donnée vs seuil) et de la complétude des colonnes critiques (alerte &lt; 95 %, critique &lt; 80 %).</p>
<form><input name="q" placeholder="Rechercher un jeu de données…" value="{e(q or '')}"></form>
<p class="filters"><a href="/">Tous</a> {filters}</p>
<table><tr><th>Jeu de données</th><th>Type</th><th>Producteur</th><th>Lignes / messages</th>
<th>Fraîcheur</th><th>Complétude</th><th>Statut</th></tr>{lines}</table>"""
    return page("Jeux de données", body)


@app.get("/dataset/{name}", response_class=HTMLResponse)
def dataset(name: str):
    rows = query("SELECT * FROM catalog_datasets WHERE name = :n", n=name)
    if not rows:
        raise HTTPException(404, f"Jeu de données inconnu : {name}")
    d = rows[0]
    cols = query("SELECT * FROM catalog_columns WHERE dataset_name = :n ORDER BY ordinal", n=name)
    up = query("SELECT * FROM catalog_lineage WHERE target = :n ORDER BY source", n=name)
    down = query("SELECT * FROM catalog_lineage WHERE source = :n ORDER BY target", n=name)
    hist = query("SELECT * FROM catalog_quality_history WHERE dataset_name = :n "
                 "ORDER BY measured_at DESC LIMIT 24", n=name)

    def lineage_rows(items, key):
        if not items:
            return '<tr><td colspan="4" class="small">Aucun</td></tr>'
        return "".join(f"""<tr><td><a href="/dataset/{e(i[key])}">{e(i[key])}</a></td>
<td>{e(i['transformation'] or '')}</td><td><code>{e(i['job'] or '')}</code></td>
<td>{badge((i['job_last_state'] or 'INCONNU').upper()) if i['job_last_state'] else '—'}
<div class="small">{fmt_dt(i['job_last_run_at'])}</div></td></tr>""" for i in items)

    col_rows = "".join(f"""<tr><td>{c['ordinal']}</td><td><b>{e(c['column_name'])}</b>
{' <span class="kind">critique</span>' if c['is_critical'] else ''}</td>
<td>{e(c['data_type'])}</td><td>{'oui' if c['is_nullable'] else 'non'}</td>
<td class="nw">{bar(c['completeness'], judged=c['is_critical'] or not c['is_nullable'])}</td></tr>""" for c in cols) or '<tr><td colspan="5" class="small">Pas de colonnes (jeu non tabulaire ou non découvert)</td></tr>'

    hist_rows = "".join(f"""<tr><td>{fmt_dt(h['measured_at'])}</td><td class="num">{fmt_int(h['row_count'])}</td>
<td>{fmt_pct(h['completeness'])}</td><td>{fmt_minutes(h['freshness_minutes'])}</td>
<td>{badge(h['quality_status'])}</td></tr>""" for h in hist) or '<tr><td colspan="5" class="small">Aucun historique</td></tr>'

    body = f"""<h2>{e(d['name'])} {badge(d['quality_status'])}</h2>
<div class="desc">{kind_badge(d['kind'])} &nbsp; <b>Système :</b> {e(d['system'] or '—')} &nbsp;
<b>Producteur :</b> {e(d['owner'] or '—')}<br>{e(d['description'] or '')}<br>
<span class="small">Emplacement : {e(d['location'] or '—')} · {e(d['details'] or '')}</span></div>
<div class="cards" style="margin-top:14px">
<div class="card"><div class="v">{fmt_int(d['row_count'])}</div><div class="l">lignes / messages</div></div>
<div class="card"><div class="v">{fmt_minutes(d['freshness_minutes'])}</div><div class="l">depuis la dernière donnée (seuil {fmt_minutes(d['freshness_threshold_minutes'])})</div></div>
<div class="card"><div class="v">{fmt_pct(d['completeness'])}</div><div class="l">complétude</div></div>
<div class="card"><div class="v">{fmt_dt(d['last_data_at'])[:16]}</div><div class="l">dernière donnée</div></div></div>
<h2>Lignée amont (d'où viennent les données)</h2>
<table><tr><th>Source</th><th>Transformation</th><th>Job</th><th>Dernier run</th></tr>{lineage_rows(up, 'source')}</table>
<h2>Lignée aval (qui utilise ces données)</h2>
<table><tr><th>Cible</th><th>Transformation</th><th>Job</th><th>Dernier run</th></tr>{lineage_rows(down, 'target')}</table>
<h2>Colonnes</h2>
<table><tr><th>#</th><th>Colonne</th><th>Type</th><th>Nullable</th><th>Complétude</th></tr>{col_rows}</table>
<h2>Historique de qualité (24 dernières ingestions)</h2>
<table><tr><th>Mesuré le</th><th>Lignes</th><th>Complétude</th><th>Fraîcheur</th><th>Statut</th></tr>{hist_rows}</table>"""
    return page(d["name"], body)


def lineage_svg(nodes: dict[str, dict], edges: list[dict]) -> str:
    """Graphe en couches : chaque nœud est placé à droite de toutes ses sources."""
    preds = defaultdict(set)
    for ed in edges:
        preds[ed["target"]].add(ed["source"])
    depth: dict[str, int] = {}

    def level(n: str, seen=()) -> int:
        if n in depth:
            return depth[n]
        if n in seen:  # cycle : on coupe
            return 0
        depth[n] = 0 if not preds[n] else 1 + max(level(p, seen + (n,)) for p in preds[n])
        return depth[n]

    names = sorted({ed["source"] for ed in edges} | {ed["target"] for ed in edges})
    for n in names:
        level(n)
    columns = defaultdict(list)
    for n in names:
        columns[depth[n]].append(n)

    W, H, GX, GY, PAD = 215, 50, 62, 22, 16
    pos = {}
    for d, col in columns.items():
        col.sort(key=lambda n: (nodes.get(n, {}).get("kind") or "", n))
        for i, n in enumerate(col):
            pos[n] = (PAD + d * (W + GX), PAD + i * (H + GY))
    width = PAD * 2 + (max(columns) + 1) * (W + GX) - GX
    height = PAD * 2 + max(len(c) for c in columns.values()) * (H + GY) - GY

    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
             f'font-family="system-ui,Segoe UI,sans-serif">',
             '<defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" '
             'markerHeight="7" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#5f6368"/></marker></defs>']
    for ed in edges:
        (x1, y1), (x2, y2) = pos[ed["source"]], pos[ed["target"]]
        x1, y1, x2, y2 = x1 + W, y1 + H / 2, x2, y2 + H / 2
        color = JOB_COLORS.get(ed["job_last_state"] or "", "#9aa0a6")
        dash = "" if ed["valid"] else ' stroke-dasharray="5,4"'
        mid = (x1 + x2) / 2
        tip = f"{ed['source']} → {ed['target']}\n{ed['transformation'] or ''}\njob : {ed['job'] or ''}"
        if ed["job_last_state"]:
            tip += f" (dernier run : {ed['job_last_state']})"
        parts.append(f'<path d="M{x1},{y1} C{mid},{y1} {mid},{y2} {x2 - 2},{y2}" fill="none" '
                     f'stroke="{color}" stroke-width="1.8"{dash} marker-end="url(#arrow)">'
                     f'<title>{e(tip)}</title></path>')
    for n in names:
        x, y = pos[n]
        info = nodes.get(n, {})
        label, fill = KIND_LABELS.get(info.get("kind") or "", ("?", "#ffffff"))
        stroke = STATUS_COLORS.get(info.get("quality_status") or "INCONNU", "#80868b")
        short = n.split(".", 1)[-1]
        short = short if len(short) <= 26 else short[:25] + "…"
        parts.append(f'<a href="/dataset/{e(n)}"><g><title>{e(n)} — {e(info.get("quality_status") or "INCONNU")}</title>'
                     f'<rect x="{x}" y="{y}" width="{W}" height="{H}" rx="8" fill="{fill}" '
                     f'stroke="{stroke}" stroke-width="2.2"/>'
                     f'<text x="{x + 12}" y="{y + 21}" font-size="14" font-weight="600" fill="#202124">{e(short)}</text>'
                     f'<text x="{x + 12}" y="{y + 39}" font-size="12" fill="#5f6368">{e(label)} · '
                     f'{e(info.get("quality_status") or "INCONNU")}</text></g></a>')
    parts.append("</svg>")
    return "".join(parts)


@app.get("/lignee", response_class=HTMLResponse)
def lignee():
    edges = query("SELECT * FROM catalog_lineage")
    if not edges:
        return page("Lignée", EMPTY)
    nodes = {r["name"]: r for r in query("SELECT name, kind, quality_status FROM catalog_datasets")}
    legend = " ".join(f'<span><span class="kind" style="background:{c}">{e(l)}</span></span>'
                      for l, c in KIND_LABELS.values())
    body = f"""<h2>Lignée des données</h2>
<p class="small">De gauche à droite : sources → transformations → usages. Bordure = statut de qualité du jeu ;
flèche = transformation, colorée selon le dernier run du job Airflow (vert : succès, rouge : échec,
bleu : en cours, gris : pas un DAG ou jamais exécuté). Survolez une flèche pour voir la transformation,
cliquez sur un nœud pour sa fiche.</p>
<p class="legend">{legend}</p>
<div class="svgbox">{lineage_svg(nodes, edges)}</div>
<h2>Transformations</h2>
<table><tr><th>Source</th><th>Cible</th><th>Transformation</th><th>Job</th><th>Dernier run</th></tr>
{''.join(f'''<tr><td><a href="/dataset/{e(x['source'])}">{e(x['source'])}</a></td>
<td><a href="/dataset/{e(x['target'])}">{e(x['target'])}</a></td><td>{e(x['transformation'] or '')}</td>
<td><code>{e(x['job'] or '')}</code></td><td>{e(x['job_last_state'] or '—')}
<div class="small">{fmt_dt(x['job_last_run_at'])}</div></td></tr>''' for x in sorted(edges, key=lambda x: (x['source'], x['target'])))}
</table>"""
    return page("Lignée", body)


def sensors_svg(rows: list[dict]) -> str:
    """Carte simple : position des capteurs (projection équirectangulaire sur le Maroc)."""
    pts = [r for r in rows if r["latitude"] is not None and r["longitude"] is not None]
    if not pts:
        return ""
    lat0, lat1, lon0, lon1 = 26.5, 36.3, -14.2, -3.0
    W, H = 520, 460

    def xy(lat, lon):
        return (20 + (lon - lon0) / (lon1 - lon0) * (W - 40), 20 + (lat1 - lat) / (lat1 - lat0) * (H - 40))

    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" font-family="system-ui,sans-serif">',
             f'<rect x="0" y="0" width="{W}" height="{H}" fill="#eaf3fb"/>']
    placed: list[tuple[float, float]] = []  # étiquettes déjà posées (anti-chevauchement)
    for r in sorted(pts, key=lambda r: -r["latitude"]):
        x, y = xy(r["latitude"], r["longitude"])
        lx, ly = x + 8, y - 6
        while any(abs(ly - py) < 13 and abs(lx - px) < 150 for px, py in placed):
            ly += 13
        placed.append((lx, ly))
        rate = r["anomaly_rate"] or 0.0
        radius = 6 + 40 * min(rate, 0.3)
        color = SENSOR_COLORS.get(r["status"], "#80868b")
        parts.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{radius:.1f}" fill="#d93025" fill-opacity="0.18"/>'
                     f'<circle cx="{x:.1f}" cy="{y:.1f}" r="5" fill="{color}"><title>{e(r["sensor_id"])} — '
                     f'{fmt_pct(r["anomaly_rate"])} d\'anomalies</title></circle>'
                     f'<text x="{lx:.1f}" y="{ly:.1f}" font-size="11" fill="#202124">{e(r["sensor_id"])}</text>')
    parts.append("</svg>")
    return "".join(parts)


@app.get("/capteurs", response_class=HTMLResponse)
def capteurs():
    rows = query("SELECT * FROM catalog_sensors ORDER BY sensor_id")
    if not rows:
        return page("Capteurs", EMPTY)
    lines = "".join(f"""<tr><td><b>{e(r['sensor_id'])}</b></td><td>{'oui' if r['declared'] else 'non'}</td>
<td class="num">{r['latitude']:.4f}, {r['longitude']:.4f}</td><td>{fmt_dt(r['first_seen'])}</td>
<td>{fmt_dt(r['last_seen'])}</td><td class="num">{fmt_int(r['row_count'])}</td>
<td class="num">{fmt_pct(r['anomaly_rate'])}</td><td>{badge(r['status'])}</td></tr>""" for r in rows)
    body = f"""<h2>Capteurs ({len(rows)})</h2>
<p class="small">Déclarés : liste de collecte (src/etl/collecte_maroc.py). Observés : mesures présentes dans
air_quality_measurements. ACTIF = mesure depuis moins d'une heure. Halo rouge proportionnel au taux d'anomalies.</p>
<div style="display:flex;gap:20px;align-items:flex-start;flex-wrap:wrap">
<div class="svgbox">{sensors_svg(rows)}</div>
<table style="flex:1;min-width:600px"><tr><th>Capteur</th><th>Déclaré</th><th>Position</th><th>Première mesure</th>
<th>Dernière mesure</th><th>Mesures</th><th>Anomalies</th><th>Statut</th></tr>{lines}</table></div>"""
    return page("Capteurs", body)


# ---------------------------------------------------------------------------
# API JSON
# ---------------------------------------------------------------------------
def _json(rows: list[dict]) -> list[dict]:
    return [{k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in r.items()} for r in rows]


@app.get("/api/datasets")
def api_datasets():
    return _json(query("SELECT * FROM catalog_datasets ORDER BY name"))


@app.get("/api/datasets/{name}")
def api_dataset(name: str):
    rows = query("SELECT * FROM catalog_datasets WHERE name = :n", n=name)
    if not rows:
        raise HTTPException(404, f"Jeu de données inconnu : {name}")
    out = _json(rows)[0]
    out["columns"] = _json(query("SELECT * FROM catalog_columns WHERE dataset_name = :n ORDER BY ordinal", n=name))
    out["upstream"] = _json(query("SELECT * FROM catalog_lineage WHERE target = :n", n=name))
    out["downstream"] = _json(query("SELECT * FROM catalog_lineage WHERE source = :n", n=name))
    return out


@app.get("/api/lineage")
def api_lineage():
    return _json(query("SELECT * FROM catalog_lineage ORDER BY source, target"))


@app.get("/api/sensors")
def api_sensors():
    return _json(query("SELECT * FROM catalog_sensors ORDER BY sensor_id"))


# ---------------------------------------------------------------------------
# API Client (alimente le portail Node-RED Dashboard 2.0)
# ---------------------------------------------------------------------------
def _safe_query(table: str, sql: str, **params) -> list[dict]:
    from datetime import date

    with engine().connect() as conn:
        exists = conn.execute(text("SELECT to_regclass(:t)"), {"t": f"public.{table}"}).scalar()
        if not exists:
            return []
        rows = [dict(r._mapping) for r in conn.execute(text(sql), params)]
    return [
        {k: (v.isoformat() if isinstance(v, (datetime, date)) else v) for k, v in r.items()}
        for r in rows
    ]


def _mlflow_production_info() -> dict | None:
    """Recupere la version @production et ses metriques directement depuis l'API REST MLflow."""
    import json
    import urllib.request

    base = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000").rstrip("/")
    model_name = os.getenv("CATALOG_MODEL_NAME", "air_quality_anomaly_model")
    try:
        with urllib.request.urlopen(
            f"{base}/api/2.0/mlflow/registered-models/alias?name={model_name}&alias=production",
            timeout=3,
        ) as resp:
            mv = json.loads(resp.read().decode("utf-8")).get("model_version", {})
        run_id = mv.get("run_id")
        if not run_id:
            return None
        with urllib.request.urlopen(
            f"{base}/api/2.0/mlflow/runs/get?run_id={run_id}",
            timeout=3,
        ) as resp:
            run = json.loads(resp.read().decode("utf-8")).get("run", {})
        data = run.get("data", {})
        metrics = {m["key"]: float(m["value"]) for m in data.get("metrics", [])}
        params = {p["key"]: p["value"] for p in data.get("params", [])}
        tags = {t["key"]: t["value"] for t in data.get("tags", [])}
        return {
            "model_name": model_name,
            "version": mv.get("version"),
            "alias": "production",
            "run_id": run_id,
            "algorithm": tags.get("algorithm") or params.get("algorithm", "xgboost_classifier"),
            "n_rows": int(params["n_rows"]) if "n_rows" in params and str(params["n_rows"]).isdigit() else None,
            "accuracy": metrics.get("accuracy"),
            "f1": metrics.get("f1"),
            "precision_score": metrics.get("precision"),
            "recall": metrics.get("recall"),
            "roc_auc": metrics.get("roc_auc"),
        }
    except Exception:
        return None


def _live_api_health() -> list[dict]:
    """Sonde rapidement la disponibilite des APIs en direct pour Node-RED."""
    import time
    import urllib.error
    import urllib.request

    targets = [
        ("FastAPI", os.getenv("FASTAPI_HEALTH_URL", "http://fastapi_server:8000/health")),
        ("MLflow", f"{os.getenv('MLFLOW_TRACKING_URI', 'http://mlflow:5000').rstrip('/')}/health"),
        ("Grafana", os.getenv("GRAFANA_HEALTH_URL", "http://grafana:3000/api/health")),
        ("Airflow", os.getenv("AIRFLOW_HEALTH_URL", "http://airflow-webserver:8080/health")),
        (
            "Open-Meteo",
            "https://air-quality-api.open-meteo.com/v1/air-quality"
            "?latitude=30.4278&longitude=-9.5981&current=pm2_5",
        ),
    ]
    checked_at = datetime.now(timezone.utc).isoformat()
    results: list[dict] = []
    for name, url in targets:
        start = time.perf_counter()
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=1.5) as resp:
                status = resp.getcode()
                latency = (time.perf_counter() - start) * 1000.0
                results.append(
                    {
                        "service_name": name,
                        "endpoint": url,
                        "is_up": 200 <= status < 400,
                        "http_status": status,
                        "latency_ms": round(latency, 1),
                        "error_message": None,
                        "checked_at": checked_at,
                    }
                )
        except urllib.error.HTTPError as exc:
            latency = (time.perf_counter() - start) * 1000.0
            results.append(
                {
                    "service_name": name,
                    "endpoint": url,
                    "is_up": False,
                    "http_status": exc.code,
                    "latency_ms": round(latency, 1),
                    "error_message": str(exc.reason),
                    "checked_at": checked_at,
                }
            )
        except Exception as exc:
            latency = (time.perf_counter() - start) * 1000.0
            results.append(
                {
                    "service_name": name,
                    "endpoint": url,
                    "is_up": False,
                    "http_status": None,
                    "latency_ms": round(latency, 1),
                    "error_message": str(exc)[:180],
                    "checked_at": checked_at,
                }
            )
    return results


@app.get("/api/client/overview")
def api_client_overview():
    """Synthese complete (Silver + Gold + ML + sante APIs) pour Node-RED."""
    latest_sensors = _safe_query(
        "air_quality_measurements",
        """
        SELECT DISTINCT ON (sensor_id)
            sensor_id, timestamp, latitude, longitude,
            pm2_5, pm10, no2, o3, temperature, humidity,
            is_anomaly, anomaly_rules
        FROM air_quality_measurements
        ORDER BY sensor_id, timestamp DESC
        """,
    )
    daily_grades = _safe_query(
        "gold_air_quality_daily",
        """
        SELECT DISTINCT ON (sensor_id)
            day, sensor_id, total_readings, anomaly_count, anomaly_rate,
            avg_pm2_5, median_pm2_5, max_pm2_5, avg_pm10, max_pm10,
            avg_no2, avg_o3, air_quality_grade
        FROM gold_air_quality_daily
        ORDER BY sensor_id, day DESC
        """,
    )
    grade_by_site = {r["sensor_id"]: r for r in daily_grades}
    for s in latest_sensors:
        g = grade_by_site.get(s["sensor_id"], {})
        s["air_quality_grade"] = g.get("air_quality_grade") or (
            "Critique" if (s.get("pm2_5") or 0) > 55 or (s.get("pm10") or 0) > 100
            else "Mauvais" if (s.get("pm2_5") or 0) > 35 or (s.get("pm10") or 0) > 50
            else "Moyen" if (s.get("pm2_5") or 0) > 15 or (s.get("pm10") or 0) > 30
            else "Bon"
        )
        s["daily_avg_pm2_5"] = g.get("avg_pm2_5")
        s["daily_anomaly_count"] = g.get("anomaly_count", 0)

    training_runs = _safe_query(
        "model_training_runs",
        """
        SELECT trained_at, model_name, algorithm, n_rows, accuracy, f1,
               precision_score, recall, roc_auc, promoted, deployed_version
        FROM model_training_runs
        ORDER BY trained_at DESC
        LIMIT 10
        """,
    )
    ml_production = _mlflow_production_info()
    if ml_production is None and training_runs:
        ml_production = training_runs[0]

    api_health = _live_api_health()
    recent_alerts = _safe_query(
        "platform_alerts",
        """
        SELECT alert_time, source, severity, title, message
        FROM platform_alerts
        ORDER BY alert_time DESC
        LIMIT 8
        """,
    )

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "sensors": latest_sensors,
        "daily_summary": daily_grades,
        "ml_production": ml_production,
        "training_runs": training_runs,
        "api_health": api_health,
        "recent_alerts": recent_alerts,
    }
