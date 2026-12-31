# Rapport technique (LaTeX)

Rapport du projet intégrateur DataOps / MLOps : `main.pdf` (version compilée).

## Structure

- `main.tex` : préambule, couleurs, page de garde, tables des matières et des figures
- `chapitres/` : un fichier par chapitre (projet en bref, introduction, architecture, phases 1 à 4,
  choix techniques, performances, améliorations, conclusion, références, annexe de lancement)
- `figures/` : captures de la plateforme prises le 31 décembre 2026 (GitHub, Airflow, Spark, Adminer,
  MLflow, FastAPI, catalogue, Grafana, portail Node-RED, ntfy) ; un cadre rouge montre l'endroit à
  regarder. Les schémas et les graphiques sont dessinés en TikZ / pgfplots dans les chapitres

## Code couleur

| Couleur | Commande LaTeX | Sens |
| --- | --- | --- |
| Bleu | `\imp{...}`, encadré `cle` | notion importante |
| Vert | `\ok{...}`, encadré `resultat` | résultat obtenu |
| Orange | `\att{...}`, encadré `limite` | limite, point d'attention |
| Rouge | `\crit{...}` | statut critique |

## Compiler

En local (TeX Live avec `texlive-lang-french`, `texlive-latex-extra`, `texlive-pictures`) :

```bash
cd docs/rapport
latexmk -pdf main.tex        # ou : pdflatex main.tex, trois fois
```

Sur Overleaf : *New Project > Upload Project*, envoyer une archive zip du contenu de ce dossier,
compilateur **pdfLaTeX**, document principal `main.tex`.

Les chiffres (scores, latences, durées) viennent des exécutions du 31 décembre 2026. Si les modèles sont
réentraînés, mettre à jour les tableaux des chapitres 5 et 8.
