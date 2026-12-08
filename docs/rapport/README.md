# Rapport technique (LaTeX)

Rapport du projet intégrateur DataOps / MLOps : `main.pdf` (version compilée).

## Structure

- `main.tex` : préambule, page de garde, tables des matières, des figures et des tableaux
- `chapitres/` : un fichier par chapitre (introduction, architecture, phases 1 à 4, choix
  techniques, métriques, améliorations, conclusion, annexe de lancement)
- `figures/` : captures du Data Catalog ; les schémas d'architecture, du DAG et le graphique
  des sandboxes sont dessinés en TikZ / pgfplots dans les chapitres

## Compiler

En local (TeX Live avec `texlive-lang-french`, `texlive-latex-extra`, `texlive-pictures`) :

```bash
cd docs/rapport
pdflatex main.tex && pdflatex main.tex && pdflatex main.tex
```

Sur Overleaf : *New Project > Upload Project*, envoyer `rapport_overleaf.zip` (ou le contenu de
ce dossier), compilateur **pdfLaTeX**, document principal `main.tex`.

Les chiffres (métriques, latences) viennent des exécutions du 8 décembre 2026 décrites au
chapitre 8 ; si les modèles sont réentraînés, mettre à jour les tableaux des chapitres 5 et 8.
