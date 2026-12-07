# Sandbox 2 — XGBoost (détection d'anomalies supervisée)

Sandbox isolée (Docker) qui entraîne un `XGBClassifier` sur le jeu de données historique
partagé (`data/historical/openaq_history.csv`, monté en lecture seule) et produit :

- `models/xgboost_anomaly.joblib` : le modèle candidat ;
- `reports/xgboost_anomaly_<horodatage>.json` : paramètres et métriques, lus par
  `src/ml/evaluate_champion.py`.

## Lancer

```bash
cd src/sandboxes/sandbox_xgboost
docker compose up --build
```

Puis, à la racine du dépôt :

```bash
python src/ml/evaluate_champion.py --compare-only            # classement des sandboxes
python src/ml/evaluate_champion.py --promote sandbox_xgboost # copie vers models/production/
```

## Modèle

| Paramètre | Valeur |
|---|---|
| Features | `pm2_5, pm10, no2, o3, temperature, humidity` |
| Découpage | chronologique, 80 % / 20 % (2 304 / 576 lignes) |
| `n_estimators` / `max_depth` / `learning_rate` | 120 / 4 / 0,05 |
| Déséquilibre | `scale_pos_weight` = nb normaux / nb anomalies (≈ 5 % d'anomalies) |
| Seuil de décision | probabilité > 0,5 |

## Résultats (run du 07/12/2026, modèle en production)

| Accuracy | Précision | Rappel | F1 | ROC-AUC | Latence / prédiction |
|---|---|---|---|---|---|
| 0,998 | 1,000 | 0,972 | 0,986 | 1,000 | 0,003 ms |

Le rapport précédent (29/11 : F1 0,938, ROC-AUC 0,974) avait été produit avant la version
actuelle du jeu de données : il n'était donc pas comparable aux runs Isolation Forest du
06/12. Le modèle a été réentraîné et re-promu sur le même jeu que les autres sandboxes.

## Pourquoi le score est presque parfait

Les étiquettes `is_anomaly` ne sont pas des anomalies observées : `data_loader.py` les
**dérive de seuils** sur les mêmes colonnes que le modèle reçoit en entrée :

```python
is_anomaly = (pm2_5 > 35) | (pm10 > 50) | (no2 > 90)   # + 3 % de pics pm2_5 x 3,2 injectés
```

Le modèle réapprend donc surtout cette règle. Vérification (même découpage, mêmes
hyperparamètres) :

| Variante | F1 | Précision | Rappel | ROC-AUC |
|---|---|---|---|---|
| XGBoost, 6 features (sandbox) | 0,986 | 1,000 | 0,972 | 1,000 |
| XGBoost **sans** `pm2_5`, `pm10`, `no2` | 0,153 | 0,094 | 0,417 | 0,601 |
| Règle OMS seule (sans ML) | 0,892 | — | — | — |

Lecture :

- sans les colonnes qui définissent l'étiquette, le modèle ne prédit presque plus rien :
  le score élevé vient de la construction des étiquettes, pas d'une capacité à généraliser ;
- le modèle fait tout de même mieux que la règle seule (0,986 contre 0,892), car il
  reconnaît aussi les pics injectés qui restent sous les seuils.

Pour une évaluation réaliste, il faudrait des anomalies étiquetées indépendamment des
seuils (incidents réels, annotation manuelle) ou une tâche sans fuite d'étiquette,
comme la prédiction du niveau de pollution à H+1.
