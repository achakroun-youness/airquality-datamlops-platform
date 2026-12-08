"""
Opérateurs Airflow personnalisés pour piloter MLflow (AQ-22).

Trois opérateurs couvrent le cycle de vie d'un modèle dans un DAG :

    MLflowTrainOperator            entraîne un modèle et journalise le run dans MLflow Tracking
    MLflowChampionChallengerOperator compare le challenger au champion du Model Registry
                                     (opérateur de branchement : "Model Improvement?")
    MLflowPromoteModelOperator     enregistre le challenger dans le Registry, lui donne
                                     l'alias de production et prévient l'API FastAPI

La logique ML (quel modèle, quelles features) reste dans le DAG : elle est passée
à MLflowTrainOperator sous forme de fonction. Les opérateurs ne contiennent que la
mécanique MLflow, réutilisable pour n'importe quel modèle scikit-learn compatible.

Exemple :

    train = MLflowTrainOperator(
        task_id="train_model",
        training_callable=entrainer_xgboost,          # path -> {"model", "metrics", "params", "tags"}
        data_path="{{ ti.xcom_pull(task_ids='validate_quality') }}",
        experiment_name="air_quality_anomaly",
        run_name="xgb_{{ ds }}",
    )
    evaluate = MLflowChampionChallengerOperator(
        task_id="evaluate_model", model_name="air_quality_anomaly_model",
        train_task_id="train_model", promote_task_id="deploy_model", skip_task_id="end",
    )
    deploy = MLflowPromoteModelOperator(
        task_id="deploy_model", model_name="air_quality_anomaly_model", train_task_id="train_model",
    )
"""
from __future__ import annotations

import os
from typing import Any, Callable

from airflow.models import BaseOperator
from airflow.operators.branch import BaseBranchOperator

DEFAULT_TRACKING_URI = "http://mlflow:5000"


def _mlflow(tracking_uri: str | None):
    import mlflow

    mlflow.set_tracking_uri(tracking_uri or os.getenv("MLFLOW_TRACKING_URI", DEFAULT_TRACKING_URI))
    return mlflow


class MLflowTrainOperator(BaseOperator):
    """Entraîne un modèle avec `training_callable` et journalise le run dans MLflow Tracking.

    `training_callable(data_path)` doit renvoyer un dictionnaire :
        {"model": estimateur entraîné, "metrics": {nom: float},
         "params": {nom: valeur}, "tags": {nom: str} (optionnel)}

    Renvoie (XCom) : {"run_id", "experiment_id", "run_name", "metrics", "params"}.
    """

    template_fields = ("data_path", "run_name", "experiment_name")
    ui_color = "#d8eefa"

    def __init__(
        self,
        *,
        training_callable: Callable[[str], dict[str, Any]],
        data_path: str,
        experiment_name: str,
        run_name: str,
        tracking_uri: str | None = None,
        model_artifact_path: str = "model",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.training_callable = training_callable
        self.data_path = data_path
        self.experiment_name = experiment_name
        self.run_name = run_name
        self.tracking_uri = tracking_uri
        self.model_artifact_path = model_artifact_path

    def execute(self, context) -> dict[str, Any]:
        result = self.training_callable(self.data_path)
        for key in ("model", "metrics", "params"):
            if key not in result:
                raise ValueError(f"training_callable doit renvoyer la clé '{key}'")
        metrics = {k: float(v) for k, v in result["metrics"].items()}
        params = dict(result["params"])

        mlflow = _mlflow(self.tracking_uri)
        import mlflow.sklearn

        mlflow.set_experiment(self.experiment_name)
        tags = {
            **result.get("tags", {}),
            "airflow_dag_id": self.dag_id,
            "airflow_task_id": self.task_id,
            "airflow_run_id": context["run_id"],
        }
        with mlflow.start_run(run_name=self.run_name) as run:
            mlflow.set_tags(tags)
            mlflow.log_params(params)
            mlflow.log_metrics(metrics)
            mlflow.sklearn.log_model(result["model"], artifact_path=self.model_artifact_path)

        self.log.info("Run MLflow %s (%s) : %s", run.info.run_id, self.run_name, metrics)
        return {
            "run_id": run.info.run_id,
            "experiment_id": run.info.experiment_id,
            "run_name": self.run_name,
            "metrics": metrics,
            "params": {k: str(v) for k, v in params.items()},
        }


class MLflowChampionChallengerOperator(BaseBranchOperator):
    """Branchement "Model Improvement?" : compare le challenger au champion du Registry.

    Le champion est la version du modèle `model_name` qui porte l'alias `alias`
    (par défaut "production"). Le challenger est le run renvoyé par la tâche
    `train_task_id`. Le challenger gagne si :

        metric(challenger) > metric(champion) + min_improvement

    ou s'il n'existe encore aucun champion. La tâche suivante est alors
    `promote_task_id`, sinon `skip_task_id`.

    La comparaison est aussi poussée dans l'XCom `comparison`.
    """

    ui_color = "#fde9c8"

    def __init__(
        self,
        *,
        model_name: str,
        train_task_id: str,
        promote_task_id: str,
        skip_task_id: str,
        metric: str = "f1",
        alias: str = "production",
        min_improvement: float = 0.0,
        tracking_uri: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.model_name = model_name
        self.train_task_id = train_task_id
        self.promote_task_id = promote_task_id
        self.skip_task_id = skip_task_id
        self.metric = metric
        self.alias = alias
        self.min_improvement = min_improvement
        self.tracking_uri = tracking_uri

    def _champion(self) -> tuple[float | None, str | None]:
        mlflow = _mlflow(self.tracking_uri)
        client = mlflow.tracking.MlflowClient()
        try:
            version = client.get_model_version_by_alias(self.model_name, self.alias)
        except Exception as err:  # modèle ou alias inexistant : premier déploiement
            self.log.info("Aucun champion '%s@%s' (%s).", self.model_name, self.alias, err)
            return None, None
        value = client.get_run(version.run_id).data.metrics.get(self.metric)
        return value, str(version.version)

    def choose_branch(self, context) -> str:
        challenger = context["ti"].xcom_pull(task_ids=self.train_task_id)
        challenger_value = float(challenger["metrics"][self.metric])
        champion_value, champion_version = self._champion()

        better = champion_value is None or challenger_value > champion_value + self.min_improvement
        comparison = {
            "metric": self.metric,
            "challenger_run_id": challenger["run_id"],
            "challenger_value": challenger_value,
            "champion_version": champion_version,
            "champion_value": champion_value,
            "min_improvement": self.min_improvement,
            "promote": better,
        }
        context["ti"].xcom_push(key="comparison", value=comparison)
        self.log.info(
            "%s challenger=%.4f | champion v%s=%s | marge=%.3f -> %s",
            self.metric, challenger_value, champion_version, champion_value,
            self.min_improvement, "PROMOTION" if better else "on garde le champion",
        )
        return self.promote_task_id if better else self.skip_task_id


class MLflowPromoteModelOperator(BaseOperator):
    """Enregistre le run de `train_task_id` dans le Model Registry et lui donne l'alias `alias`.

    Si `reload_url` est renseigné (ou la variable FASTAPI_RELOAD_URL), un POST y est
    envoyé pour que l'API recharge le nouveau modèle sans redémarrer. Une API
    injoignable ne fait pas échouer la tâche : elle chargera le modèle à son
    prochain démarrage.

    Renvoie (XCom) : {"model_name", "version", "alias", "run_id", "reload_status"}.
    """

    template_fields = ("reload_url",)
    ui_color = "#d4f4dd"

    def __init__(
        self,
        *,
        model_name: str,
        train_task_id: str,
        alias: str = "production",
        reload_url: str | None = None,
        tracking_uri: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.model_name = model_name
        self.train_task_id = train_task_id
        self.alias = alias
        self.reload_url = reload_url if reload_url is not None else os.getenv("FASTAPI_RELOAD_URL", "")
        self.tracking_uri = tracking_uri

    def execute(self, context) -> dict[str, Any]:
        challenger = context["ti"].xcom_pull(task_ids=self.train_task_id)
        run_id = challenger["run_id"]

        mlflow = _mlflow(self.tracking_uri)
        client = mlflow.tracking.MlflowClient()
        version = mlflow.register_model(f"runs:/{run_id}/model", self.model_name)
        client.set_registered_model_alias(self.model_name, self.alias, version.version)
        client.set_model_version_tag(self.model_name, version.version, "promoted_by", "airflow")
        client.set_model_version_tag(self.model_name, version.version, "airflow_run_id", context["run_id"])
        self.log.info("Modèle %s v%s -> alias '%s'", self.model_name, version.version, self.alias)

        reload_status = "not_requested"
        if self.reload_url:
            import requests

            try:
                resp = requests.post(self.reload_url, timeout=60)
                resp.raise_for_status()
                reload_status = f"HTTP {resp.status_code}"
                self.log.info("API rechargée (%s) : %s", self.reload_url, resp.text[:300])
            except Exception as err:
                reload_status = f"failed: {err}"
                self.log.warning("API injoignable (%s) : %s", self.reload_url, err)

        return {
            "model_name": self.model_name,
            "version": str(version.version),
            "alias": self.alias,
            "run_id": run_id,
            "reload_status": reload_status,
        }
