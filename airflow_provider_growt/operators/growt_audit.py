"""Growt audit operator for Airflow DAGs."""
from airflow.models import BaseOperator
from growt_client import GrowtClient, format_audit_report


class GrowtAuditOperator(BaseOperator):
    """Run a Growt structural audit as an Airflow task.

    Blocks downstream tasks if the model fails structural validation.
    """

    template_fields = ("features_train_path", "features_deploy_path")

    def __init__(
        self,
        *,
        api_url: str,
        api_key: str,
        features_train_path: str,
        features_deploy_path: str,
        labels_train_path: str | None = None,
        val_accuracy: float | None = None,
        fail_on: tuple[str, ...] = ("RED_FLAG", "BAD_MODEL"),
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.api_url = api_url
        self.api_key = api_key
        self.features_train_path = features_train_path
        self.features_deploy_path = features_deploy_path
        self.labels_train_path = labels_train_path
        self.val_accuracy = val_accuracy
        self.fail_on = fail_on

    def execute(self, context):
        import numpy as np

        client = GrowtClient(api_url=self.api_url, api_key=self.api_key)

        features_train = np.load(self.features_train_path).tolist()
        features_deploy = np.load(self.features_deploy_path).tolist()
        labels_train = np.load(self.labels_train_path).tolist() if self.labels_train_path else None

        result = client.audit_transfer(
            features_train=features_train,
            features_deploy=features_deploy,
            labels_train=labels_train,
            val_accuracy=self.val_accuracy,
        )

        self.log.info(format_audit_report(result))

        if result.diagnosis in self.fail_on:
            raise ValueError(
                f"Growt audit FAILED: {result.diagnosis}. "
                f"Coverage: {result.coverage_pct}, Oracle: {result.transfer_oracle}"
            )

        return {
            "diagnosis": result.diagnosis,
            "coverage_pct": result.coverage_pct,
            "transfer_oracle": result.transfer_oracle,
        }
