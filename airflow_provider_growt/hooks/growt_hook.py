"""Growt API hook for Airflow connections."""
from airflow.hooks.base import BaseHook
from growt_client import GrowtClient


class GrowtHook(BaseHook):
    """Hook for the Growt Transfer Oracle API."""

    conn_name_attr = "growt_conn_id"
    default_conn_name = "growt_default"
    conn_type = "growt"
    hook_name = "Growt Transfer Oracle"

    def __init__(self, growt_conn_id: str = default_conn_name, **kwargs):
        super().__init__(**kwargs)
        self.growt_conn_id = growt_conn_id
        self._client: GrowtClient | None = None

    def get_client(self) -> GrowtClient:
        if self._client is None:
            conn = self.get_connection(self.growt_conn_id)
            self._client = GrowtClient(
                api_url=conn.host,
                api_key=conn.password,
            )
        return self._client
