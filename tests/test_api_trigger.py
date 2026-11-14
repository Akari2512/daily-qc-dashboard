import unittest
from unittest.mock import MagicMock, patch
import requests

from app import trigger_airflow_custom_dag


class TestApiTrigger(unittest.TestCase):
    @patch("requests.post")
    def test_trigger_success(self, mock_post):
        """Verify successful trigger flow: obtain JWT token + send request to create DAG run"""
        # Mock call 1: POST /auth/token
        mock_token_resp = MagicMock()
        mock_token_resp.status_code = 200
        mock_token_resp.json.return_value = {"access_token": "fake_jwt_token"}

        # Mock call 2: POST /api/v2/dags/.../dagRuns
        mock_dag_resp = MagicMock()
        mock_dag_resp.status_code = 200
        mock_dag_resp.json.return_value = {"dag_run_id": "manual__test_12345"}

        mock_post.side_effect = [mock_token_resp, mock_dag_resp]

        ok, msg = trigger_airflow_custom_dag(["shiseido", "mars"])
        assert ok is True
        assert "manual__test_12345" in msg

        # Verify sent payload
        assert mock_post.call_count == 2
        call_dag = mock_post.call_args_list[1]
        sent_payload = call_dag[1]["json"]
        assert sent_payload["conf"]["selected_clients"] == ["shiseido", "mars"]
        assert "logical_date" in sent_payload
        assert call_dag[1]["headers"]["Authorization"] == "Bearer fake_jwt_token"

    @patch("requests.post")
    def test_auth_failure(self, mock_post):
        """Verify when admin credentials are rejected"""
        mock_token_resp = MagicMock()
        mock_token_resp.status_code = 401
        mock_token_resp.text = "Unauthorized"
        mock_post.return_value = mock_token_resp

        ok, msg = trigger_airflow_custom_dag(["shiseido"])
        assert ok is False
        assert "401" in msg

    @patch("requests.post")
    def test_connection_error_fallback(self, mock_post):
        """Verify when Airflow is offline -> returns None for UI to switch to local fallback mode"""
        mock_post.side_effect = requests.exceptions.ConnectionError("Connection refused")

        ok, msg = trigger_airflow_custom_dag(["shiseido"])
        assert ok is None
        assert "Connection refused" in msg
