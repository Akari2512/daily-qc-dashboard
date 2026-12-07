import os
import unittest
from unittest.mock import MagicMock, patch
import pandas as pd
from sqlalchemy.exc import OperationalError
from fetch_data import (
    load_db_credentials,
    mask_username,
    create_client_engines,
    execute_query_with_retry,
)


class TestMultiDBSessions(unittest.TestCase):

    def test_load_credentials_numbered(self):
        env_vars = {
            "DB_USER_1": "user1@adaglobal.com",
            "DB_PASS_1": "pass1",
            "DB_USER_2": "user2@adaglobal.com",
            "DB_PASS_2": "pass2",
            "DB_USER_3": "user3@adaglobal.com",
            "DB_PASS_3": "pass3",
        }
        with patch.dict(os.environ, env_vars, clear=True):
            creds = load_db_credentials()
            self.assertEqual(len(creds), 3)
            self.assertEqual(creds[0]["tag"], "DB_USER_1")
            self.assertEqual(creds[0]["user"], "user1@adaglobal.com")
            self.assertEqual(creds[1]["tag"], "DB_USER_2")
            self.assertEqual(creds[2]["tag"], "DB_USER_3")

    def test_load_credentials_legacy(self):
        env_vars = {
            "DB_USER": "single_user@adaglobal.com",
            "DB_PASS": "single_pass",
        }
        with patch.dict(os.environ, env_vars, clear=True):
            creds = load_db_credentials()
            self.assertEqual(len(creds), 1)
            self.assertEqual(creds[0]["tag"], "DB_USER")
            self.assertEqual(creds[0]["user"], "single_user@adaglobal.com")

    def test_load_credentials_ignores_dummy_values(self):
        env_vars = {
            "DB_USER_1": "yourusername",
            "DB_PASS_1": "yourpassword",
            "DB_USER_2": "real_user@adaglobal.com",
            "DB_PASS_2": "real_pass",
        }
        with patch.dict(os.environ, env_vars, clear=True):
            creds = load_db_credentials()
            self.assertEqual(len(creds), 1)
            self.assertEqual(creds[0]["user"], "real_user@adaglobal.com")

    def test_mask_username(self):
        self.assertEqual(mask_username("v-baonhat.nguyen@adaglobal.com"), "v-baonhat.nguyen")
        self.assertEqual(mask_username("admin_database"), "admin_...")
        self.assertEqual(mask_username("admin_db"), "admin_db")
        self.assertEqual(mask_username(""), "")

    def test_create_client_engines_pool(self):
        client_info = {
            "company_name": "test_co",
            "db_host": "localhost",
            "db_port": 5432,
            "db_name": "test_db",
        }
        test_creds = [
            {"user": "u1@adaglobal.com", "pass": "p1", "tag": "DB_USER_1"},
            {"user": "u2@adaglobal.com", "pass": "p2", "tag": "DB_USER_2"},
        ]
        with patch("fetch_data.create_engine") as mock_create_engine:
            mock_create_engine.return_value = MagicMock()
            engines = create_client_engines(client_info, test_creds)
            self.assertEqual(len(engines), 2)
            self.assertEqual(engines[0]["tag"], "DB_USER_1")
            self.assertEqual(engines[1]["tag"], "DB_USER_2")

    def test_execute_query_failover(self):
        """Verify failover: engine 1 encounters OperationalError -> automatically failover to engine 2 successfully"""
        mock_eng_1 = MagicMock()
        mock_eng_1.connect.side_effect = OperationalError("connection limit exceeded", None, None)

        mock_eng_2 = MagicMock()
        mock_conn_2 = MagicMock()
        mock_eng_2.connect.return_value.__enter__.return_value = mock_conn_2

        pool = [
            {"engine": mock_eng_1, "tag": "DB_USER_1", "user_masked": "u1"},
            {"engine": mock_eng_2, "tag": "DB_USER_2", "user_masked": "u2"},
        ]

        expected_df = pd.DataFrame({"col": [1, 2]})

        with patch("pandas.read_sql_query", return_value=[expected_df]):
            res = execute_query_with_retry(pool, "SELECT 1", "test_co", "raw")
            self.assertEqual(len(res), 2)
            # Verify engine 1 was attempted and engine 2 was called as failover
            mock_eng_1.connect.assert_called_once()
            mock_eng_2.connect.assert_called_once()


if __name__ == "__main__":
    unittest.main()
