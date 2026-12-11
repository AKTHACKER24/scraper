import builtins
import importlib
import sys
import unittest
from unittest.mock import MagicMock, patch

from gshopping import gscraper_pg
from gshopping import solvecaptcha


class FakeCursor:
    def __init__(self, existing_valid_pids=None, fail_on_execute=False):
        self.executed = []
        self.existing_valid_pids = existing_valid_pids or set()
        self.fail_on_execute = fail_on_execute
        self._last_rows = []
        self.rowcount = 1
        self.closed = False

    def execute(self, query, params=None):
        if self.fail_on_execute:
            raise RuntimeError("Simulated DB failure")
        self.executed.append((query, params))
        q_norm = " ".join(query.split())
        if "SELECT DISTINCT product_id FROM google_shopping_results" in q_norm:
            self._last_rows = [(pid,) for pid in sorted(self.existing_valid_pids)]
        elif "information_schema.columns" in q_norm or "SHOW COLUMNS FROM osb_products" in q_norm:
            self._last_rows = [(1,)]
        else:
            self._last_rows = []

    def executemany(self, query, params_seq):
        if self.fail_on_execute:
            raise RuntimeError("Simulated DB failure")
        self.executed.append((query, list(params_seq)))

    def fetchall(self):
        return list(self._last_rows)

    def fetchone(self):
        return self._last_rows[0] if self._last_rows else None

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, cursor):
        self._cursor = cursor
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self):
        return self._cursor

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


class TestGScraperReliability(unittest.TestCase):
    def setUp(self):
        gscraper_pg._CLAIM_COLUMN_SUPPORT = None

    def test_required_dependencies_installed(self):
        report = gscraper_pg.validate_dependencies(require_browser=True)
        self.assertTrue(report["ok"], msg=f"Missing deps: {report}")
        self.assertEqual(report["missing_core"], [])
        self.assertEqual(report["missing_browser"], [])

    def test_missing_optional_dependency_graceful(self):
        fake_resp = MagicMock()
        fake_resp.__enter__.return_value = fake_resp
        fake_resp.read.return_value = b"0" * 2048
        with patch.object(solvecaptcha, "pydub", None), \
             patch("urllib.request.urlopen", return_value=fake_resp):
            self.assertFalse(solvecaptcha.download_audio_file("https://example.com/a.mp3", "/tmp/test_missing_dep.mp3", "/tmp/test_missing_dep.wav"))

        real_import = builtins.__import__

        def fake_import(name, *args, **kwargs):
            if name == "speech_recognition":
                raise ImportError("No module named 'speech_recognition'")
            return real_import(name, *args, **kwargs)

        with patch("builtins.__import__", side_effect=fake_import):
            self.assertIsNone(solvecaptcha.voicereco("/tmp/nonexistent.wav"))

        self.assertIsNone(gscraper_pg._SOLVECAPTCHA_IMPORT_ERROR)

    def test_url_validation_rejects_raw_search_url(self):
        raw_search = "https://www.google.com/search?q=1stopbedrooms+sofa&udm=28&gl=US"
        valid_oshop = "https://www.google.com/search?ibp=oshop&q=sofa&prds=cid:123"
        valid_share = "https://share.google/abc123"

        self.assertFalse(gscraper_pg.is_valid_google_shopping_url(raw_search))
        self.assertTrue(gscraper_pg.is_raw_google_search_url(raw_search))
        self.assertTrue(gscraper_pg.is_valid_google_shopping_url(valid_oshop))
        self.assertTrue(gscraper_pg.is_valid_google_shopping_url(valid_share))

        init_res = gscraper_pg.initialize_product_result(101, "sofa", raw_search)
        self.assertEqual(init_res["product_url"], "")
        self.assertEqual(init_res["osb_url_match"], "")

    def test_captcha_response_stops_without_bypass(self):
        driver = MagicMock()
        driver.current_url = "https://www.google.com/sorry/index?continue=..."
        driver.find_elements.return_value = []

        self.assertTrue(gscraper_pg.detects_recaptcha(driver))
        with patch.object(gscraper_pg, "solve_recaptcha_audio") as mock_solver:
            res = gscraper_pg.handle_captcha(driver, "https://www.google.com/search?q=test&udm=28")
            self.assertEqual(res, "failed")
            mock_solver.assert_not_called()

    def test_valid_product_response_persists_valid_url_and_completes(self):
        cursor = FakeCursor()
        conn = FakeConnection(cursor)
        valid_url = "https://share.google/xyz789"
        product_results = [{
            "product_id": 1001,
            "card_index": 1,
            "product_name": "Test Sofa",
            "product_url": valid_url,
            "osb_url_match": "Yes",
            "status": "completed",
            "last_response": "Completed",
        }]

        with patch.object(gscraper_pg, "create_tables_if_needed"), \
             patch.object(gscraper_pg, "_get_db_credentials", return_value=("h", 3306, "u", "p", "db")), \
             patch.object(gscraper_pg, "resolve_urls_concurrently", return_value=[valid_url]), \
             patch.object(gscraper_pg, "execute_values_mysql") as mock_exec_vals, \
             patch("pymysql.connect", return_value=conn):
            gscraper_pg.insert_to_postgres(product_results, [], worker_id="w-1")

        self.assertTrue(conn.committed)
        self.assertEqual(mock_exec_vals.call_count, 1)
        inserted_row = mock_exec_vals.call_args[0][2][0]
        self.assertIn(valid_url, inserted_row)
        osb_updates = [q for q, _ in cursor.executed if "UPDATE osb_products" in q]
        self.assertTrue(any("SET scraping_status = %s" in q for q in osb_updates))

    def test_no_products_never_stores_raw_search_url_and_preserves_existing_valid_record(self):
        cursor = FakeCursor(existing_valid_pids={2002})
        conn = FakeConnection(cursor)
        raw_search = "https://www.google.com/search?q=bed&udm=28"
        product_results = [
            {
                "product_id": 2002,
                "card_index": 1,
                "product_url": raw_search,
                "osb_url_match": "",
                "status": "no_products",
                "last_response": "No products found on page",
            },
            {
                "product_id": 2003,
                "card_index": 1,
                "product_url": raw_search,
                "osb_url_match": "",
                "status": "no_products",
                "last_response": "No products found on page",
            },
        ]

        with patch.object(gscraper_pg, "create_tables_if_needed"), \
             patch.object(gscraper_pg, "_get_db_credentials", return_value=("h", 3306, "u", "p", "db")), \
             patch.object(gscraper_pg, "resolve_urls_concurrently", return_value=[""]), \
             patch.object(gscraper_pg, "execute_values_mysql") as mock_exec_vals, \
             patch("pymysql.connect", return_value=conn):
            gscraper_pg.insert_to_postgres(product_results, [], worker_id="w-1")

        self.assertTrue(conn.committed)
        # Only 2003 should be written to google_shopping_results; 2002 had existing valid record
        self.assertEqual(mock_exec_vals.call_count, 1)
        rows = mock_exec_vals.call_args[0][2]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], 2003)
        # Raw search URL must NOT be in the inserted tuple
        self.assertNotIn(raw_search, rows[0])

    def test_captcha_failed_preserves_existing_record_and_releases_to_pending(self):
        cursor = FakeCursor()
        conn = FakeConnection(cursor)
        product_results = [{
            "product_id": 3003,
            "card_index": 1,
            "product_url": "https://www.google.com/search?q=chair&udm=28",
            "status": "captcha_failed",
            "last_response": "Captcha detected",
        }]

        with patch.object(gscraper_pg, "create_tables_if_needed"), \
             patch.object(gscraper_pg, "_get_db_credentials", return_value=("h", 3306, "u", "p", "db")), \
             patch.object(gscraper_pg, "execute_values_mysql") as mock_exec_vals, \
             patch("pymysql.connect", return_value=conn):
            gscraper_pg.insert_to_postgres(product_results, [], worker_id="worker-abc")

        self.assertTrue(conn.committed)
        mock_exec_vals.assert_not_called()
        delete_queries = [q for q, _ in cursor.executed if "DELETE FROM google_shopping_sellers" in q]
        self.assertEqual(delete_queries, [])
        osb_updates = [(q, p) for q, p in cursor.executed if "UPDATE osb_products" in q]
        self.assertEqual(len(osb_updates), 1)
        q, p = osb_updates[0]
        self.assertIn("scraping_status = 'pending'", q)
        self.assertIn("retry_count = retry_count + 1", q)
        self.assertIn("claimed_by = %s", q)
        self.assertEqual(p[-1], "worker-abc")

    def test_db_failure_rolls_back_transaction(self):
        cursor = FakeCursor(fail_on_execute=True)
        conn = FakeConnection(cursor)

        with patch.object(gscraper_pg, "create_tables_if_needed"), \
             patch.object(gscraper_pg, "_get_db_credentials", return_value=("h", 3306, "u", "p", "db")), \
             patch("pymysql.connect", return_value=conn):
            gscraper_pg.insert_to_postgres([{"product_id": 4004, "status": "completed"}], [])

        self.assertTrue(conn.rolled_back)
        self.assertFalse(conn.committed)
        self.assertTrue(conn.closed)

    def test_release_claimed_products_on_worker_exception(self):
        cursor = FakeCursor()
        conn = FakeConnection(cursor)

        with patch.object(gscraper_pg, "create_tables_if_needed"), \
             patch.object(gscraper_pg, "_get_pg_conn", return_value=conn):
            released = gscraper_pg.release_claimed_products([5005], worker_id="w-1", reason="scrape_exception", increment_retry=True)

        self.assertEqual(released, 1)
        self.assertTrue(conn.committed)
        q, p = cursor.executed[0]
        self.assertIn("scraping_status = 'pending'", q)
        self.assertIn("retry_count = retry_count + 1", q)
        self.assertIn("last_attempt = NOW()", q)
        self.assertEqual(p, ("scrape_exception", 5005))


if __name__ == "__main__":
    unittest.main()
