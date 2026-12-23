"""Security headers, the enforced CSP, and API rate limiting."""
import os, sys, unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import app as appmod


from tests.catalog_fixture import use_catalog as setUpModule


class SecurityHeaders(unittest.TestCase):
    def setUp(self):
        appmod.app.config["TESTING"] = True
        self.c = appmod.app.test_client()
        appmod._rate_limiter._hits.clear()

    def test_headers_present_on_html(self):
        r = self.c.get("/")
        for h in ("Strict-Transport-Security", "X-Content-Type-Options",
                  "X-Frame-Options", "Referrer-Policy", "Permissions-Policy"):
            self.assertIn(h, r.headers, h)
        self.assertEqual(r.headers["X-Content-Type-Options"], "nosniff")
        self.assertEqual(r.headers["X-Frame-Options"], "DENY")

    def test_csp_is_enforced_on_html(self):
        r = self.c.get("/")
        self.assertIn("Content-Security-Policy", r.headers)
        # never both: a stale report-only copy would mask a weaker policy
        self.assertNotIn("Content-Security-Policy-Report-Only", r.headers)
        self.assertIn("report-uri /csp-report", r.headers["Content-Security-Policy"])

    def test_csp_allows_what_the_pages_actually_load(self):
        csp = self.c.get("/").headers["Content-Security-Policy"]
        for needed in ("https://gc.zgo.at", "https://fonts.googleapis.com",
                       "https://fonts.gstatic.com", "https://philreviews.goatcounter.com"):
            self.assertIn(needed, csp, needed)
        self.assertIn("frame-ancestors 'none'", csp)
        # GoatCounter's image fallback, the one legitimate report-only violation
        self.assertIn("img-src 'self' data: https://philreviews.goatcounter.com", csp)

    def test_no_csp_on_json(self):
        r = self.c.get("/api/reviews?per_page=1")
        self.assertNotIn("Content-Security-Policy", r.headers)
        self.assertIn("X-Content-Type-Options", r.headers)   # plain headers still apply


class ApiRateLimit(unittest.TestCase):
    def setUp(self):
        appmod.app.config["TESTING"] = True
        self.c = appmod.app.test_client()
        appmod._rate_limiter._hits.clear()

    def tearDown(self):
        appmod._rate_limiter._hits.clear()

    def test_normal_use_is_never_limited(self):
        for _ in range(30):
            self.assertEqual(self.c.get("/api/reviews?per_page=1").status_code, 200)

    def test_limit_eventually_trips_with_retry_after(self):
        last = None
        for _ in range(appmod._API_RATE_LIMIT + 5):
            last = self.c.get("/api/reviews?per_page=1")
        self.assertEqual(last.status_code, 429)
        self.assertIn("Retry-After", last.headers)

    def test_other_pages_are_not_limited_by_api_usage(self):
        for _ in range(appmod._API_RATE_LIMIT + 5):
            self.c.get("/api/reviews?per_page=1")
        self.assertEqual(self.c.get("/").status_code, 200)


class CspReportEndpoint(unittest.TestCase):
    def setUp(self):
        appmod.app.config["TESTING"] = True
        self.c = appmod.app.test_client()
        appmod._rate_limiter._hits.clear()

    def test_accepts_a_report(self):
        r = self.c.post("/csp-report", json={"csp-report": {
            "blocked-uri": "https://evil.example/x.js",
            "violated-directive": "script-src",
            "document-uri": "https://philreviews.org/"}})
        self.assertEqual(r.status_code, 204)

    def test_survives_garbage(self):
        self.assertEqual(self.c.post("/csp-report", data="not json").status_code, 204)


class CspStatus(unittest.TestCase):
    """Violations must survive log rotation and the weekly DB sync."""

    def setUp(self):
        import tempfile
        from unittest.mock import patch
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = patch.object(appmod, "CSP_DB_PATH", os.path.join(tmp.name, "csp_reports.db"))
        store.start()
        self.addCleanup(store.stop)
        appmod.app.config["TESTING"] = True
        self.c = appmod.app.test_client()
        appmod._rate_limiter._hits.clear()

    def test_clean_status_says_safe_to_enforce(self):
        r = self.c.get("/csp-status").get_json()
        self.assertEqual(r["mode"], "enforcing")
        self.assertEqual(r["distinct_violations"], 0)
        self.assertIn("Enforcing", r["verdict"])

    def test_violations_are_recorded_and_counted(self):
        for _ in range(3):
            self.c.post("/csp-report", json={"csp-report": {
                "blocked-uri": "https://cdn.example/x.js",
                "violated-directive": "script-src",
                "document-uri": "https://philreviews.org/"}})
        r = self.c.get("/csp-status").get_json()
        self.assertEqual(r["distinct_violations"], 1)
        self.assertEqual(r["total_hits"], 3)          # deduplicated, counted
        self.assertIn("Check the entries", r["verdict"])
        self.assertEqual(r["violations"][0]["blocked"], "https://cdn.example/x.js")

    def test_distinct_sources_are_kept_apart(self):
        for uri in ("https://a.example/1.js", "https://b.example/2.css"):
            self.c.post("/csp-report", json={"csp-report": {
                "blocked-uri": uri, "violated-directive": "script-src",
                "document-uri": "https://philreviews.org/"}})
        self.assertEqual(self.c.get("/csp-status").get_json()["distinct_violations"], 2)
