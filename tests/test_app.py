"""Unit tests for app.py abuse-protection + EBSCO-link helpers."""
import os, sys, unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import app


class ValidEmail(unittest.TestCase):
    def test_accepts_normal(self):
        self.assertTrue(app._valid_email("a@b.com"))
        self.assertTrue(app._valid_email("first.last@uni.edu"))

    def test_rejects_malformed(self):
        for bad in ("", "noat", "a@b", "a@@b.com", "a b@c.com"):
            self.assertFalse(app._valid_email(bad), bad)

    def test_rejects_crlf_header_injection(self):
        self.assertFalse(app._valid_email("victim@x.com\nBcc: evil@y.com"))
        self.assertFalse(app._valid_email("a@b.com\r\nSubject: spam"))

    def test_rejects_overlong(self):
        self.assertFalse(app._valid_email("a@" + "b" * 300 + ".com"))


class RateLimiter(unittest.TestCase):
    def test_allows_up_to_limit_then_blocks(self):
        rl = app._RateLimiter()
        allowed = sum(rl.allow("k", 3, 3600) for _ in range(5))
        self.assertEqual(allowed, 3)

    def test_keys_independent(self):
        rl = app._RateLimiter()
        self.assertTrue(rl.allow("a", 1, 3600))
        self.assertTrue(rl.allow("b", 1, 3600))
        self.assertFalse(rl.allow("a", 1, 3600))


class SearchLink(unittest.TestCase):
    def test_builds_google_search_no_ebsco(self):
        url = app._search_link("Some Book", "Jane Reviewer", "Ann Author", "Mind")
        self.assertTrue(url.startswith("https://www.google.com/search?q="))
        self.assertNotIn("ebsco", url.lower())
        self.assertIn("Some+Book", url)


if __name__ == "__main__":
    unittest.main()


class CrawlerThrottle(unittest.TestCase):
    GPT = "Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; GPTBot/1.4; +https://openai.com/gptbot)"
    CHROME = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36"

    def setUp(self):
        app._rate_limiter = app._RateLimiter()
        self.client = app.app.test_client()

    def test_names(self):
        self.assertEqual(app._crawler_name(self.GPT), "gptbot")
        self.assertEqual(app._crawler_name("Mozilla/5.0 (compatible; Baiduspider/2.0)"), "baiduspider")
        self.assertIsNone(app._crawler_name(self.CHROME))
        self.assertIsNone(app._crawler_name(None))

    def test_a_fast_crawler_is_told_to_slow_down(self):
        codes = [self.client.get("/nope", headers={"User-Agent": self.GPT}).status_code
                 for _ in range(app._CRAWLER_LIMIT + 5)]
        self.assertEqual(codes.count(429), 5)
        self.assertNotIn(429, codes[:app._CRAWLER_LIMIT])
        # another crawler, a browser and robots.txt are unaffected
        self.assertNotEqual(self.client.get("/nope", headers={"User-Agent": "Googlebot/2.1"}).status_code, 429)
        self.assertNotEqual(self.client.get("/nope", headers={"User-Agent": self.CHROME}).status_code, 429)
        self.assertEqual(self.client.get("/robots.txt", headers={"User-Agent": self.GPT}).status_code, 200)

    def test_browsers_are_never_throttled(self):
        codes = {self.client.get("/nope", headers={"User-Agent": self.CHROME}).status_code
                 for _ in range(app._CRAWLER_LIMIT + 20)}
        self.assertNotIn(429, codes)
