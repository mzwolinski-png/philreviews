"""Who counts as a crawler for the request limit (app._crawler_name)."""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app  # noqa: E402

CHROME = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
          "(KHTML, like Gecko) Chrome/%s Safari/537.36")


class CrawlerName(unittest.TestCase):
    def test_named_crawlers(self):
        self.assertEqual(app._crawler_name("Mozilla/5.0 (compatible; GPTBot/1.4)"), "gptbot")

    def test_browsers_years_out_of_date_share_one_name(self):
        for v in ("86.0.4240.198", "89.0.4382.0", "99.0.1.1"):
            self.assertEqual(app._crawler_name(CHROME % v), "outdated-chrome")

    def test_readers_are_not_limited(self):
        for ua in (CHROME % "142.0.0.0", CHROME % "109.0.0.0", "", None,
                   "Mozilla/5.0 (iPhone; CPU iPhone OS 26_0 like Mac OS X) Version/26.0 Safari/604.1",
                   "Mozilla/5.0 (Windows NT 10.0; rv:156.0) Gecko/20100101 Firefox/156.0"):
            self.assertIsNone(app._crawler_name(ua))


if __name__ == "__main__":
    unittest.main()
