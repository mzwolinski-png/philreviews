"""The NYT steps must stop, not wait, when the API turns them away.

The Times is closing its developer APIs: keys stop working from 4 January 2027
and the service then answers 401 "Invalid ApiKey". The weekly ingest retried
every failed page without limit, so the first run after that date would have
sat in the NYT step for good and never reached the sync or the email.
"""
import os, sys, unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import requests

import mainstream_review_scraper as ms
import nyt_backfill


class _Resp:
    def __init__(self, status, payload=None):
        self.status_code, self._payload = status, payload or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error")

    def json(self):
        return self._payload


def _session(responses):
    """A requests.Session stand-in that answers from a list, repeating the last."""
    calls = []

    def get(url, **kw):
        calls.append(kw.get("params", {}).get("page"))
        r = responses[min(len(calls) - 1, len(responses) - 1)]
        if isinstance(r, Exception):
            raise r
        return r

    sess = mock.Mock()
    sess.get.side_effect = get
    sess.headers = {}
    return sess, calls


def _page(n):
    return _Resp(200, {"response": {"docs": [{"web_url": f"u{i}"} for i in range(n)],
                                     "metadata": {"hits": n}}})


class WeeklyIngest(unittest.TestCase):
    def _fetch(self, responses):
        sess, calls = _session(responses)
        with mock.patch.object(nyt_backfill.requests, "Session", return_value=sess), \
                mock.patch.object(nyt_backfill.time, "sleep"):
            return nyt_backfill.fetch_reviews("k"), calls

    def test_rejected_key_stops_at_once(self):
        docs, calls = self._fetch([_Resp(401)])
        self.assertEqual(docs, [])
        self.assertEqual(len(calls), 1)

    def test_gives_up_after_repeated_refusals(self):
        for failure in (_Resp(403), _Resp(429), _Resp(500), requests.ConnectionError("down")):
            docs, calls = self._fetch([failure])
            self.assertEqual(docs, [])
            self.assertEqual(len(calls), nyt_backfill.MAX_RETRIES)

    def test_keeps_pages_already_fetched(self):
        docs, _ = self._fetch([_page(10), _Resp(401)])
        self.assertEqual(len(docs), 10)

    def test_a_passing_error_is_retried(self):
        docs, calls = self._fetch([_Resp(429), _page(10), _page(0)])
        self.assertEqual(len(docs), 10)
        self.assertEqual(calls, [0, 0, 1])


class PerBookSearch(unittest.TestCase):
    def test_rejected_key_stops_the_scan(self):
        """None is the 'stop, and do not mark this book as searched' signal."""
        searcher = ms.NYTSearcher("k")
        searcher.session, _ = _session([_Resp(401)])
        self.assertIsNone(searcher.search("Reasons and Persons", "Parfit"))

    def test_a_search_with_no_results_is_still_an_answer(self):
        searcher = ms.NYTSearcher("k")
        searcher.session, _ = _session([_Resp(200, {"response": {"docs": []}})])
        self.assertEqual(searcher.search("Reasons and Persons", "Parfit"), [])


if __name__ == "__main__":
    unittest.main()
