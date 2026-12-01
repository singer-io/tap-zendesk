import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

from tap_zendesk import http, streams
from tap_zendesk.streams.tickets import SEARCH_LOOKBACK_MINUTES

CONFIG = {"start_date": "2026-11-01T00:00:00Z", "subdomain": "example", "access_token": "token"}


def response(body):
    return Mock(json=Mock(return_value=body))


def search_page(*rows):
    return response({"count": len(rows),
                     "results": [{"id": i, "updated_at": u, "result_type": "ticket",
                                  "generated_timestamp": 1, "metric_set": {"ticket_id": i}} for i, u in rows]})


def capped_page(last_row):
    """A full 1,000-row page: 999 filler tickets followed by `last_row`."""
    return search_page(*[(10000 + i, last_row[1]) for i in range(http.SEARCH_RESULT_CAP - 1)], last_row)


def empty():
    return search_page()


class TestSearchTickets(unittest.TestCase):
    def run_search(self, responses, start):
        stream = streams.Tickets(config=CONFIG)
        with patch("tap_zendesk.http.call_api", side_effect=responses) as call:
            self.tickets = list(stream.get_objects(start))
        return [t["id"] for t in self.tickets], call

    @staticmethod
    def queries(call):
        return [c.kwargs["params"]["query"] for c in call.call_args_list]

    def test_search_starts_before_the_bookmark_by_the_lookback(self):
        start = datetime.now(tz=timezone.utc) - timedelta(hours=1)
        _, call = self.run_search([empty()], start)
        first = self.queries(call)[0]
        expected = (start - timedelta(minutes=SEARCH_LOOKBACK_MINUTES)).strftime("%Y-%m-%dT%H:%M:%SZ")
        self.assertIn(f"type:ticket updated>={expected}", first)
        self.assertNotIn("status:", first)

    def test_search_returns_full_tickets_with_nested_metric_sets(self):
        start = datetime.now(tz=timezone.utc) - timedelta(hours=1)
        ids, call = self.run_search(
            [search_page((1, "2026-11-02T00:00:00Z"), (2, "2026-11-02T00:00:01Z"))], start)
        self.assertEqual(ids, [1, 2])
        self.assertEqual(self.tickets[0]["metric_set"], {"ticket_id": 1})
        self.assertEqual(call.call_args.kwargs["params"]["include"], "tickets(metric_sets)")
        self.assertEqual(call.call_count, 1)

    def test_range_is_walked_in_windows_until_now(self):
        start = datetime.now(tz=timezone.utc) - timedelta(days=10)
        _, call = self.run_search([empty(), empty()], start)
        self.assertEqual(len(self.queries(call)), 2)

    def test_capped_query_restarts_from_last_row_until_drained(self):
        start = datetime.now(tz=timezone.utc) - timedelta(days=2)
        day = (start + timedelta(days=1)).strftime("%Y-%m-%dT00:00:00Z")
        responses = [
            capped_page((1, day)),
            search_page((2, (start + timedelta(days=1, hours=1)).strftime("%Y-%m-%dT%H:00:00Z"))),
        ]
        ids, call = self.run_search(responses, start)
        self.assertEqual(len(ids), http.SEARCH_RESULT_CAP + 1)
        self.assertEqual((ids[-2], ids[-1]), (1, 2))
        self.assertEqual(len(self.queries(call)), 2)

    def test_ticket_repeated_by_a_restarted_query_is_emitted_once(self):
        start = datetime.now(tz=timezone.utc) - timedelta(days=2)
        day = (start + timedelta(days=1)).strftime("%Y-%m-%dT00:00:00Z")
        ids, _ = self.run_search([capped_page((1, day)), search_page((1, day))], start)
        self.assertEqual(ids.count(1), 1)

    def test_query_that_cannot_advance_steps_over_one_second(self):
        start = datetime.now(tz=timezone.utc) - timedelta(days=2)
        cursor = start - timedelta(minutes=SEARCH_LOOKBACK_MINUTES)
        stuck = cursor.strftime("%Y-%m-%dT%H:%M:%SZ")
        _, call = self.run_search([capped_page((1, stuck)), empty()], start)
        queries = self.queries(call)
        self.assertEqual(len(queries), 2)
        self.assertIn(f"updated>={(cursor + timedelta(seconds=1)).strftime('%Y-%m-%dT%H:%M:%SZ')}", queries[1])

    def test_check_access_probes_search(self):
        with patch("tap_zendesk.http.call_api", side_effect=[empty()]) as call:
            streams.Tickets(config=CONFIG).check_access()
        self.assertIn("search.json", call.call_args.args[0])


if __name__ == "__main__":
    unittest.main()
