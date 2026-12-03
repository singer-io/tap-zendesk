import unittest
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

from singer import CatalogEntry, Transformer, utils

from tap_zendesk import http, streams
from tap_zendesk.exceptions import ZendeskUnprocessableEntityError
from tap_zendesk.streams.tickets import SEARCH_BOOKMARK_AGE_DAYS, SEARCH_LOOKBACK, make_page_size_even

CONFIG = {"start_date": "2026-01-01T00:00:00Z", "subdomain": "example", "access_token": "token"}
SEARCH_URL = "https://example.zendesk.com/api/v2/search.json"
BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)
WEEK = timedelta(days=7)


def iso(moment):
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def search_query(start, end):
    return f"type:ticket updated>={iso(start)} updated<{iso(end)}"


def response(body):
    return Mock(json=Mock(return_value=body))


def search_row(ticket_id, updated_at):
    return {"id": ticket_id, "status": "open", "updated_at": updated_at, "result_type": "ticket",
            "generated_timestamp": 1, "metric_set": {"ticket_id": ticket_id}}


def search_page(*rows, next_page=None):
    """`rows` are (ticket id, updated_at) pairs."""
    return response({"count": len(rows), "next_page": next_page,
                     "results": [search_row(ticket_id, updated_at) for ticket_id, updated_at in rows]})


def search_pages(rows):
    """Pages of 100 rows, each pointing at the next page as Search does."""
    return [search_page(*rows[i:i + 100], next_page=f"{SEARCH_URL}?page={i // 100 + 2}")
            for i in range(0, len(rows), 100)]


def list_page(*tickets):
    return response({"tickets": list(tickets), "meta": {"has_more": False}})


def unprocessable():
    return ZendeskUnprocessableEntityError("HTTP-error-code: 422", Mock(status_code=422))


def catalog_entry(name, selected):
    return CatalogEntry(tap_stream_id=name, stream=name, schema={},
                        metadata=[{"breadcrumb": [], "metadata": {"selected": selected}}])


class FakeZendesk:
    """Stands in for http.call_api: answers Search and List Tickets from two queues and records every request."""

    def __init__(self, search=(), listed=()):
        self.search, self.listed = list(search), list(listed)
        self.requests = []

    def __call__(self, url, request_timeout, params, headers):
        self.requests.append((url, params))
        if url.startswith(SEARCH_URL):
            answer = self.search.pop(0) if self.search else search_page()
        else:
            answer = self.listed.pop(0) if self.listed else list_page()
        if isinstance(answer, Exception):
            raise answer
        return answer

    @property
    def search_requests(self):
        return [(url, params) for url, params in self.requests if url.startswith(SEARCH_URL)]

    @property
    def list_requests(self):
        return [(url, params) for url, params in self.requests if not url.startswith(SEARCH_URL)]

    @property
    def queries(self):
        return [params["query"] for _, params in self.search_requests if params]


def run_search(answers, start=BASE, end=BASE + WEEK, **config):
    """Run the real Search code for [start, end) and return the tickets it yields and the requests it made."""
    zendesk = FakeZendesk(search=answers)
    stream = streams.Tickets(config={**CONFIG, **config})
    with patch("tap_zendesk.http.call_api", side_effect=zendesk):
        tickets = list(stream.get_objects_search(start, end))
    return tickets, zendesk


def run_sync(state, zendesk, selected=("tickets",), **config):
    """Run the real tickets sync and return the (stream name, record) pairs it emits."""
    with ExitStack() as stack:
        for name in ["tickets", *streams.Tickets.children]:
            stack.enter_context(patch.object(
                streams.STREAMS[name], "stream", catalog_entry(name, name in selected)))
        stack.enter_context(patch("tap_zendesk.streams.tickets.singer.write_state"))
        stack.enter_context(patch("tap_zendesk.streams.tickets.time.sleep"))
        stack.enter_context(patch("tap_zendesk.http.call_api", side_effect=zendesk))
        records = list(streams.Tickets(config={**CONFIG, **config}).sync(state))
    return [(entry.tap_stream_id, record) for entry, record in records]


def tickets_state(bookmark):
    return {"bookmarks": {"tickets": {"generated_timestamp": bookmark}}}


def ticket_ids(records):
    return [record["id"] for name, record in records if name == "tickets"]


class TestWhichEndpointASyncReads(unittest.TestCase):
    def setUp(self):
        self.now = datetime.now(tz=timezone.utc).replace(microsecond=0)

    def test_first_sync_reads_from_the_start_date_to_now_with_search_only(self):
        start_date = iso(self.now - timedelta(days=3))
        older, newer = iso(self.now - timedelta(days=2)), iso(self.now - timedelta(days=1))
        zendesk = FakeZendesk(search=[search_page((1, older), (2, newer))])
        state = {}

        records = run_sync(state, zendesk, start_date=start_date)

        self.assertEqual(ticket_ids(records), [1, 2])
        self.assertEqual(zendesk.list_requests, [])
        self.assertEqual(len(zendesk.queries), 1)
        self.assertTrue(zendesk.queries[0].startswith(f"type:ticket updated>={start_date} "))
        search_end = utils.strptime_with_tz(zendesk.queries[0].rsplit("updated<", 1)[1])
        self.assertLess(abs(search_end - self.now), timedelta(minutes=1))

    def test_first_sync_bookmarks_the_latest_updated_at_seen(self):
        start_date = iso(self.now - timedelta(days=3))
        latest = iso(self.now - timedelta(days=1))
        zendesk = FakeZendesk(search=[search_page(
            (1, iso(self.now - timedelta(days=2))), (2, latest), (3, iso(self.now - timedelta(hours=30))))])
        state = {}

        run_sync(state, zendesk, start_date=start_date)

        bookmark = state["bookmarks"]["tickets"]["generated_timestamp"]
        self.assertEqual(utils.strptime_with_tz(bookmark), utils.strptime_with_tz(latest))

    def test_old_bookmark_reads_from_the_bookmark_with_search_only(self):
        bookmark = iso(self.now - timedelta(days=200))
        updated_at = iso(self.now - timedelta(days=199))
        zendesk = FakeZendesk(search=[search_page((1, updated_at))])
        state = tickets_state(bookmark)

        records = run_sync(state, zendesk)

        self.assertEqual(ticket_ids(records), [1])
        self.assertEqual(zendesk.list_requests, [])
        lookback_start = iso(utils.strptime_with_tz(bookmark) - SEARCH_LOOKBACK)
        self.assertTrue(zendesk.queries[0].startswith(f"type:ticket updated>={lookback_start} "))
        self.assertEqual(utils.strptime_with_tz(state["bookmarks"]["tickets"]["generated_timestamp"]),
                         utils.strptime_with_tz(updated_at))

    def test_recent_bookmark_reads_with_list_tickets_only(self):
        generated = self.now - timedelta(days=1)
        listed = {"id": 5, "status": "open", "generated_timestamp": int(generated.timestamp())}
        zendesk = FakeZendesk(listed=[list_page(listed)])
        state = tickets_state(iso(self.now - timedelta(days=10)))

        records = run_sync(state, zendesk)

        self.assertEqual(ticket_ids(records), [5])
        self.assertEqual(zendesk.search_requests, [])
        self.assertEqual(len(zendesk.list_requests), 1)
        self.assertEqual(utils.strptime_with_tz(state["bookmarks"]["tickets"]["generated_timestamp"]), generated)

    def test_bookmark_just_inside_the_age_limit_uses_list_tickets(self):
        bookmark = self.now - timedelta(days=SEARCH_BOOKMARK_AGE_DAYS) + timedelta(minutes=5)
        zendesk = FakeZendesk()
        run_sync(tickets_state(iso(bookmark)), zendesk)
        self.assertEqual(zendesk.search_requests, [])
        self.assertEqual(len(zendesk.list_requests), 1)

    def test_bookmark_just_outside_the_age_limit_uses_search(self):
        bookmark = self.now - timedelta(days=SEARCH_BOOKMARK_AGE_DAYS) - timedelta(minutes=5)
        zendesk = FakeZendesk()
        run_sync(tickets_state(iso(bookmark)), zendesk)
        self.assertEqual(zendesk.list_requests, [])
        self.assertTrue(zendesk.queries[0].startswith(f"type:ticket updated>={iso(bookmark - SEARCH_LOOKBACK)} "))

    def test_bookmark_with_an_offset_is_searched_in_utc(self):
        bookmark = self.now - timedelta(days=200)
        offset_bookmark = bookmark.astimezone(timezone(timedelta(hours=5, minutes=30))).isoformat()
        zendesk = FakeZendesk(search=[search_page((1, iso(bookmark + timedelta(days=1))))])

        records = run_sync(tickets_state(offset_bookmark), zendesk)

        self.assertEqual(ticket_ids(records), [1])
        self.assertTrue(offset_bookmark.endswith("+05:30"))
        self.assertTrue(zendesk.queries[0].startswith(f"type:ticket updated>={iso(bookmark - SEARCH_LOOKBACK)} "))
        for query in zendesk.queries:
            self.assertRegex(query, r"^type:ticket updated>=[\d\-T:]+Z updated<[\d\-T:]+Z$")

    def test_searched_ticket_carries_its_metric_set_to_ticket_metrics(self):
        updated_at = iso(self.now - timedelta(days=1))
        zendesk = FakeZendesk(search=[search_page((1, updated_at))])

        records = run_sync({}, zendesk, selected=("tickets", "ticket_metrics"),
                           start_date=iso(self.now - timedelta(days=3)))

        self.assertEqual([name for name, _ in records], ["tickets", "ticket_metrics"])
        self.assertEqual(records[0][1]["metric_set"], {"ticket_id": 1})
        self.assertEqual(records[1][1], {"ticket_id": 1})

    def test_unprocessable_list_tickets_request_fails_the_sync(self):
        zendesk = FakeZendesk(listed=[unprocessable()])
        with self.assertRaises(ZendeskUnprocessableEntityError):
            run_sync(tickets_state(iso(self.now - timedelta(days=10))), zendesk)


class TestSearchRequest(unittest.TestCase):
    def test_query_filters_on_updated_range_only(self):
        _, zendesk = run_search([search_page()])
        self.assertEqual(zendesk.queries, ["type:ticket updated>=2026-01-01T00:00:00Z updated<2026-01-08T00:00:00Z"])
        self.assertNotIn("status", zendesk.queries[0])

    def test_request_sideloads_metric_sets_and_sorts_by_updated_at_ascending(self):
        _, zendesk = run_search([search_page()])
        url, params = zendesk.search_requests[0]
        self.assertEqual(url, SEARCH_URL)
        self.assertEqual(params["include"], "tickets(metric_sets)")
        self.assertEqual((params["sort_by"], params["sort_order"]), ("updated_at", "asc"))

    def test_tickets_keep_their_nested_metric_set(self):
        tickets, _ = run_search([search_page((1, iso(BASE)), (2, iso(BASE + timedelta(hours=1))))])
        self.assertEqual([ticket["id"] for ticket in tickets], [1, 2])
        self.assertEqual(tickets[0]["metric_set"], {"ticket_id": 1})

    def test_transformer_drops_fields_missing_from_the_tickets_schema(self):
        schema = streams.Tickets(config=CONFIG).load_schema()
        with Transformer() as transformer:
            record = transformer.transform(search_row(1, iso(BASE)), schema)
        self.assertEqual(record["id"], 1)
        self.assertNotIn("result_type", record)

    def test_offset_bounds_are_converted_to_utc(self):
        india = timezone(timedelta(hours=5, minutes=30))
        _, zendesk = run_search([search_page()], start=BASE.astimezone(india), end=(BASE + WEEK).astimezone(india))
        self.assertEqual(zendesk.queries, [search_query(BASE, BASE + WEEK)])


class TestPageSize(unittest.TestCase):
    def test_make_page_size_even_rounds_odd_sizes_up(self):
        self.assertEqual([make_page_size_even(size) for size in (7, 8, 100, 1)], [8, 8, 100, 2])

    def test_search_asks_for_an_even_page_size(self):
        for configured, requested in ((7, 8), (8, 8), (100, 100), (None, 100)):
            with self.subTest(page_size=configured):
                _, zendesk = run_search([search_page()], page_size=configured)
                self.assertEqual(zendesk.search_requests[0][1]["per_page"], requested)

    def test_list_tickets_keeps_the_configured_page_size(self):
        zendesk = FakeZendesk()
        recent = iso(datetime.now(tz=timezone.utc) - timedelta(days=10))
        run_sync(tickets_state(recent), zendesk, page_size=7)
        self.assertEqual(zendesk.list_requests[0][1]["page[size]"], 7)


class TestSearchWindow(unittest.TestCase):
    @staticmethod
    def window(**config):
        return streams.Tickets(config={**CONFIG, **config}).get_search_window()

    def test_window_defaults_to_seven_days(self):
        self.assertEqual(self.window(), timedelta(days=7))

    def test_window_can_be_a_fraction_of_a_day(self):
        self.assertEqual(self.window(search_window_days=0.5), timedelta(hours=12))
        self.assertEqual(self.window(search_window_days=0.25), timedelta(hours=6))
        self.assertEqual(self.window(search_window_days="0.25"), timedelta(hours=6))

    def test_window_can_be_longer_than_the_default(self):
        self.assertEqual(self.window(search_window_days=30), timedelta(days=30))
        self.assertEqual(self.window(search_window_days="14"), timedelta(days=14))

    def test_invalid_window_falls_back_to_seven_days(self):
        for value in (0, "0", -1, "-2.5", "abc", None, "", [], float("inf"), float("nan")):
            with self.subTest(search_window_days=value):
                self.assertEqual(self.window(search_window_days=value), timedelta(days=7))

    def test_window_too_small_to_represent_uses_the_default(self):
        self.assertEqual(self.window(search_window_days=1e-12), timedelta(days=7))

    def test_range_is_split_into_one_query_per_window(self):
        for window_days, range_days, expected in ((None, 7, 1), (None, 8, 2), (0.5, 2, 4), ("0.25", 1, 4), (30, 60, 2)):
            with self.subTest(search_window_days=window_days, range_days=range_days):
                _, zendesk = run_search([], end=BASE + timedelta(days=range_days), search_window_days=window_days)
                self.assertEqual(len(zendesk.queries), expected)

    def test_windows_are_contiguous_and_the_last_one_ends_at_the_range_end(self):
        end = BASE + timedelta(days=16)
        _, zendesk = run_search([], end=end)
        self.assertEqual(zendesk.queries, [search_query(BASE, BASE + WEEK),
                                           search_query(BASE + WEEK, BASE + 2 * WEEK),
                                           search_query(BASE + 2 * WEEK, end)])


class TestSearchResultCap(unittest.TestCase):
    earlier = iso(BASE + timedelta(hours=1))
    later = iso(BASE + timedelta(hours=2))
    latest = iso(BASE + timedelta(hours=3))

    def filler(self, count, updated_at=None):
        return [(1000 + i, updated_at or self.earlier) for i in range(count)]

    def test_capped_window_restarts_from_the_last_ticket_to_the_same_window_end(self):
        capped = search_pages(self.filler(http.SEARCH_RESULT_CAP - 1) + [(1, self.later)])
        tickets, zendesk = run_search(capped + [search_page((1, self.later), (2, self.latest))])

        self.assertEqual(zendesk.queries, [search_query(BASE, BASE + WEEK),
                                           search_query(BASE + timedelta(hours=2), BASE + WEEK)])
        ids = [ticket["id"] for ticket in tickets]
        self.assertEqual(len(ids), http.SEARCH_RESULT_CAP + 1)
        self.assertEqual(ids[-2:], [1, 2])

    def test_capped_query_stops_paging_at_the_cap(self):
        capped = search_pages(self.filler(http.SEARCH_RESULT_CAP - 1) + [(1, self.later)])
        _, zendesk = run_search(capped)
        urls = [url for url, _ in zendesk.search_requests]
        self.assertEqual(urls, [SEARCH_URL] + [f"{SEARCH_URL}?page={page}" for page in range(2, 11)] + [SEARCH_URL])

    def test_restart_deduplicates_only_the_tickets_of_the_restart_timestamp(self):
        capped = search_pages(self.filler(http.SEARCH_RESULT_CAP - 2) + [(1, self.later), (2, self.later)])
        restarted = search_page((1, self.later), (2, self.later), (3, self.later), (1000, self.latest))
        tickets, _ = run_search(capped + [restarted])

        ids = [ticket["id"] for ticket in tickets]
        self.assertEqual(ids[-4:], [1, 2, 3, 1000])
        self.assertEqual((ids.count(1), ids.count(2), ids.count(3)), (1, 1, 1))
        # Ticket 1000 was updated again after the restart timestamp, so it is a new row
        self.assertEqual(ids.count(1000), 2)

    def test_fewer_tickets_than_the_cap_moves_to_the_next_window(self):
        rows = self.filler(http.SEARCH_RESULT_CAP - 1)
        tickets, zendesk = run_search(search_pages(rows), end=BASE + 2 * WEEK)
        self.assertEqual(len(tickets), http.SEARCH_RESULT_CAP - 1)
        self.assertEqual(zendesk.queries, [search_query(BASE, BASE + WEEK),
                                           search_query(BASE + WEEK, BASE + 2 * WEEK)])

    def test_start_steps_over_one_second_when_every_capped_ticket_shares_the_start(self):
        capped = search_pages(self.filler(http.SEARCH_RESULT_CAP, updated_at=iso(BASE)))
        tickets, zendesk = run_search(capped)
        self.assertEqual(len(tickets), http.SEARCH_RESULT_CAP)
        self.assertEqual(zendesk.queries, [search_query(BASE, BASE + WEEK),
                                           search_query(BASE + timedelta(seconds=1), BASE + WEEK)])

    def test_start_is_not_stepped_when_the_last_ticket_is_later_than_the_start(self):
        one_second_later = iso(BASE + timedelta(seconds=1))
        capped = search_pages(self.filler(http.SEARCH_RESULT_CAP - 1, updated_at=iso(BASE)) + [(1, one_second_later)])
        _, zendesk = run_search(capped)
        self.assertEqual(zendesk.queries[1], search_query(BASE + timedelta(seconds=1), BASE + WEEK))

        capped = search_pages(self.filler(http.SEARCH_RESULT_CAP - 1) + [(1, self.later)])
        _, zendesk = run_search(capped)
        self.assertEqual(zendesk.queries[1], search_query(BASE + timedelta(hours=2), BASE + WEEK))

    def test_stepped_start_still_emits_tickets_of_the_next_second(self):
        capped = search_pages(self.filler(http.SEARCH_RESULT_CAP, updated_at=iso(BASE)))
        next_second = iso(BASE + timedelta(seconds=1))
        tickets, _ = run_search(capped + [search_page((1000, next_second), (1, next_second))])
        self.assertEqual([ticket["id"] for ticket in tickets[-2:]], [1000, 1])


class TestUnprocessableSearchPage(unittest.TestCase):
    first_page = [(ticket_id, iso(BASE + timedelta(seconds=ticket_id))) for ticket_id in range(1, 101)]

    def test_422_on_a_later_page_restarts_from_the_last_ticket_received(self):
        answers = [search_page(*self.first_page, next_page=f"{SEARCH_URL}?page=2"), unprocessable(),
                   search_page(self.first_page[-1], (101, iso(BASE + timedelta(seconds=200))))]
        tickets, zendesk = run_search(answers)

        self.assertEqual([ticket["id"] for ticket in tickets], list(range(1, 102)))
        self.assertEqual(zendesk.queries, [search_query(BASE, BASE + WEEK),
                                           search_query(BASE + timedelta(seconds=100), BASE + WEEK)])

    def test_422_on_a_later_page_marks_the_cap_as_reached(self):
        answers = [search_page(*self.first_page, next_page=f"{SEARCH_URL}?page=2"), unprocessable()]
        with patch("tap_zendesk.http.call_api", side_effect=FakeZendesk(search=answers)):
            pages = list(http.get_search_results("example", "token", 10, "type:ticket"))
        self.assertEqual(len(pages), 2)
        self.assertNotIn(http.SEARCH_CAP_REACHED, pages[0])
        self.assertEqual(pages[1], {"results": [], http.SEARCH_CAP_REACHED: True})

    def test_422_after_tickets_that_share_the_start_steps_over_one_second(self):
        same_second = [(ticket_id, iso(BASE)) for ticket_id in range(1, 101)]
        answers = [search_page(*same_second, next_page=f"{SEARCH_URL}?page=2"), unprocessable()]
        _, zendesk = run_search(answers)
        self.assertEqual(zendesk.queries[1], search_query(BASE + timedelta(seconds=1), BASE + WEEK))

    def test_422_on_the_first_page_is_raised(self):
        with self.assertRaises(ZendeskUnprocessableEntityError):
            run_search([unprocessable()])

    def test_422_on_the_first_page_of_a_restarted_query_is_raised(self):
        answers = [search_page(*self.first_page, next_page=f"{SEARCH_URL}?page=2"), unprocessable(), unprocessable()]
        with self.assertRaises(ZendeskUnprocessableEntityError):
            run_search(answers)

    def test_422_from_another_endpoint_is_raised_without_a_retry(self):
        answer = Mock(status_code=422, json=Mock(return_value={"error": "Unprocessable"}))
        with patch("tap_zendesk.http.requests.get", return_value=answer) as get:
            with self.assertRaises(ZendeskUnprocessableEntityError):
                http.call_api("https://example.zendesk.com/api/v2/tickets", 10, params={}, headers={})
        self.assertEqual(get.call_count, 1)


class TestSearchPaging(unittest.TestCase):
    @staticmethod
    def pages(answers):
        zendesk = FakeZendesk(search=answers)
        with patch("tap_zendesk.http.call_api", side_effect=zendesk):
            return list(http.get_search_results("example", "token", 10, "type:ticket")), zendesk

    def test_next_page_is_followed_without_repeating_the_params(self):
        next_page = f"{SEARCH_URL}?page=2"
        pages, zendesk = self.pages([search_page((1, iso(BASE)), next_page=next_page),
                                     search_page((2, iso(BASE)))])
        self.assertEqual(len(pages), 2)
        self.assertEqual([url for url, _ in zendesk.requests], [SEARCH_URL, next_page])
        self.assertIsNone(zendesk.requests[1][1])

    def test_repeated_next_page_raises(self):
        page = search_page((1, iso(BASE)), next_page=f"{SEARCH_URL}?page=2")
        with self.assertRaisesRegex(ValueError, "Repeated 'next_page'"):
            self.pages([page, page, page])

    def test_empty_page_stops_paging_even_with_a_next_page(self):
        pages, zendesk = self.pages([response({"results": [], "next_page": f"{SEARCH_URL}?page=2"})])
        self.assertEqual(len(pages), 1)
        self.assertEqual(len(zendesk.requests), 1)

    def test_page_without_results_ends_the_window(self):
        tickets, zendesk = run_search([response({"count": 0})])
        self.assertEqual(tickets, [])
        self.assertEqual(len(zendesk.requests), 1)

    def test_next_page_on_another_host_is_rejected(self):
        page = search_page((1, iso(BASE)), next_page="https://other.zendesk.com/api/v2/search.json?page=2")
        with self.assertRaises(ValueError):
            self.pages([page])


if __name__ == "__main__":
    unittest.main()
