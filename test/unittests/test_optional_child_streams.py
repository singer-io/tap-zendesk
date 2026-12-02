import unittest
from unittest.mock import Mock, patch

from tap_zendesk import discover
from tap_zendesk.exceptions import ZendeskForbiddenError, ZendeskNotFoundError
from tap_zendesk.streams import SideConversations, TriggerRevisions, UserAttributeValues, UserIdentities

CONFIG = {"subdomain": "example", "access_token": "token", "start_date": "2024-01-01T00:00:00Z"}
NOT_FOUND = ZendeskNotFoundError("HTTP-error-code: 404, Error: The resource you have specified cannot be found.")
FORBIDDEN = ZendeskForbiddenError("HTTP-error-code: 403, Error: Forbidden")
PARENT_ID = 5

# (stream class, parent list path, parent list key, parent show path)
CASES = [
    (SideConversations, "tickets", "tickets", "tickets/5"),
    (TriggerRevisions, "triggers", "triggers", "triggers/5"),
    (UserAttributeValues, "users", "users", "users/5"),
]


def ok(payload):
    return Mock(json=Mock(return_value=payload))


class FakeApi:
    """Stands in for http.call_api, the client boundary, routing on the path after /api/v2/."""

    def __init__(self, routes):
        self.routes = routes
        self.paths = []

    def __call__(self, url, request_timeout=None, params=None, headers=None, **_kwargs):
        path = url.split("/api/v2/", 1)[1].split("?", 1)[0]
        self.paths.append(path)
        outcome = self.routes[path]
        if isinstance(outcome, Exception):
            raise outcome
        return ok(outcome)


def routes_for(stream, list_path, list_key, show_path, child, parents=True):
    child_path = stream.get_stream_endpoint(parent_obj={"id": PARENT_ID}).split("/api/v2/", 1)[1]
    return {
        list_path: {list_key: [{"id": PARENT_ID}] if parents else []},
        show_path: {},
        child_path: child,
    }, child_path


class TestOptionalChildAccessCheck(unittest.TestCase):
    """check_access must tell an unavailable feature from a deleted parent."""

    def _run(self, case, child, show=None, parents=True):
        cls, list_path, list_key, show_path = case
        stream = cls(None, dict(CONFIG))
        routes, child_path = routes_for(stream, list_path, list_key, show_path, child, parents)
        if show is not None:
            routes[show_path] = show
        api = FakeApi(routes)
        with patch("tap_zendesk.http.call_api", api):
            try:
                stream.check_access()
                error = None
            except Exception as err:  # pylint: disable=broad-except
                error = err
        return error, api, child_path

    def test_available_feature_passes(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                error, api, child_path = self._run(case, child={})
                self.assertIsNone(error)
                self.assertIn(child_path, api.paths)

    def test_child_404_with_existing_parent_means_feature_unavailable(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                error, _, _ = self._run(case, child=NOT_FOUND, show={})
                self.assertIsInstance(error, ZendeskNotFoundError)

    def test_child_404_with_deleted_parent_is_inconclusive_not_unavailable(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                error, api, _ = self._run(case, child=NOT_FOUND, show=NOT_FOUND)
                self.assertIsNone(error)
                self.assertIn(case[3], api.paths)

    def test_no_parent_records_is_inconclusive_and_does_not_probe_the_child(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                error, api, child_path = self._run(case, child=NOT_FOUND, parents=False)
                self.assertIsNone(error)
                self.assertNotIn(child_path, api.paths)

    def test_forbidden_child_propagates(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                error, _, _ = self._run(case, child=FORBIDDEN)
                self.assertIsInstance(error, ZendeskForbiddenError)

    def test_user_attribute_values_probes_with_an_agent(self):
        stream = UserAttributeValues(None, dict(CONFIG))
        seen = []

        def fake(url, request_timeout=None, params=None, headers=None, **_kwargs):
            seen.append((url.split("/api/v2/", 1)[1], params))
            return ok({"users": []})

        with patch("tap_zendesk.http.call_api", fake):
            stream.check_access()
        self.assertEqual(seen[0][0], "users")
        self.assertEqual(seen[0][1].get("role"), "agent")


class TestOptionalChildSync(unittest.TestCase):
    """get_objects must skip a deleted parent but stop at an unavailable feature."""

    def _stream(self, case, child, show):
        cls, list_path, list_key, show_path = case
        stream = cls(None, dict(CONFIG))
        routes, _ = routes_for(stream, list_path, list_key, show_path, child)
        routes[show_path] = show
        return stream, FakeApi(routes)

    def test_records_are_returned_when_available(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                cls = case[0]
                stream, api = self._stream(case, {cls.item_key: [{"id": 1}]}, {})
                with patch("tap_zendesk.http.call_api", api):
                    records = list(stream.get_objects(parent_obj={"id": PARENT_ID}))
                self.assertEqual(records, [{"id": 1}])

    def test_deleted_parent_is_skipped_and_stream_keeps_syncing(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                stream, api = self._stream(case, NOT_FOUND, NOT_FOUND)
                with patch("tap_zendesk.http.call_api", api):
                    records = list(stream.get_objects(parent_obj={"id": PARENT_ID}))
                self.assertEqual(records, [])
                self.assertFalse(stream.feature_unavailable)

    def test_unavailable_feature_is_skipped_with_a_warning_and_not_retried(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                stream, api = self._stream(case, NOT_FOUND, {})
                with patch("tap_zendesk.http.call_api", api), \
                     patch("tap_zendesk.streams.abstracts.LOGGER.warning") as warn:
                    self.assertEqual(list(stream.get_objects(parent_obj={"id": PARENT_ID})), [])
                    calls_after_first = len(api.paths)
                    self.assertEqual(list(stream.get_objects(parent_obj={"id": 6})), [])
                self.assertTrue(stream.feature_unavailable)
                warn.assert_called_once()
                self.assertEqual(len(api.paths), calls_after_first)

    def test_user_attribute_values_does_not_swallow_the_feature_404(self):
        """UserSubStreamMixin returns [] on any 404; for this stream that hid an unavailable feature."""
        stream, api = self._stream(CASES[2], NOT_FOUND, {})
        with patch("tap_zendesk.http.call_api", api):
            list(stream.get_objects(parent_obj={"id": PARENT_ID}))
        self.assertTrue(stream.feature_unavailable)

    def test_user_identities_keeps_its_unverified_user_behaviour(self):
        stream = UserIdentities(None, dict(CONFIG))
        with patch("tap_zendesk.http.call_api", side_effect=NOT_FOUND) as call:
            self.assertEqual(list(stream.get_objects(parent_obj={"id": PARENT_ID})), [])
        self.assertEqual(call.call_count, 1)


class TestOptionalChildDiscovery(unittest.TestCase):
    def _discover(self, case, child, show):
        cls, list_path, list_key, show_path = case
        stream = cls(None, dict(CONFIG))
        routes, _ = routes_for(stream, list_path, list_key, show_path, child)
        routes[show_path] = show
        with patch("tap_zendesk.http.call_api", FakeApi(routes)), \
             patch.dict("tap_zendesk.discover.STREAMS", {cls.name: cls}, clear=True):
            return discover.discover_streams(None, dict(CONFIG))

    def test_unavailable_feature_is_excluded_from_the_catalog(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                self.assertEqual(self._discover(case, NOT_FOUND, {}), [])

    def test_deleted_probe_parent_does_not_exclude_the_stream(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                result = self._discover(case, NOT_FOUND, NOT_FOUND)
                self.assertEqual([s["stream"] for s in result], [case[0].name])

    def test_available_stream_is_kept(self):
        for case in CASES:
            with self.subTest(stream=case[0].name):
                result = self._discover(case, {}, {})
                self.assertEqual([s["stream"] for s in result], [case[0].name])


if __name__ == "__main__":
    unittest.main()
