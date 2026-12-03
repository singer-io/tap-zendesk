import unittest
from unittest.mock import patch

from tap_zendesk import discover
from tap_zendesk.exceptions import ZendeskForbiddenError, ZendeskNotFoundError
from tap_zendesk.streams import (AccountAttributeDefinitions, AccountAttributes, Groups,
                                 ScheduleHolidays, Schedules)

CONFIG = {"subdomain": "example", "access_token": "token", "start_date": "2024-01-01T00:00:00Z"}
NOT_FOUND = ZendeskNotFoundError("HTTP-error-code: 404, Error: The resource you have specified cannot be found.")


class TestDiscoveryNotFound(unittest.TestCase):
    """A 404 from check_access must skip optional streams and still fail for essential ones."""

    def _discover(self, streams, not_found):
        classes = {cls.name: cls for cls in streams}
        patches = [patch.dict("tap_zendesk.discover.STREAMS", classes, clear=True)]
        for cls in streams:
            if cls in not_found:
                patches.append(patch.object(cls, "check_access", side_effect=NOT_FOUND))
            else:
                patches.append(patch.object(cls, "check_access"))
        for item in patches:
            item.start()
        try:
            return discover.discover_streams(None, dict(CONFIG))
        finally:
            for item in patches:
                item.stop()

    def test_routing_streams_are_optional(self):
        self.assertTrue(AccountAttributeDefinitions.is_optional)
        self.assertTrue(AccountAttributes.is_optional)

    def test_optional_stream_404_is_excluded(self):
        result = self._discover([Groups, AccountAttributeDefinitions, AccountAttributes],
                                not_found=[AccountAttributeDefinitions])
        self.assertEqual(sorted(s["stream"] for s in result), ["account_attributes", "groups"])

    def test_all_routing_streams_404_discovery_still_succeeds(self):
        result = self._discover([Groups, AccountAttributeDefinitions, AccountAttributes],
                                not_found=[AccountAttributeDefinitions, AccountAttributes])
        self.assertEqual([s["stream"] for s in result], ["groups"])

    def test_essential_stream_404_still_fails(self):
        with self.assertRaises(ZendeskNotFoundError):
            self._discover([Groups, AccountAttributeDefinitions], not_found=[Groups])

    def test_children_of_excluded_parent_are_dropped(self):
        """schedule_holidays has a no-op check_access, but needs schedules, so it goes too."""
        result = self._discover([Groups, Schedules, ScheduleHolidays], not_found=[Schedules])
        self.assertEqual([s["stream"] for s in result], ["groups"])

    def test_children_kept_when_parent_available(self):
        result = self._discover([Groups, Schedules, ScheduleHolidays], not_found=[])
        self.assertEqual(sorted(s["stream"] for s in result),
                         ["groups", "schedule_holidays", "schedules"])

    def test_children_dropped_when_parent_forbidden_and_optional(self):
        with patch.object(Schedules, "check_access", side_effect=ZendeskForbiddenError("403")), \
             patch.object(ScheduleHolidays, "check_access"), \
             patch.object(Groups, "check_access"), \
             patch.dict("tap_zendesk.discover.STREAMS",
                        {c.name: c for c in (Groups, Schedules, ScheduleHolidays)}, clear=True):
            result = discover.discover_streams(None, dict(CONFIG))
        self.assertEqual([s["stream"] for s in result], ["groups"])


if __name__ == "__main__":
    unittest.main()
