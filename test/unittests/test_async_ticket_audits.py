import unittest
from unittest.mock import patch, MagicMock
import asyncio
from aiohttp import ClientSession
from singer.catalog import CatalogEntry
from singer import utils

from tap_zendesk import streams
from tap_zendesk.exceptions import (
    ZendeskError,
    ZendeskNotFoundError,
    ZendeskInternalServerError
)


class TestASyncTicketAudits(unittest.TestCase):

    def make_catalog_entry(self, stream_name: str, selected: bool = True) -> CatalogEntry:
        """
        Utility to dynamically create a CatalogEntry for a given stream name and selection status.
        """
        return CatalogEntry(
            tap_stream_id=stream_name,
            stream=stream_name,
            schema={},
            metadata=[{
                "breadcrumb": [],
                "metadata": {"selected": selected}
            }]
        )

    @patch("tap_zendesk.metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.warning")
    def test_sync_audit_comment_both_selected(self, mock_capture, mock_warning):
        """
        Test that tap sync both ticket_audits and ticket_comments when both streams are selected.
        """
        # Mock the necessary data
        ticket_id = 1
        comments_stream = MagicMock()
        comments_stream.is_selected.return_value = True

        # Mock the responses for get_objects
        async def mock_get_objects(session, ticket_id):
            return [
                {
                    "id": ticket_id,
                    "events": [{"type": "Comment", "id": f"comment_{ticket_id}"}],
                    "created_at": "2023-01-01T00:00:00Z",
                    "via": "web",
                    "metadata": {},
                }
            ]

        instance = streams.TicketAudits(None, {})

        mock_audit_stream = self.make_catalog_entry(stream_name="ticket_audits", selected=True)
        instance.stream = mock_audit_stream

        # Run the sync method
        async def run_test():
            with patch.object(
                streams.TicketAudits, "get_objects", side_effect=mock_get_objects
            ):
                async with ClientSession() as session:
                    audit_records, comment_records = await instance.sync(
                        session, ticket_id, comments_stream
                    )

                    # Assertions
                    self.assertEqual(len(audit_records), 1)
                    self.assertEqual(len(comment_records), 1)
                    self.assertEqual(audit_records[0][1]["id"], 1)
                    self.assertEqual(
                        comment_records[0][1]["id"], f"comment_{ticket_id}"
                    )
                    self.assertEqual(
                        comment_records[0][1]["created_at"], "2023-01-01T00:00:00Z"
                    )
                    self.assertEqual(comment_records[0][1]["via"], "web")
                    self.assertEqual(comment_records[0][1]["metadata"], {})
                    self.assertEqual(comment_records[0][1]["ticket_id"], ticket_id)

        asyncio.run(run_test())

    @patch("tap_zendesk.metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.warning")
    def test_sync_comment_only_selected(self, mock_capture, mock_warning):
        """
        Test that tap sync just ticket_comments when only the comment stream is selected.
        """
        # Mock the necessary data
        ticket_id = 1
        comments_stream = MagicMock()
        comments_stream.is_selected.return_value = True

        # Mock the responses for get_objects
        async def mock_get_objects(session, ticket_id):
            return [
                {
                    "id": ticket_id,
                    "events": [{"type": "Comment", "id": f"comment_{ticket_id}"}],
                    "created_at": "2023-01-01T00:00:00Z",
                    "via": "web",
                    "metadata": {},
                }
            ]

        mock_audit_stream = self.make_catalog_entry(stream_name="ticket_audits", selected=False)
        instance = streams.TicketAudits(None, {})
        instance.stream = mock_audit_stream

        # Run the sync method
        async def run_test():
            with patch.object(
                streams.TicketAudits, "get_objects", side_effect=mock_get_objects
            ):
                async with ClientSession() as session:
                    audit_records, comment_records = await instance.sync(
                        session, ticket_id, comments_stream
                    )

                    # Assertions
                    self.assertEqual(len(audit_records), 0)
                    self.assertEqual(len(comment_records), 1)

        asyncio.run(run_test())

    @patch("tap_zendesk.metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.warning")
    def test_sync_audit_only_selected(self, mock_capture, mock_warning):
        """
        Test that tap sync just ticket_audits when only the audit stream is selected.
        """
        # Mock the necessary data
        ticket_id = 1
        comments_stream = MagicMock()
        comments_stream.is_selected.return_value = False

        # Mock the responses for get_objects
        async def mock_get_objects(session, ticket_id):
            return [
                {
                    "id": ticket_id,
                    "events": [{"type": "Comment", "id": f"comment_{ticket_id}"}],
                    "created_at": "2023-01-01T00:00:00Z",
                    "via": "web",
                    "metadata": {},
                }
            ]

        mock_audit_stream = self.make_catalog_entry(stream_name="ticket_audits", selected=True)
        instance = streams.TicketAudits(None, {})
        instance.stream = mock_audit_stream

        # Run the sync method
        async def run_test():
            with patch.object(
                streams.TicketAudits, "get_objects", side_effect=mock_get_objects
            ):
                async with ClientSession() as session:
                    audit_records, comment_records = await instance.sync(
                        session, ticket_id, comments_stream
                    )

                    # Assertions
                    self.assertEqual(len(audit_records), 1)
                    self.assertEqual(len(comment_records), 0)
                    self.assertEqual(audit_records[0][1]["id"], 1)

        asyncio.run(run_test())

    @patch("tap_zendesk.streams.Tickets.update_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_objects")
    @patch("tap_zendesk.streams.Tickets.check_access")
    @patch("tap_zendesk.streams.abstracts.singer.write_state")
    @patch("tap_zendesk.metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.info")
    @patch("tap_zendesk.streams.abstracts.Stream.is_selected")
    def test_sync_audits_comments_stream__both_not_selected(
        self,
        mock_is_selected,
        mock_info,
        mock_capture,
        mock_write_state,
        mock_check_access,
        mock_get_objects,
        mock_get_bookmark,
        mock_update_bookmark,
    ):
        """
        Test that sync does not extract records for audits and comments when both of them are not selected.
        """
        # Mock the necessary data
        state = {}
        bookmark = utils.strptime_with_tz("2023-01-01T00:00:00Z")
        tickets = [
            {"id": 1, "generated_timestamp": 1672531200, "updated_at": "2023-01-01T00:00:00Z", "fields": "duplicate"},
            {"id": 2, "generated_timestamp": 1672531300, "updated_at": "2023-01-01T00:01:40Z", "fields": "duplicate"},
        ]
        mock_get_bookmark.return_value = bookmark
        mock_get_objects.return_value = tickets
        mock_is_selected.return_value = False

        # Create an instance of the Tickets class
        instance = streams.Tickets(None, {})
        instance.is_selected = MagicMock(return_value=True)
        audits_stream = streams.TicketAudits(None, {})
        comments_stream = streams.TicketComments(None, {})
        instance.audits_stream = audits_stream
        instance.comments_stream = comments_stream

        # Run the sync method
        result = list(instance.sync(state))

        # Assertions
        self.assertEqual(len(result), 2)

    @patch('time.sleep')
    @patch("tap_zendesk.streams.Tickets.update_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_objects")
    @patch("tap_zendesk.streams.Tickets.check_access")
    @patch("tap_zendesk.streams.abstracts.singer.write_state")
    @patch("tap_zendesk.metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.info")
    @patch("tap_zendesk.streams.abstracts.Stream.is_selected")
    def test_sync_for_deleted_tickets(
        self,
        mock_is_selected,
        mock_info,
        mock_capture,
        mock_write_state,
        mock_check_access,
        mock_get_objects,
        mock_get_bookmark,
        mock_update_bookmark,
        mock_sleep
    ):
        """
        Test that sync does not extract records for audits and comments when both of them are not selected.
        """
        # Mock the necessary data
        state = {}
        bookmark = utils.strptime_with_tz("2023-01-01T00:00:00Z")
        tickets = [
            {"id": 1, "generated_timestamp": 1672531200, "updated_at": "2023-01-01T00:00:00Z", "fields": "duplicate", "status": "deleted"},
            {"id": 2, "generated_timestamp": 1672531300, "updated_at": "2023-01-01T00:01:40Z", "fields": "duplicate"},
            {"id": 3, "generated_timestamp": 1672531200, "updated_at": "2023-01-01T00:00:00Z", "fields": "duplicate", "status": "deleted"},
            {"id": 4, "generated_timestamp": 1672531300, "updated_at": "2023-01-01T00:01:40Z", "fields": "duplicate"}
        ]

        mock_get_bookmark.return_value = bookmark
        mock_get_objects.return_value = tickets
        mock_is_selected.return_value = True
        streams.tickets.AUDITS_REQUEST_PER_MINUTE = 4
        streams.tickets.CONCURRENCY_LIMIT = 2
        config = {
            'start_date': '2024-01-01T00:00:00Z',
            'subdomain': 'dummy',
            'access_token': 'dummy token'
        }

        # Create an instance of the Tickets class
        instance = streams.Tickets(None, config)
        instance.is_selected = MagicMock(return_value=True)
        instance.emit_sub_stream_metrics = MagicMock(return_value=None)
        instance.sync_ticket_audits_and_comments = MagicMock(return_value=[
            (['audit1', 'audit2'], ['comment1', 'comment2']),
            (['audit3'], ['comment3']),
        ])

        with patch("tap_zendesk.streams.side_conversations.SideConversations.sync", return_value=[]):
            # Run the sync method
            result = list(instance.sync(state))

        # Assertions
        self.assertEqual(mock_write_state.call_count, 2)
        # 4 tickets, 3 audits, 3 comments
        self.assertEqual(len(result), 10)

    @patch('tap_zendesk.streams.tickets.time.sleep')
    @patch("tap_zendesk.streams.Tickets.update_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_objects")
    @patch("tap_zendesk.streams.Tickets.check_access")
    @patch("tap_zendesk.streams.tickets.singer.write_state")
    @patch("tap_zendesk.streams.tickets.zendesk_metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.info")
    @patch("tap_zendesk.streams.abstracts.Stream.is_selected")
    def test_concurrency_for_audit_stream(
        self,
        mock_is_selected,
        mock_info,
        mock_capture,
        mock_write_state,
        mock_check_access,
        mock_get_objects,
        mock_get_bookmark,
        mock_update_bookmark,
        mock_sleep
    ):
        """
        Test that sync does not extract records for audits and comments when both of them are not selected.
        """
        # Mock the necessary data
        state = {}
        bookmark = utils.strptime_with_tz("2023-01-01T00:00:00Z")
        tickets = [
            {"id": 1, "generated_timestamp": 1672531200, "updated_at": "2023-01-01T00:00:00Z", "fields": "duplicate"},
            {"id": 2, "generated_timestamp": 1672531300, "updated_at": "2023-01-01T00:01:40Z", "fields": "duplicate"},
            {"id": 3, "generated_timestamp": 1672531200, "updated_at": "2023-01-01T00:00:00Z", "fields": "duplicate"},
            {"id": 4, "generated_timestamp": 1672531300, "updated_at": "2023-01-01T00:01:40Z", "fields": "duplicate"},
            {"id": 5, "generated_timestamp": 1672531300, "updated_at": "2023-01-01T00:01:40Z", "fields": "duplicate"},
            {"id": 6, "generated_timestamp": 1672531300, "updated_at": "2023-01-01T00:01:40Z", "fields": "duplicate"},
            {"id": 7, "generated_timestamp": 1672531300, "updated_at": "2023-01-01T00:01:40Z", "fields": "duplicate"},
            {"id": 8, "generated_timestamp": 1672531300, "updated_at": "2023-01-01T00:01:40Z", "fields": "duplicate"},
            {"id": 9, "generated_timestamp": 1672531300, "updated_at": "2023-01-01T00:01:40Z", "fields": "duplicate"}
        ]
        mock_get_bookmark.return_value = bookmark
        mock_get_objects.return_value = tickets
        mock_is_selected.return_value = True
        streams.tickets.CONCURRENCY_LIMIT = 2
        streams.tickets.AUDITS_REQUEST_PER_MINUTE = 4
        config = {
            'start_date': '2024-01-01T00:00:00Z',
            'subdomain': '34',
            'access_token': 'df'
        }
        # Create an instance of the Tickets class
        instance = streams.Tickets(None, config)
        instance.emit_sub_stream_metrics = MagicMock(return_value=None)
        instance.sync_ticket_audits_and_comments = MagicMock(return_value=[
            (['audit1', 'audit2'], ['comment1', 'comment2']),
            (['audit3', 'audit4'], ['comment3', 'comment4']),
        ])

        with patch("tap_zendesk.streams.side_conversations.SideConversations.sync", return_value=[]):
            result = list(instance.sync(state))

        # Assertions
        self.assertEqual(mock_write_state.call_count, 5)
        self.assertEqual(mock_sleep.call_count, 2)

    @patch("tap_zendesk.metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.warning")
    @patch(
        "tap_zendesk.streams.TicketAudits.get_objects",
        side_effect=ZendeskNotFoundError,
    )
    def test_audit_not_found(self, mock_capture, mock_warning, mock_get_objects):
        """
        Test that sync handles the case where the ticket is not found.
        """

        # Mock the necessary data
        ticket_id = 1

        comments_stream = MagicMock()
        comments_stream.is_selected.return_value = True

        instance = streams.TicketAudits("client", {})

        async def run_test():
            # Run the sync method
            async with ClientSession() as session:
                audit_records, comment_records = await instance.sync(
                    session, ticket_id, comments_stream
                )

                # Assertions
                self.assertEqual(len(audit_records), 0)
                self.assertEqual(len(comment_records), 0)

        asyncio.run(run_test())

    @patch("tap_zendesk.metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.warning")
    @patch(
        "tap_zendesk.streams.TicketAudits.get_objects",
        side_effect=ZendeskInternalServerError(
            "The server encountered an unexpected condition which prevented it from fulfilling the request."
        ),
    )
    def test_paginate_ticket_audits_exception(
        self, mock_capture, mock_warning, mock_get_objects
    ):
        """
        Test that sync handles generic exceptions thrown by paginate_ticket_audits method.
        """
        # Mock the necessary data
        ticket_id = 1

        comments_stream = MagicMock()
        comments_stream.is_selected.return_value = True

        instance = streams.TicketAudits("client", {})

        async def run_test():
            # Run the sync method
            async with ClientSession() as session:
                with self.assertRaises(ZendeskError) as context:
                    audit_records, comment_records = await instance.sync(
                        session, ticket_id, comments_stream
                    )

            self.assertEqual(
                str(context.exception),
                "The server encountered an unexpected condition which prevented it from fulfilling the request.",
            )

        asyncio.run(run_test())

    @patch("tap_zendesk.streams.http.paginate_ticket_audits")
    def test_get_objects_returns_item_key_records(self, mock_paginate):
        """
        get_objects should call http.paginate_ticket_audits and return the
        'audits' list from the response.
        """
        async def fake_paginate(*args, **kwargs):
            return {"audits": [{"id": 1}, {"id": 2}]}

        mock_paginate.side_effect = fake_paginate

        instance = streams.TicketAudits("client", {
            "access_token": "token",
            "subdomain": "acme",
        })

        async def run_test():
            async with ClientSession() as session:
                records = await instance.get_objects(session, 1)
                self.assertEqual(records, [{"id": 1}, {"id": 2}])

        asyncio.run(run_test())

    def test_sync_in_bulk_runs_concurrently_for_all_ticket_ids(self):
        """
        sync_in_bulk should create a session and call sync() concurrently for
        every ticket id, returning results in order.
        """
        instance = streams.TicketAudits("client", {})
        comments_stream = MagicMock()

        async def fake_sync(session, ticket_id, comments_stream_arg):
            return ([(instance.stream, {"id": ticket_id})], [])

        with patch.object(streams.TicketAudits, "sync", side_effect=fake_sync):
            async def run_test():
                results = await instance.sync_in_bulk([1, 2, 3], comments_stream)
                self.assertEqual(len(results), 3)
                self.assertEqual(results[0][0][0][1]["id"], 1)
                self.assertEqual(results[2][0][0][1]["id"], 3)

            asyncio.run(run_test())

    @patch("tap_zendesk.streams.TicketAudits.get_stream_endpoint")
    @patch("tap_zendesk.streams.http.call_api")
    def test_check_access_success(self, mock_call_api, mock_get_endpoint):
        """
        check_access should call http.call_api and pass through when it succeeds.
        """
        mock_get_endpoint.return_value = "https://example.zendesk.com/tickets/1/audits.json"
        instance = streams.TicketAudits("client", {"access_token": "token"})

        instance.check_access()

        mock_call_api.assert_called_once()

    @patch("tap_zendesk.streams.TicketAudits.get_stream_endpoint")
    @patch("tap_zendesk.streams.http.call_api")
    def test_check_access_swallows_404(self, mock_call_api, mock_get_endpoint):
        """
        check_access should silently ignore a ZendeskNotFoundError since the
        goal is only to verify read permission, not that ticket 1 exists.
        """
        mock_get_endpoint.return_value = "https://example.zendesk.com/tickets/1/audits.json"
        mock_call_api.side_effect = ZendeskNotFoundError("not found")
        instance = streams.TicketAudits("client", {"access_token": "token"})

        # Should not raise
        instance.check_access()

    @patch("tap_zendesk.streams.Tickets.update_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_objects")
    @patch("tap_zendesk.streams.tickets.singer.write_state")
    @patch("tap_zendesk.streams.tickets.zendesk_metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.info")
    def test_sync_yields_metric_set_when_metrics_stream_selected(
        self,
        mock_info,
        mock_capture,
        mock_write_state,
        mock_get_objects,
        mock_get_bookmark,
        mock_update_bookmark,
    ):
        """
        When metrics_stream is selected and a ticket carries a 'metric_set',
        sync must yield the metric_set record (lines 71-73 of tickets.py).
        """
        state = {}
        mock_get_bookmark.return_value = utils.strptime_with_tz("2023-01-01T00:00:00Z")
        mock_get_objects.return_value = [
            {
                "id": 1,
                "generated_timestamp": 1672531200, "updated_at": "2023-01-01T00:00:00Z",
                "fields": "duplicate",
                "metric_set": {"id": "m1"},
            },
        ]
        config = {
            'start_date': '2024-01-01T00:00:00Z',
            'subdomain': 'dummy',
            'access_token': 'dummy token',
        }
        instance = streams.Tickets(None, config)
        instance.is_selected = MagicMock(return_value=False)
        instance.emit_sub_stream_metrics = MagicMock(return_value=None)
        instance.sync_ticket_audits_and_comments = MagicMock(return_value=[([], [])])

        with patch("tap_zendesk.streams.ticket_metrics.TicketMetrics.is_selected", return_value=True), \
             patch("tap_zendesk.streams.ticket_metric_events.TicketMetricEvents.is_selected", return_value=False), \
             patch("tap_zendesk.streams.ticket_comments.TicketComments.is_selected", return_value=False), \
             patch("tap_zendesk.streams.ticket_audits.TicketAudits.is_selected", return_value=False), \
             patch("tap_zendesk.streams.side_conversations.SideConversations.is_selected", return_value=False):
            result = list(instance.sync(state))

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0][1], {"id": "m1"})

    @patch("tap_zendesk.streams.Tickets.update_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_objects")
    @patch("tap_zendesk.streams.tickets.singer.write_state")
    @patch("tap_zendesk.streams.tickets.zendesk_metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.info")
    def test_sync_emits_metric_events_fetched_per_ticket(
        self,
        mock_info,
        mock_capture,
        mock_write_state,
        mock_get_objects,
        mock_get_bookmark,
        mock_update_bookmark,
    ):
        """
        Metric events are fetched per ticket (the sideload is documented for a single
        ticket only), so sync() must emit what the per-ticket fetch returns.
        """
        state = {"bookmarks": {"ticket_metric_events": {"time": "2023-01-01T00:00:00Z"}}}
        mock_get_bookmark.return_value = utils.strptime_with_tz("2023-01-01T00:00:00Z")
        mock_get_objects.return_value = [
            {"id": 1, "generated_timestamp": 1672531200, "updated_at": "2023-01-01T00:00:00Z", "fields": "duplicate"},
        ]
        config = {
            'start_date': '2024-01-01T00:00:00Z',
            'subdomain': 'dummy',
            'access_token': 'dummy token',
        }
        instance = streams.Tickets(None, config)
        instance.is_selected = MagicMock(return_value=False)
        instance.emit_sub_stream_metrics = MagicMock(return_value=None)
        instance.sync_ticket_audits_and_comments = MagicMock(return_value=[([], [])])
        instance.sync_ticket_metric_events = MagicMock(return_value=[[
            {"id": 1, "type": "agent_work_time", "time": "2023-01-01T00:00:01Z"},
            {"id": 2, "type": "agent_work_time", "time": "2023-01-01T00:00:02Z"},
            {"id": 3, "type": "pausable_update_time", "time": "2023-01-01T00:00:03Z"},
        ]])

        with patch("tap_zendesk.streams.ticket_metrics.TicketMetrics.is_selected", return_value=False), \
             patch("tap_zendesk.streams.ticket_metric_events.TicketMetricEvents.is_selected", return_value=True), \
             patch("tap_zendesk.streams.ticket_comments.TicketComments.is_selected", return_value=False), \
             patch("tap_zendesk.streams.ticket_audits.TicketAudits.is_selected", return_value=False), \
             patch("tap_zendesk.streams.side_conversations.SideConversations.is_selected", return_value=False):
            result = list(instance.sync(state))

        self.assertEqual(len(result), 3)
        yielded_ids = sorted(record["id"] for _, record in result)
        self.assertEqual(yielded_ids, [1, 2, 3])
        instance.sync_ticket_metric_events.assert_called_once()
        self.assertEqual(instance.sync_ticket_metric_events.call_args.args[1], [1])
        metric_event_captures = [call for call in mock_capture.call_args_list if call.args == ('ticket_metric_event',)]
        self.assertEqual(len(metric_event_captures), 3)
        mock_update_bookmark.assert_any_call(
            state, "ticket_metric_events", "2023-01-01T00:00:03.000000Z", key="time")

    @patch("tap_zendesk.streams.Tickets.update_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_bookmark")
    @patch("tap_zendesk.streams.Tickets.get_objects")
    @patch("tap_zendesk.streams.tickets.singer.write_state")
    @patch("tap_zendesk.streams.tickets.zendesk_metrics.capture")
    @patch("tap_zendesk.streams.abstracts.LOGGER.info")
    def test_sync_skips_tickets_older_than_bookmark(
        self,
        mock_info,
        mock_capture,
        mock_write_state,
        mock_get_objects,
        mock_get_bookmark,
        mock_update_bookmark,
    ):
        """
        GET /api/v2/tickets ignores `start_time`, so sync() must filter out
        (and not re-process children for) any ticket older than the bookmark itself,
        regardless of the order records are returned in.
        """
        state = {}
        mock_get_bookmark.return_value = utils.strptime_with_tz("2023-01-01T00:00:00Z")
        mock_get_objects.return_value = [
            {"id": 1, "generated_timestamp": 1522723243, "updated_at": "2018-04-03T02:40:43Z", "fields": "duplicate"},  # 2018, older than bookmark
            {"id": 2, "generated_timestamp": 1672531200, "updated_at": "2023-01-01T00:00:00Z", "fields": "duplicate"},  # 2023-01-01, matches bookmark
            {"id": 3, "generated_timestamp": 1672617600, "updated_at": "2023-01-02T00:00:00Z", "fields": "duplicate"},  # 2023-01-02, newer than bookmark
        ]
        config = {
            'start_date': '2024-01-01T00:00:00Z',
            'subdomain': 'dummy',
            'access_token': 'dummy token',
        }
        instance = streams.Tickets(None, config)
        instance.is_selected = MagicMock(return_value=True)
        instance.emit_sub_stream_metrics = MagicMock(return_value=None)
        instance.sync_ticket_audits_and_comments = MagicMock(return_value=[([], [])])

        with patch("tap_zendesk.streams.ticket_metrics.TicketMetrics.is_selected", return_value=False), \
             patch("tap_zendesk.streams.ticket_metric_events.TicketMetricEvents.is_selected", return_value=False), \
             patch("tap_zendesk.streams.ticket_comments.TicketComments.is_selected", return_value=False), \
             patch("tap_zendesk.streams.ticket_audits.TicketAudits.is_selected", return_value=False), \
             patch("tap_zendesk.streams.side_conversations.SideConversations.is_selected", return_value=False):
            result = list(instance.sync(state))

        synced_ticket_ids = {record.get("id") for _, record in result}
        self.assertEqual(synced_ticket_ids, {2, 3})

    def test_sync_ticket_audits_and_comments_runs_asyncio_when_selected(self):
        """
        sync_ticket_audits_and_comments should invoke asyncio.run(sync_in_bulk(...))
        (line 125 of tickets.py) when either sub-stream is selected.
        """
        config = {
            'start_date': '2024-01-01T00:00:00Z',
            'subdomain': 'dummy',
            'access_token': 'dummy token',
        }
        instance = streams.Tickets(None, config)
        comments_stream = MagicMock()
        comments_stream.is_selected.return_value = True
        audits_stream = MagicMock()
        audits_stream.is_selected.return_value = False

        async def fake_sync_in_bulk(ticket_ids, comments_stream_arg):
            return [(["audit1"], ["comment1"])]

        audits_stream.sync_in_bulk = fake_sync_in_bulk

        result = instance.sync_ticket_audits_and_comments(comments_stream, audits_stream, [1, 2])

        self.assertEqual(result, [(["audit1"], ["comment1"])])
