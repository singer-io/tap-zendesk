import asyncio
import time
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import Dict

import pytz
import singer
from singer import utils

from tap_zendesk import http
from tap_zendesk import metrics as zendesk_metrics
from tap_zendesk.streams.abstracts import (AUDITS_REQUEST_PER_MINUTE,
                                           CONCURRENCY_LIMIT, LOGGER,
                                           START_DATE_FORMAT, PaginatedStream)
from tap_zendesk.streams.side_conversations import SideConversations
from tap_zendesk.streams.ticket_audits import TicketAudits
from tap_zendesk.streams.ticket_comments import TicketComments
from tap_zendesk.streams.ticket_metric_events import TicketMetricEvents
from tap_zendesk.streams.ticket_metrics import TicketMetrics

SEARCH_STEP_DAYS = 7
# An account with no ticket updated within this age keeps an old bookmark, so each sync stays on Search
SEARCH_BOOKMARK_AGE_DAYS = 90
# Search can lag behind recent updates, so a Search sync starts this far before the bookmark
SEARCH_LOOKBACK = timedelta(minutes=15)


def make_page_size_even(page_size):
    """Return `page_size`, plus one when it is odd (7 becomes 8, 100 stays 100)."""
    return page_size + 1 if page_size % 2 else page_size


class Tickets(PaginatedStream):
    name = "tickets"
    replication_method = "INCREMENTAL"
    replication_key = "generated_timestamp"
    item_key = "tickets"
    endpoint = "tickets"
    pagination_type = "cursor"
    children = ['ticket_audits', 'ticket_metrics', 'ticket_metric_events', 'ticket_comments', 'side_conversations']

    def get_objects(self, *args, **kwargs):
        """
        Yield tickets from List Tickets. `include=metric_sets` side-loads metric sets either as
        a top-level collection keyed by `ticket_id` or nested in each ticket as `metric_set`;
        both are normalised to the nested form read by `sync`.
        """
        traversal_floor = kwargs.get("traversal_floor", None)

        pages = http.get_cursor_based(
            self.get_stream_endpoint(), http.get_credential(self.config),
            self.request_timeout, self.page_size, **kwargs)

        has_bookmark_surpassed = False

        for page in pages:
            if has_bookmark_surpassed:
                break
            metric_sets = {metric_set.get('ticket_id'): metric_set
                           for metric_set in page.get('metric_sets') or []}
            for ticket in self.get_nested_value(page, self.item_key, []) or []:
                if not ticket.get('metric_set') and ticket.get('id') in metric_sets:
                    ticket['metric_set'] = metric_sets[ticket['id']]
                current_ts = datetime.fromtimestamp(ticket.get('generated_timestamp'), tz=timezone.utc).replace(tzinfo=pytz.UTC)
                has_bookmark_surpassed = has_bookmark_surpassed or current_ts < traversal_floor
                yield ticket

    def get_search_window(self):
        """Length of one Search window from `search_window_days`, which can be a fraction of a day."""
        try:
            window = timedelta(days=float(self.config.get('search_window_days') or SEARCH_STEP_DAYS))
        except (TypeError, ValueError, OverflowError):
            window = timedelta(0)  # an invalid value uses the default window
        return window if window > timedelta(0) else timedelta(days=SEARCH_STEP_DAYS)

    def decide_sync_strategy(self, state, bookmark, traversal_floor):
        """Return the method that reads tickets: Search for a first sync or an old bookmark, else List Tickets."""
        if self.config.get('disable_archived_tickets') is True:  # any other value uses the default
            LOGGER.info("disable_archived_tickets is set: using List Tickets API")
            return self.get_objects

        now = datetime.now(tz=timezone.utc)
        # The bookmark is seeded with start_date before sync(), so a bookmark equal to it is a first sync
        start_date = utils.strptime_with_tz(self.config['start_date'])
        is_first_sync = bookmark == start_date

        if is_first_sync or bookmark <= now - timedelta(days=SEARCH_BOOKMARK_AGE_DAYS):
            # The lookback never goes before start_date, but a floor already before it is kept
            search_start = max(traversal_floor - SEARCH_LOOKBACK, min(traversal_floor, start_date))
            LOGGER.info("Using Search API to fetch tickets updated since %s in windows of %s",
                        search_start.isoformat(), self.get_search_window())
            return partial(self.get_objects_search, start=search_start, end=now)

        LOGGER.info("Using List Tickets API for bookmark %s", bookmark.isoformat())
        return self.get_objects

    def get_objects_search(self, start, end, **kwargs):
        """Yield every ticket updated in [start, end) from Search, restarting a query that reaches the cap."""
        window_start = start.astimezone(timezone.utc)
        end = end.astimezone(timezone.utc)
        window_length = self.get_search_window()
        emitted_ids = set()
        emitted_timestamp = None

        while window_start < end:
            window_end = min(window_start + window_length, end)
            query_start = window_start

            while query_start < window_end:
                LOGGER.info("Searching tickets updated between %s and %s", query_start.isoformat(), window_end.isoformat())
                query = (f"type:ticket updated>={query_start.strftime(START_DATE_FORMAT)} "
                         f"updated<{window_end.strftime(START_DATE_FORMAT)}")

                pages = http.get_search_results(
                    subdomain=self.config['subdomain'],
                    access_token=http.get_credential(self.config),
                    request_timeout=self.request_timeout,
                    query=query, page_size=make_page_size_even(self.page_size),
                    include='tickets(metric_sets)')

                record_count, last_updated_at, cap_reached = 0, None, False
                for page in pages:
                    cap_reached = cap_reached or bool(page.get(http.SEARCH_CAP_REACHED))
                    for ticket in page.get('results') or []:
                        record_count += 1
                        last_updated_at = ticket['updated_at']
                        if ticket['updated_at'] != emitted_timestamp:
                            emitted_ids.clear()
                            emitted_timestamp = ticket['updated_at']
                        if ticket['id'] not in emitted_ids:
                            emitted_ids.add(ticket['id'])
                            yield ticket

                # Exactly 1,000 results may have been cut off, so only fewer than 1,000 completes the window
                if not cap_reached and record_count < http.SEARCH_RESULT_CAP:
                    break

                last_updated = utils.strptime_with_tz(last_updated_at) if last_updated_at else query_start
                # Search filters in whole seconds, so tickets past the cap in one second cannot be queried apart
                if last_updated == query_start:
                    LOGGER.warning("Search returned %s tickets updated at %s: tickets past the limit in that second "
                                   "cannot be queried and are skipped", http.SEARCH_RESULT_CAP, query_start.isoformat())
                    query_start += timedelta(seconds=1)
                    emitted_ids.clear()
                    emitted_timestamp = None
                else:
                    query_start = last_updated

            window_start = window_end
            emitted_ids.clear()
            emitted_timestamp = None

    def sync(self, state, parent_obj: Dict = None): #pylint: disable=too-many-statements,too-many-nested-blocks

        bookmark = self.get_bookmark(state, self.name)
        max_generated_timestamp = bookmark

        audits_stream = TicketAudits(self.client, self.config)
        metrics_stream = TicketMetrics(self.client, self.config)
        metric_events_stream = TicketMetricEvents(self.client, self.config)
        comments_stream = TicketComments(self.client, self.config)
        side_conversations_stream = SideConversations(self.client, self.config)

        # Metric events keep their own `time` bookmark, which can differ from the
        # tickets bookmark (e.g. a previous sync advanced one but failed before the other).
        # An event is not expected after its ticket's generated_timestamp, so walking tickets
        # from the earlier of the two bookmarks cannot skip events in that gap.
        events_selected = metric_events_stream.is_selected()
        events_bookmark = metric_events_stream.get_bookmark(state, metric_events_stream.name) if events_selected else bookmark
        max_event_time = events_bookmark
        traversal_floor = min(bookmark, events_bookmark)

        # List Tickets does not include archived tickets, so neither they nor their
        # children are synced. Records are ordered by updated_at, which can differ from the
        # generated_timestamp bookmark, so the order is never relied upon: both bookmarks are
        # committed only after every page has been walked, never part way through.
        # Metric events are not requested here, as Zendesk documents that sideload for a single
        # ticket only; they are fetched per ticket instead.
        # https://developer.zendesk.com/documentation/ticketing/using-the-zendesk-api/side_loading/#supported-endpoints
        sync_strategy = self.decide_sync_strategy(state, bookmark, traversal_floor)
        read_with_search = sync_strategy != self.get_objects
        if read_with_search:
            # Tickets inside the lookback were synced before and are read again
            bookmark, events_bookmark, traversal_floor = (
                moment - SEARCH_LOOKBACK for moment in (bookmark, events_bookmark, traversal_floor))
        tickets = sync_strategy(params={
            'sort': '-updated_at',
            'include': 'metric_sets'
        }, traversal_floor=traversal_floor)

        if audits_stream.is_selected():
            LOGGER.info("Syncing ticket_audits per ticket...")

        if side_conversations_stream.is_selected():
            LOGGER.info("Syncing side_conversations_stream per ticket...")

        ticket_ids = []
        event_ticket_ids = []
        counter = 0
        start_time = time.time()

        def throttle():
            # Check if the number of records processed in a minute has reached the limit.
            nonlocal counter, start_time
            if counter >= AUDITS_REQUEST_PER_MINUTE:
                # Calculate elapsed time
                elapsed_time = time.time() - start_time

                # Calculate remaining time until the next minute, plus buffer of 2 more seconds
                remaining_time = max(0, 60 - elapsed_time + 2)

                # Sleep for the calculated time
                time.sleep(remaining_time)
                start_time = time.time()
                counter = 0

        def new_metric_events(ids):
            nonlocal max_event_time
            for events in self.sync_ticket_metric_events(metric_events_stream, ids):
                for event in events:
                    event_time = metric_events_stream.get_replication_datetime(event)
                    if event_time < events_bookmark:
                        continue
                    max_event_time = max(max_event_time, event_time)
                    zendesk_metrics.capture('ticket_metric_event')
                    metric_events_stream.count += 1
                    yield (metric_events_stream.stream, event)

        for ticket in tickets:
            zendesk_metrics.capture('ticket')

            # Search tickets are bookmarked on updated_at, List Tickets on generated_timestamp
            if read_with_search:
                generated_timestamp_dt = utils.strptime_with_tz(ticket['updated_at'])
            else:
                generated_timestamp_dt = datetime.fromtimestamp(ticket.get('generated_timestamp'), tz=timezone.utc).replace(tzinfo=pytz.UTC)

            if generated_timestamp_dt < traversal_floor:
                continue

            # Tickets older than the tickets bookmark are only walked to reach events
            # that the event bookmark has not yet covered.
            sync_ticket = generated_timestamp_dt >= bookmark

            if sync_ticket:
                max_generated_timestamp = max(max_generated_timestamp, generated_timestamp_dt)

                ticket.pop('fields', None) # NB: Fields is a duplicate of custom_fields, remove before emitting. If not present, default to None
                # yielding stream name with record in a tuple as it is used for obtaining only the parent records while sync
                if self.is_selected():
                    yield (self.stream, ticket)

            # Skip deleted tickets because they don't have audits or comments
            if ticket.get('status') == 'deleted':
                continue

            if sync_ticket and metrics_stream.is_selected() and ticket.get('metric_set'):
                zendesk_metrics.capture('ticket_metric')
                metrics_stream.count+=1
                yield (metrics_stream.stream, ticket["metric_set"])

            if events_selected and generated_timestamp_dt >= events_bookmark:
                event_ticket_ids.append(ticket["id"])
                if len(event_ticket_ids) >= CONCURRENCY_LIMIT:
                    yield from new_metric_events(event_ticket_ids)
                    event_ticket_ids = []
                    counter += CONCURRENCY_LIMIT
                    throttle()

            if not sync_ticket:
                continue

            if side_conversations_stream.is_selected():
                yield from side_conversations_stream.sync(state=state, parent_obj=ticket)

            # Check if the number of ticket IDs has reached the batch size.
            ticket_ids.append(ticket["id"])
            if len(ticket_ids) >= CONCURRENCY_LIMIT:
                # Process audits and comments in batches
                records = self.sync_ticket_audits_and_comments(
                    comments_stream, audits_stream, ticket_ids)
                for audits, comments in records:
                    for audit in audits:
                        yield audit
                    for comment in comments:
                        yield comment
                # Reset the list of ticket IDs after processing the batch.
                ticket_ids = []
                # Write state after processing the batch.
                singer.write_state(state)
                counter += CONCURRENCY_LIMIT
                throttle()

        # Check if there are any remaining ticket IDs after the loop.
        if ticket_ids:
            records = self.sync_ticket_audits_and_comments(comments_stream, audits_stream, ticket_ids)
            for audits, comments in records:
                for audit in audits:
                    yield audit
                for comment in comments:
                    yield comment

        if event_ticket_ids:
            yield from new_metric_events(event_ticket_ids)

        # Commit the bookmarks only once everything was fetched. Neither is ordered like the
        # cursor, so advancing mid-run could skip older records if the sync is interrupted.
        LOGGER.info("Tickets bookmark set to %s from the ticket %s", max_generated_timestamp.isoformat(),
                    'updated_at' if read_with_search else 'generated_timestamp')
        self.update_bookmark(state, self.name, utils.strftime(max_generated_timestamp))
        if events_selected:
            self.update_bookmark(state, metric_events_stream.name,
                                 utils.strftime(max_event_time), key=metric_events_stream.replication_key)

        self.emit_sub_stream_metrics(audits_stream)
        self.emit_sub_stream_metrics(metrics_stream)
        self.emit_sub_stream_metrics(metric_events_stream)
        self.emit_sub_stream_metrics(comments_stream)
        self.emit_sub_stream_metrics(side_conversations_stream)
        singer.write_state(state)

    def sync_ticket_metric_events(self, metric_events_stream, ticket_ids):
        return asyncio.run(metric_events_stream.sync_in_bulk(ticket_ids))

    def sync_ticket_audits_and_comments(self, comments_stream, audits_stream, ticket_ids):
        if comments_stream.is_selected() or audits_stream.is_selected():
            return asyncio.run(audits_stream.sync_in_bulk(ticket_ids, comments_stream))
        # Return empty list of audits and comments if not selected
        return [([], [])]

    def check_access(self):
        '''
        Check whether the permission was given to access stream resources or not.
        '''
        url = self.get_stream_endpoint()
        # Convert start_date parameter to timestamp to pass with request param
        start_time = datetime.strptime(self.config['start_date'], START_DATE_FORMAT).timestamp()

        http.call_api(url, self.request_timeout, params={'start_time': start_time, 'per_page': 1},
                      headers=http.build_headers(http.get_credential(self.config)))
