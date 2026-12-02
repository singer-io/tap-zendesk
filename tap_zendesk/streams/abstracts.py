import os
import json
from datetime import timezone
from typing import Dict, Any
from urllib.parse import urljoin
from zenpy.lib.exception import APIException
import singer
from singer import (
    metadata,
    utils
)
from singer.metrics import Point
from tap_zendesk import http
from tap_zendesk.exceptions import ZendeskForbiddenError, ZendeskNotFoundError


LOGGER = singer.get_logger()
KEY_PROPERTIES = ['id']

DEFAULT_PAGE_SIZE = 100
REQUEST_TIMEOUT = 300
CONCURRENCY_LIMIT = 20
# Reference: https://developer.zendesk.com/api-reference/introduction/rate-limits/#endpoint-rate-limits:~:text=List%20Audits%20for,requests%20per%20minute
AUDITS_REQUEST_PER_MINUTE = 450
START_DATE_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
HEADERS = {
    'Content-Type': 'application/json',
    'Accept': 'application/json',
}
CUSTOM_TYPES = {
    'text': 'string',
    'textarea': 'string',
    'date': 'string',
    'regexp': 'string',
    'dropdown': 'string',
    'integer': 'integer',
    'decimal': 'number',
    'checkbox': 'boolean',
    'lookup': 'integer',
}

def get_abs_path(path):
    return os.path.join(os.path.dirname(os.path.realpath(__file__)), path)

def process_custom_field(field):
    """ Take a custom field description and return a schema for it. """
    if field.type not in CUSTOM_TYPES:
        LOGGER.critical("Discovered unsupported type for custom field %s (key: %s): %s",
                        field.title, field.key, field.type)

    json_type = CUSTOM_TYPES.get(field.type, "string")
    field_schema = {'type': [json_type, 'null']}
    if field.type == 'date':
        field_schema['format'] = 'datetime'
    if field.type == 'dropdown':
        field_schema['enum'] = [o.value for o in field.custom_field_options]

    return field_schema


class Stream():
    name = None
    replication_method = None
    replication_key = None
    key_properties = KEY_PROPERTIES
    stream = None
    endpoint = None
    request_timeout = None
    page_size = None
    parent = ""
    children = []
    count = 0
    # Streams with is_optional=True depend on a specific plan tier or paid add-on.
    # A 403 or 404 on these during discovery excludes them from the catalog rather than
    # blocking connection creation.
    is_optional = False

    def __init__(self, client=None, config=None):
        self.client = client
        self.config = config
        self.metadata = None
        self.params = {}
        self.child_to_sync = []
        # Set and pass request timeout to config param `request_timeout` value.
        config_request_timeout = self.config.get('request_timeout')
        if config_request_timeout and float(config_request_timeout):
            self.request_timeout = float(config_request_timeout)
        else:
            self.request_timeout = REQUEST_TIMEOUT # If value is 0,"0","" or not passed then it set default to 300 seconds.

        # To avoid infinite loop behavior we should not configure search window less than 2
        if config.get('search_window_size') and int(config.get('search_window_size')) < 2:
            raise ValueError('Search window size cannot be less than 2')

        config_page_size = self.config.get('page_size')
        if config_page_size and 1 <= int(config_page_size) <= 1000: # Zendesk's max page size
            self.page_size = int(config_page_size)
        else:
            self.page_size = DEFAULT_PAGE_SIZE

    def get_bookmark(self, state, stream: str, key: Any = None):
        return utils.strptime_with_tz(
            singer.get_bookmark(
                state,
                stream,
                key or self.replication_key,
                self.config["start_date"]
            )
        )

    def update_bookmark(self, state, stream: str, value, key: Any = None):
        current_bookmark = utils.strptime_with_tz(
            singer.get_bookmark(
                state,
                stream,
                key or self.replication_key,
                self.config["start_date"]
            )
        )
        value_dt = utils.strptime_with_tz(value) if isinstance(value, str) else value
        current_dt = utils.strptime_with_tz(current_bookmark) if isinstance(current_bookmark, str) else current_bookmark
        value = max(current_dt, value_dt)
        if value.tzinfo != timezone.utc:
            value = value.astimezone(timezone.utc)

        formatted_value = value.strftime('%Y-%m-%dT%H:%M:%SZ')
        singer.write_bookmark(
            state,
            stream,
            key or self.replication_key,
            formatted_value
        )

    def load_schema(self):
        schema_file = os.path.join("..", "schemas", f"{self.name}.json")
        with open(get_abs_path(schema_file), encoding='UTF-8') as f:
            schema = json.load(f)
        return self._add_custom_fields(schema)

    def _add_custom_fields(self, schema):
        return schema

    def load_metadata(self):
        schema = self.load_schema()
        mdata = metadata.new()

        mdata = metadata.write(mdata, (), 'table-key-properties', self.key_properties)
        mdata = metadata.write(mdata, (), 'forced-replication-method', self.replication_method)

        parent_tap_stream_id = getattr(self, "parent", None)
        if parent_tap_stream_id:
            mdata = metadata.write(mdata, (), 'parent-tap-stream-id', parent_tap_stream_id)

        if self.replication_key:
            mdata = metadata.write(mdata, (), 'valid-replication-keys', [self.replication_key])

        for field_name in schema['properties'].keys():
            if field_name in self.key_properties or field_name == self.replication_key:
                mdata = metadata.write(mdata, ('properties', field_name), 'inclusion', 'automatic')
            else:
                mdata = metadata.write(mdata, ('properties', field_name), 'inclusion', 'available')

        return metadata.to_list(mdata)

    def is_selected(self):
        self.metadata = metadata.to_map(self.stream.metadata)
        return metadata.get(self.metadata, (), "selected")

    def check_access(self):
        '''
        Check whether the permission was given to access stream resources or not.
        '''
        url = self.get_stream_endpoint()

        http.call_api(url, self.request_timeout, params={'per_page': 1},
                      headers=http.build_headers(http.get_credential(self.config)))

    def update_params(self, **kwargs) -> None:  # pylint: disable=unused-argument
        """
        Update params for the stream
        """
        self.params = {}    # Reset before each sync

    def get_stream_endpoint(self, **kwargs) -> str:
        """
        Build the full API URL by joining the static BASE_URL and dynamic endpoint
        """
        format_values = self.config.copy()
        try:
            http.validate_subdomain(format_values["subdomain"])
            base_url = http.BASE_URL.format(**format_values)
            endpoint_path = self.endpoint.format(**kwargs)
        except KeyError as e:
            raise ValueError(f"Missing required placeholder in config: {e}") from e
        url = urljoin(base_url + '/', endpoint_path.lstrip('/'))
        http.validate_url(url, base_url)
        return url

    def modify_object(self, record: Dict, **_kwargs) -> Dict:
        """
        Modify the record before writing to the stream
        """
        return record

    def get_replication_datetime(self, record: Dict):
        """
        Extract and parse the replication value from a record.

        Raises ValueError if the replication key is missing from the record.
        """
        replication_value = record.get(self.replication_key)
        if replication_value is None:
            raise ValueError(
                f"Record has missing replication key '{self.replication_key}': {record}"
            )

        return (
            utils.strptime_with_tz(replication_value)
            if isinstance(replication_value, str)
            else replication_value
        )

    def get_nested_value(self, data, key_path, default=None):
        """
        Recursively get a value from nested dicts using dot-separated key path.
        """
        keys = key_path.split(".")
        for key in keys:
            if isinstance(data, dict):
                data = data.get(key, default)
            else:
                return default
        return data

    def emit_sub_stream_metrics(self, sub_stream):
        if sub_stream.is_selected():
            singer.metrics.log(LOGGER, Point(metric_type='counter',
                                                metric=singer.metrics.Metric.record_count,
                                                value=sub_stream.count,
                                                tags={'endpoint':sub_stream.stream.tap_stream_id}))
            sub_stream.count = 0

class PaginatedStream(Stream):
    pagination_type = None
    item_key = None
    endpoint = None

    def get_objects(self, **kwargs):
        parent_obj = kwargs.get('parent_obj', {})
        url = self.get_stream_endpoint(parent_obj=parent_obj)

        pagination_methods = {
            "cursor": http.get_cursor_based,
            "offset": http.get_offset_based,
        }

        pagination_func = pagination_methods.get(self.pagination_type)
        if pagination_func is None:
            raise ValueError(f"Unsupported pagination type: {self.pagination_type}")

        pages = pagination_func(
            url,
            http.get_credential(self.config),
            self.request_timeout,
            self.page_size,
            **kwargs
        )

        for page in pages:
            raw_records = self.get_nested_value(page, self.item_key, [])
            if isinstance(raw_records, dict):
                yield from [raw_records]

            elif isinstance(raw_records, list):
                yield from raw_records

            else:
                yield from []

    def process_records(self, state: Dict, raw_records, parent_obj: Dict = None):
        """
        Apply replication filtering, child sync, and bookmark updates to an
        already-retrieved sequence of raw records. This is split out from
        `sync` so that callers who can fetch `raw_records` more efficiently
        (e.g. concurrently for multiple parents) can reuse the same
        filtering/bookmarking logic.
        """
        bookmark_date = self.get_bookmark(state, self.name)
        current_max_bookmark_date = bookmark_date

        for record in raw_records:
            record = self.modify_object(record, parent_record=parent_obj)
            if self.replication_method == "INCREMENTAL":
                replication_datetime = self.get_replication_datetime(record)

                if replication_datetime >= bookmark_date:
                    current_max_bookmark_date = max(
                        current_max_bookmark_date, replication_datetime
                    )
                    if self.is_selected():
                        self.count += 1
                        yield (self.stream, record)

                    for child in self.child_to_sync:
                        yield from child.sync(state=state, parent_obj=record)
                        self.emit_sub_stream_metrics(child)
            elif self.replication_method == "FULL_TABLE":
                if self.is_selected():
                    self.count += 1
                    yield (self.stream, record)

                for child in self.child_to_sync:
                    yield from child.sync(state=state, parent_obj=record)
                    self.emit_sub_stream_metrics(child)
            else:
                raise ValueError(f"Unknown replication method: {self.replication_method}")

        if self.replication_method == "INCREMENTAL":
            self.update_bookmark(state, self.name, current_max_bookmark_date)

    def sync(self, state: Dict, parent_obj: Dict = None):
        """
        Implementation for `type: Paginated` stream.
        """
        self.update_params(state=state)
        yield from self.process_records(
            state,
            self.get_objects(params=self.params, parent_obj=parent_obj),
            parent_obj=parent_obj
        )

class CursorBasedExportStream(Stream):
    endpoint = None
    item_key = None

    def get_objects(self, start_time, side_load=None):
        '''
        Retrieve objects from the incremental exports endpoint using cursor based pagination
        '''
        url = self.get_stream_endpoint()
        for page in http.get_incremental_export(url, http.get_credential(self.config), self.request_timeout, start_time, side_load):
            yield from page[self.item_key]

    def sync(self, state, parent_obj: Dict = None):
        bookmark_date = self.get_bookmark(state, self.name)
        current_max_bookmark_date = bookmark_date
        epoch_bookmark = int(bookmark_date.timestamp())
        records = self.get_objects(epoch_bookmark)

        for record in records:
            record = self.modify_object(record, parent_record=parent_obj)
            if self.replication_method == "INCREMENTAL":
                replication_datetime = self.get_replication_datetime(record)

                if replication_datetime >= bookmark_date:
                    current_max_bookmark_date = max(
                        current_max_bookmark_date, replication_datetime
                    )
                    if self.is_selected():
                        self.count += 1
                        yield (self.stream, record)

                    for child in self.child_to_sync:
                        yield from child.sync(state=state, parent_obj=record)
                        self.emit_sub_stream_metrics(child)
            elif self.replication_method == "FULL_TABLE":
                if self.is_selected():
                    self.count += 1
                    yield (self.stream, record)

                for child in self.child_to_sync:
                    yield from child.sync(state=state, parent_obj=record)
                    self.emit_sub_stream_metrics(child)
            else:
                raise ValueError(f"Unknown replication method: {self.replication_method}")
        if self.replication_method == "INCREMENTAL":
            self.update_bookmark(state, self.name, current_max_bookmark_date)

def raise_or_log_zenpy_apiexception(schema, stream, e):
    # There are multiple tiers of Zendesk accounts. Some of them have
    # access to `custom_fields` and some do not. This is the specific
    # error that appears to be return from the API call in the event that
    # it doesn't have access.
    if not isinstance(e, APIException):
        raise ValueError("Called with a bad exception type") from e

    #If read permission is not available in OAuth access_token, then it returns the below error.
    if json.loads(e.args[0]).get('description') == "Missing the following required scopes: read":
        LOGGER.warning("The account credentials supplied do not have access to `%s` custom fields.",
                       stream)
        return schema
    error = json.loads(e.args[0]).get('error')
    # check if the error is of type dictionary and the message retrieved from the dictionary
    # is the expected message. If so, only then print the logger message and return the schema
    if isinstance(error, dict) and error.get('message', None) == "Access to this resource is restricted. Please contact the account administrator for assistance.":
        LOGGER.warning("The account credentials supplied do not have access to `%s` custom fields.",
                       stream)
        return schema
    else:
        raise e


def raise_forbidden_if_access_denied(e):
    """
    Convert a Zenpy APIException that signals a 403-type access denial into a
    ZendeskForbiddenError so that discover.py can handle it uniformly via
    the ``is_optional`` flag.

    Raises ZendeskForbiddenError when the exception indicates the account lacks
    the required scope or plan access; re-raises the original exception otherwise.
    """
    try:
        args0 = json.loads(e.args[0])
        err = args0.get('error')
        description = args0.get('description', '')
    except (json.JSONDecodeError, ValueError, IndexError) as exc:
        raise e from exc
    if (isinstance(err, dict) and err.get('message') == "Access to this resource is restricted. Please contact the account administrator for assistance.") \
            or description == "Missing the following required scopes: read":
        raise ZendeskForbiddenError(str(e)) from None
    raise e

class ParentChildBookmarkMixin:
    """
    Mixin to extend bookmark handling for streams with child streams.
    """
    def update_bookmark(self, state: Dict, stream: str, value: Any = None) -> Dict:
        """
        Write the bookmark value to the parent and all incremental children.

        The parent's traversal bookmark must be persisted whenever it is being
        walked to reach a selected child stream (`self.child_to_sync` is
        populated only with selected children), even if the parent stream
        itself is not selected for extraction. Otherwise the parent would be
        re-scanned from `start_date` on every sync purely to reach its
        children, since `is_selected()` alone continues to gate whether the
        parent's own records are yielded.
        """
        if self.is_selected() or self.child_to_sync:
            super().update_bookmark(state, stream, value=value)

        for child in self.child_to_sync:
            if not child.is_selected():
                continue
            if getattr(child, "replication_method", "").upper() == "FULL_TABLE":
                continue

            child_bookmarks = state.get("bookmarks", {}).get(child.name, {})
            if child.replication_key not in child_bookmarks:
                super().update_bookmark(
                    state,
                    stream=child.name,
                    value=self.config["start_date"],
                    key=child.replication_key
                )

        return state

class ChildBookmarkMixin:
    def get_bookmark(self, state: Dict, stream: Any = None) -> int:
        """
        Return initial bookmark value only for the child stream.
        """
        if not self.bookmark_value:
            self.bookmark_value = super().get_bookmark(state, stream)

        return self.bookmark_value


class OptionalChildFeatureMixin:
    """
    Feature-aware access check and 404 handling for optional child streams whose endpoint
    needs a parent id (so the generic check_access cannot probe them).

    A 404 on a child endpoint is ambiguous: the parent record may have been deleted, or the
    account may not have the feature. The two are told apart by asking for the parent record:
    if it still exists, the 404 means the feature is unavailable.

    Subclasses set `parent_list_endpoint`, `parent_list_item_key` and `parent_show_endpoint`
    (with an `{id}` placeholder), and optionally `parent_list_params`.
    """
    parent_list_endpoint = None
    parent_list_item_key = None
    parent_show_endpoint = None
    parent_list_params = {}
    feature_unavailable = False

    def _api_url(self, path):
        format_values = self.config.copy()
        http.validate_subdomain(format_values["subdomain"])
        base_url = http.BASE_URL.format(**format_values)
        url = urljoin(base_url + '/', path.lstrip('/'))
        http.validate_url(url, base_url)
        return url

    def _get(self, url, params=None):
        return http.call_api(url, self.request_timeout, params=params,
                             headers=http.build_headers(http.get_credential(self.config)))

    def _first_parent_id(self):
        """Return the id of one existing parent record, or None when there is none."""
        params = {'per_page': 1, **self.parent_list_params}
        records = self._get(self._api_url(self.parent_list_endpoint), params).json().get(
            self.parent_list_item_key) or []
        return records[0].get('id') if records else None

    def _parent_exists(self, parent_id):
        try:
            self._get(self._api_url(self.parent_show_endpoint.format(id=parent_id)))
        except ZendeskNotFoundError:
            return False
        return True

    def check_access(self):
        """
        Probe the child endpoint with a real parent record. Raises ZendeskNotFoundError only
        when the parent exists but the child endpoint is not found, i.e. the feature is not
        available. Other errors, such as a 403, propagate to discovery unchanged. When there is
        no parent record to probe with, or the parent vanished, the result is inconclusive and
        the stream is kept.
        """
        parent_id = self._first_parent_id()
        if parent_id is None:
            return
        try:
            self._get(self.get_stream_endpoint(parent_obj={'id': parent_id}), {'per_page': 1})
        except ZendeskNotFoundError:
            if self._parent_exists(parent_id):
                raise
            LOGGER.info("Stream '%s': probe parent %s no longer exists; access check inconclusive.",
                        self.name, parent_id)

    def get_objects(self, **kwargs):
        if self.feature_unavailable:
            return
        try:
            yield from super().get_objects(**kwargs)
        except ZendeskNotFoundError:
            parent_id = (kwargs.get('parent_obj') or {}).get('id')
            if parent_id is not None and not self._parent_exists(parent_id):
                # Deleted parent: nothing to sync for it, carry on with the next parent.
                LOGGER.info("Stream '%s': parent %s no longer exists; skipping it.", self.name, parent_id)
                return
            # The parent exists, so the feature itself is unavailable for this account.
            self.feature_unavailable = True
            LOGGER.warning("Stream '%s' is not available for this account (endpoint returned 404); "
                           "skipping it for this sync.", self.name)
