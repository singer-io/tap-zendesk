from tap_zendesk.streams.abstracts import (
    PaginatedStream,
    ParentChildBookmarkMixin
)

class Schedules(ParentChildBookmarkMixin, PaginatedStream):
    name = "schedules"
    # Optional: business hours may not be enabled for the account (the endpoint then returns 404).
    is_optional = True
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    key_properties = ["id"]
    endpoint = 'business_hours/schedules'
    item_key = 'schedules'
    pagination_type = "offset"
    children = ['schedule_holidays']
