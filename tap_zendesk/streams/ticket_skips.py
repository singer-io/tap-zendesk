from tap_zendesk.streams.abstracts import (
    PaginatedStream
)

class TicketSkips(PaginatedStream):
    name = "ticket_skips"
    # Optional: depends on skills-based routing being enabled for the account.
    is_optional = True
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    key_properties = ["id"]
    endpoint = 'skips'
    item_key = 'skips'
    pagination_type = "cursor"
