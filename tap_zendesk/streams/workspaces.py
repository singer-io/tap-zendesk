from tap_zendesk.streams.abstracts import (
    PaginatedStream
)

class Workspaces(PaginatedStream):
    name = "workspaces"
    # Optional: may not be available on every plan.
    is_optional = True
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    key_properties = ["id"]
    endpoint = 'workspaces'
    item_key = 'workspaces'
    pagination_type = "offset"
