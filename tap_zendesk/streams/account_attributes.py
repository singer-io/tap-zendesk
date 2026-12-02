from tap_zendesk.streams.abstracts import (
    PaginatedStream
)

class AccountAttributes(PaginatedStream):
    name = "account_attributes"
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    key_properties = ["id"]
    endpoint = 'routing/attributes'
    item_key = 'attributes'
    pagination_type = "offset"
    # Optional: skills-based routing may not be enabled for the account (the endpoint then returns 404).
    is_optional = True
