from tap_zendesk.streams.abstracts import (
    PaginatedStream
)

class AuditLogs(PaginatedStream):
    name = "audit_logs"
    # Optional: may not be available on every plan (the endpoint can return 403).
    is_optional = True
    replication_method = "INCREMENTAL"
    replication_key = "created_at"
    key_properties = ["id"]
    endpoint = 'audit_logs'
    item_key = 'audit_logs'
    pagination_type = "cursor"
