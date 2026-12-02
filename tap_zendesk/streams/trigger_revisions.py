from tap_zendesk.streams.abstracts import (
    PaginatedStream,
    ChildBookmarkMixin,
    OptionalChildFeatureMixin
)

class TriggerRevisions(OptionalChildFeatureMixin, ChildBookmarkMixin, PaginatedStream):
    name = "trigger_revisions"
    # Trigger revisions are plan-dependent and tied to a parent trigger; the endpoint can answer 404.
    is_optional = True
    replication_method = "INCREMENTAL"
    replication_key = "created_at"
    key_properties = ["id", "trigger_id"]
    endpoint = 'triggers/{trigger_id}/revisions'
    item_key = 'trigger_revisions'
    pagination_type = "offset"
    parent = "triggers"
    parent_list_endpoint = 'triggers'
    parent_list_item_key = 'triggers'
    parent_show_endpoint = 'triggers/{id}'
    bookmark_value = None

    def get_stream_endpoint(self, **kwargs) -> str:
        """
        Build the full API URL by joining the static BASE_URL and dynamic endpoint
        """
        parent_record = kwargs.get("parent_obj", {})
        trigger_id = parent_record.get("id", None)
        if trigger_id:
            kwargs["trigger_id"] = trigger_id

        return super().get_stream_endpoint(**kwargs)

    def modify_object(self, record, **_kwargs):
        """
        Overriding modify_record to add `parent's id` key in records
        """
        parent_obj = _kwargs.get("parent_record", {})
        trigger_id = parent_obj.get("id")
        record['trigger_id'] = trigger_id
        return record
