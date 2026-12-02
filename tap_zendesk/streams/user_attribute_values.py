from tap_zendesk.streams.abstracts import (
    PaginatedStream,
    ChildBookmarkMixin,
    OptionalChildFeatureMixin
)
from tap_zendesk.streams.users import UserSubStreamMixin

class UserAttributeValues(UserSubStreamMixin, OptionalChildFeatureMixin, ChildBookmarkMixin, PaginatedStream):
    name = "user_attribute_values"
    # Skills-based routing; not available on every account.
    is_optional = True
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    key_properties = ["id"]
    endpoint = 'routing/agents/{user_id}/instance_values'
    item_key = 'attribute_values'
    pagination_type = "offset"
    parent = "users"
    # Routing instance values only exist for agents, so probe with an agent.
    parent_list_endpoint = 'users'
    parent_list_item_key = 'users'
    parent_list_params = {'role': 'agent'}
    parent_show_endpoint = 'users/{id}'
    bookmark_value = None

    def modify_object(self, record, **_kwargs):
        """
        Overriding modify_record to add `parent's id` key in records
        """
        parent_obj = _kwargs.get("parent_record", {})
        user_id = parent_obj.get("id")
        record['user_id'] = user_id
        return record

    # UserSubStreamMixin treats a 404 as an unverified/deleted user and returns nothing, and its
    # check_access is a no-op. Neither fits here: use the feature-aware versions instead.
    def check_access(self):
        OptionalChildFeatureMixin.check_access(self)

    def get_objects(self, **kwargs):
        yield from OptionalChildFeatureMixin.get_objects(self, **kwargs)
