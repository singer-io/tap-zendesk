# Changelog

## 2.12.0
  * Sync archived tickets again. List Tickets excludes archived tickets (closed for about 120 days, sometimes sooner), so a sync with no `tickets` bookmark, or a bookmark at least 90 days old, reads all tickets updated since the bookmark (or `start_date`) up to now with the Search API in `updated` windows, and that sync uses Search only. Any other sync reads List Tickets only, as before.
  * When a Search window reaches the 1,000-result cap or Search answers 422, the query restarts from the last ticket's `updated_at`, stepping over one second when the start cannot move. Search `per_page` is rounded up to an even number.
  * Add the optional `disable_archived_tickets` config (default `false`). When `true`, tickets are always read with List Tickets and archived tickets are not synced.
  * Add the optional `search_window_days` config (default `7`, fractional values such as `0.5` allowed) to set the length of each Search window.
  * A Search sync starts 15 minutes before the bookmark, so tickets Search had not indexed by the last sync are read again.
  * Search `per_page` is capped at 100, the Search maximum.
  * The bookmark key and replication key (`generated_timestamp`) are unchanged. After a Search sync the bookmark value is the latest ticket `updated_at`.
  * Existing connections do not backfill archived tickets automatically: reset the `tickets` state or run a full resync.

## 2.11.1
  * Discovery no longer fails when an optional stream answers 404 because its feature is not enabled for the account; the stream is excluded from the catalog with a warning. A 404 on an essential stream still fails discovery.
  * Streams that depend on a plan tier or add-on (skills-based routing, business hours, audit logs, satisfaction reasons, side conversations, ticket skips, workspaces, trigger revisions, Twitter handles) are now optional.
  * Child streams whose parent is excluded from the catalog (for example `schedule_holidays` when `schedules` is unavailable) are excluded too, since they cannot sync without their parent.

## 2.11.0
  * Add new field in `ticket_audits` schema and updated existing schema definition [#205](https://github.com/singer-io/tap-zendesk/pull/205)

## 2.10.0
  * Validate tenant subdomains and credential-bearing request origins, pin absolute pagination URLs to the tenant, and reject redirects in REST, OAuth, and Zenpy requests.
  * Migrate off the deprecated Incremental APIs to Zendesk's paginated replacements. The List Tickets endpoint excludes archived tickets, so they are not synced; see README.md.
  * `ticket_metric_events` is fetched per ticket (`GET /api/v2/tickets/{id}?include=metric_events`), as Zendesk documents that sideload for a single ticket only. It keeps its own `time` bookmark, and tickets are walked from the earlier of the `tickets` and `ticket_metric_events` bookmarks so no events are skipped.
  * The `tickets` and `ticket_metric_events` bookmarks are saved only after all ticket pages are read, so an interrupted sync cannot skip tickets (List Tickets is ordered by `updated_at`, not by the `generated_timestamp` bookmark).
  * Ticket metric sets are read whether Zendesk returns them as a top-level `metric_sets` collection or nested in each ticket.
  * Streams using the REST client support both OAuth (`access_token`) and email + `api_token` authentication.
  * Remove `incremental_ticket_events` (use `ticket_audits`). Catalogs that still contain it are ignored with a warning; rediscover the catalog to remove it.
  * Fail visibly when cursor pagination cannot progress.
  * Document recurring full-account scans for users, organizations, and tickets, including request/runtime estimates and large-account customer-acceptance requirements. Add simulated HTTP request-count regression coverage; live-account throughput is not certified.

## 2.9.1
  * Bump aiohttp to 3.14.4 for security updates [#202](https://github.com/singer-io/tap-zendesk/pull/202)

## 2.9.0
  * Added multiple new streams [#176](https://github.com/singer-io/tap-zendesk/pull/176)
  * bump singer-python to 6.8.0, zenpy to 2.0.57 and requests to 2.34.2

# 2.8.6
  * Schema updates [#199](https://github.com/singer-io/tap-zendesk/pull/199)

# 2.8.5
  * Bump aiohttp from 3.14.1 -> 3.14.3 [#192](https://github.com/singer-io/tap-zendesk/pull/192)

# 2.8.4
  * Refresh the OAuth access token whenever it could expire before the sync ends, rather than only within 3 hours of expiry

# 2.8.3
  * Bump aiohttp to 3.14.1 for security updates
  * Mark `ticket_audits`, `ticket_comments`, and `ticket_metrics` as child streams of `tickets`
  * [#190](https://github.com/singer-io/tap-zendesk/pull/190)

# 2.8.2
  * Bump aiohttp to 3.13.4 for security updates [#186](https://github.com/singer-io/tap-zendesk/pull/186)

# 2.8.1
  * Bump requests to 2.33.0 for security updates [#185](https://github.com/singer-io/tap-zendesk/pull/185)

## 2.8.0
  * Handle Oauth token expiry [#182](https://github.com/singer-io/tap-zendesk/pull/182)
  * Implement dev mode

## 2.7.3
  * Fix connection failure when account lacks access to plan-restricted streams (`talk_phone_numbers`, `sla_policies`, `ticket_forms`, `satisfaction_ratings`) [#185](https://github.com/singer-io/tap-zendesk/pull/185)
    * Added `is_optional` flag to `Stream` base class; optional streams excluded from catalog on 403 instead of blocking connection creation
    * Fixed `TalkPhoneNumbers.check_access()` to handle `requests.exceptions.HTTPError` 403 and convert to `ZendeskForbiddenError`
    * Fixed `SLAPolicies` and `TicketForms` `check_access()` to catch bare `APIException` and convert to `ZendeskForbiddenError`
    * Hard-fail threshold now counts only essential streams (excludes optional streams)
  * Fix `ValueError: Invalid format string` on Windows by replacing `strftime('%s')` with `.timestamp()` in `TicketMetricEvents`[#185](https://github.com/singer-io/tap-zendesk/pull/185)

## 2.7.2
  * Update aiohttp for twistlock [#178](https://github.com/singer-io/tap-zendesk/pull/178)

## 2.7.1
  * Update dependencies [#177](https://github.com/singer-io/tap-zendesk/pull/177)

## 2.7.0
  * Add Cursor Pagination for ticket Audits [#163](https://github.com/singer-io/tap-zendesk/pull/163)

## 2.6.4
  * Bump dependency versions for twistlock compliance [#159](https://github.com/singer-io/tap-zendesk/pull/159)

## 2.6.3
  * Replace [#search](https://developer.zendesk.com/api-reference/ticketing/ticket-management/search/?_gl=1*1kjhwjj*_ga*NjA2MTA1ODg0LjE3NDQ3MTg3NDI.*_ga_0G6FC9CS2V*MTc0NDcxODg3OS4xLjEuMTc0NDcyMDM2Mi41Ni4wLjA.#export-search-results) endpoint for macros stream with [#list-macros](https://developer.zendesk.com/api-reference/ticketing/business-rules/macros/#list-macros) endpoint. [#158](https://github.com/singer-io/tap-zendesk/pull/158)

## 2.6.2
  * Upgrade aiohttp and requests lib versions to 3.11.9 and 2.32.3 respectively. [#157](https://github.com/singer-io/tap-zendesk/pull/157)

## 2.6.1
  * Retry for 5xx errors and resolve too many 429 errors [#155](https://github.com/singer-io/tap-zendesk/pull/155)

## 2.6.0
  * Performance improvement on ticket records sync [#153](https://github.com/singer-io/tap-zendesk/pull/153)

## 2.4.0
  * Upgrades to run on python 3.11.7 [#146](https://github.com/singer-io/tap-zendesk/pull/146)

## 2.3.1
  * Dependabot update [#129](https://github.com/singer-io/tap-zendesk/pull/129)
## 2.3.0
  * Adds configurable page size for requests [#141](https://github.com/singer-io/tap-zendesk/pull/141)
## 2.2.0
  * Adds Support for lookup fields [#124](https://github.com/singer-io/tap-zendesk/pull/124)

## 2.1.0
  * Adds new streams `talk_phone_numbers` and `ticket_metric_events` [#111](https://github.com/singer-io/tap-zendesk/pull/111)
## 2.0.1
  * Adds backoff/retry for `ProtocolError` and `ChunkedEncodingError` [#131](https://github.com/singer-io/tap-zendesk/pull/131)
## 2.0.0
  * Incremental Exports API implementation for User's stream [#127](https://github.com/singer-io/tap-zendesk/pull/127)
## 1.7.6
  * Fix Infinite Loop for Users [#103](https://github.com/singer-io/tap-zendesk/pull/103)
## 1.7.5
  * Added support for backoff and retry for error 409 [#107](https://github.com/singer-io/tap-zendesk/pull/107)
  * Code Formatting [#107](https://github.com/singer-io/tap-zendesk/pull/107)
## 1.7.4
  * Request Timeout Implementation [#79](https://github.com/singer-io/tap-zendesk/pull/79)
## 1.7.3
  * 503 error code retry is taken care in ths release [#95](https://github.com/singer-io/tap-zendesk/pull/95)
## 1.7.2
  * 524 and 520 error codes are taken care in this release to retry [93](https://github.com/singer-io/tap-zendesk/pull/93)
## 1.7.1
  * Reverted back API access change login during discover mode [90](https://github.com/singer-io/tap-zendesk/pull/90)
## 1.7.0
  * Removed Buffer System [77](https://github.com/singer-io/tap-zendesk/pull/77)
  * Check API access in discovery mode [74](https://github.com/singer-io/tap-zendesk/pull/74)
  * Comprehensive Error Messaging [69](https://github.com/singer-io/tap-zendesk/pull/69)
  * Other small enhancements including request timeout, following best practicesfor integration testing [78](https://github.com/singer-io/tap-zendesk/pull/78)

## 1.6.0
  * Fixing the via.from field on the tickets, and ticket_comments stream [#75](https://github.com/singer-io/tap-zendesk/pull/75)
    * Remove usage of `zenpy` library for tickets stream and all sub-streams

## 1.5.8
  * Revert Organizations Stream back to the Incremental Search endpoint [#70](https://github.com/singer-io/tap-zendesk/pull/70)

## 1.5.7
  * Limit the Satisfaction Ratings Stream by the bookmarked updated at value [#67](https://github.com/singer-io/tap-zendesk/pull/67)

## 1.5.6
  * Log the id for the users found outside of the queried window [#65](https://github.com/singer-io/tap-zendesk/pull/65)

## 1.5.5
  Changes introduced in [#64](https://github.com/singer-io/tap-zendesk/pull/64)
  * Add to setup.py a "test" extra_requires so that CI doesn't have to install ipdb
  * Add to setup.py dependencies on backoff and requests
  * Add retry logic to the requests made for the Organizations, Satisfaction Ratings, Ticket Fields, Tags, and GroupMemberships streams
  * Add unit tests around our new cursor based pagination logic
  * Update singer-python from 5.2.1 to 5.12.2
  * Update zenpy from 2.0.0 to 2.0.24
  * Update the Organizations, Satisfaction Ratings, Ticket Fields, Tags, GroupMemberships, and Tickets to use cursor-based pagination
    * Tickets leans on zenpy to do pagination
    * The other streams do not
  * Fix Circle Config to install "test" dependencies instead of "dev"

## 1.5.4
  * Log Request URL (and URL params), Response ETag, and Response 'X-Request-Id' header to help with troubleshooting [#63](https://github.com/singer-io/tap-zendesk/pull/63)

## 1.5.3
  * Break out of infinite loop with users stream and bookmark on date window end [#46](https://github.com/singer-io/tap-zendesk/pull/46)

## 1.5.2
  * Add retry logic for users stream [#45](https://github.com/singer-io/tap-zendesk/pull/45)

## 1.5.1
  * Add error message to go along with assert [#44](https://github.com/singer-io/tap-zendesk/pull/44)

## 1.5.0
  * Add date windowing to users stream and satisfaction ratings stream [#42](https://github.com/singer-io/tap-zendesk/pull/42)

## 1.4.7
  * Use `start_time` query parameter for satisfaction_ratings stream [#37](https://github.com/singer-io/tap-zendesk/pull/37)

## 1.4.6
  * Reduce the number of `Transformer` log messages from 1 per record to 1
    per stream [#28](https://github.com/singer-io/tap-zendesk/pull/28)

## 1.4.4
  * Add zendesk partner headers to all requests [#27](https://github.com/singer-io/tap-zendesk/pull/27)

## 1.4.2
  * Add `ticket_id` field to `ticket_comments` stream [#22](https://github.com/singer-io/tap-zendesk/pull/22)

## 1.4.1
  * Make some fields for the `sla_policies` stream nullable

## 1.4.0
  * Adds the SLA Policies stream [#21](https://github.com/singer-io/tap-zendesk/pull/21)

## 1.3.0
  * Add ability to auth with API token [#20](https://github.com/singer-io/tap-zendesk/pull/20)

## 1.2.2
  * The Following changes included in [#18](https://github.com/singer-io/tap-zendesk/pull/18):
      * Fixes a bug where some `group_membership` records were being returned without an `updated_at` field.  The solution is to check for the `updated_at`, and if it is not present, log an info message and sync it.  This means records without an `updated_at` field will be sync'd on every run.
      * Fixes schema refs by adding `shared/`
  * Add `report_csv` to `users` stream

## 1.2.1
  * Include shared schema refs in package

## 1.2.0
  * Add `satisfaction_ratings` and `ticket_comment` streams [#17](https://github.com/singer-io/tap-zendesk/pull/17)

## 1.1.1
  * Adds more JSON Schema to the tickets and ticket_audits schemas [#16](https://github.com/singer-io/tap-zendesk/pull/16)

## 1.1.0
  * Add `ticket_forms` stream [#15](https://github.com/singer-io/tap-zendesk/pull/15)

## 1.0.0
  * Version bump for initial release

## 0.4.3
  * Catch RecordNotFound exceptions in ticket_audits and ticket_metrics

## 0.4.2
  * Bug fix to populate tickets bookmark if replication_key changes

## 0.4.0
  * The following changes are included in [#14](https://github.com/singer-io/tap-zendesk/pull/14):
      * Made ticket_audits and ticket_metrics substreams of tickets stream.  This allows audits and metrics to be retrieved for archived tickets
      * Changed replication key to `generated_timestamp` for tickets, ticket_audits, and ticket_metrics
      * Added `problem_id`, `forum_topic_id`, and `satisfaction_rating` fields to tickets schema (addresses [#10](https://github.com/singer-io/tap-zendesk/issues/10))
      * Added `system_field_options` and `sub_type_id` to ticket_fields schema (addresses [#11](https://github.com/singer-io/tap-zendesk/issues/11))

## 0.3.2
  * Adding additional fields to the tickets schema [#13](https://github.com/singer-io/tap-zendesk/pull/13)

## 0.3.1
  * Bumped `singer-python` to 5.1.5 to get fix for empty `properties` subschema
  * Added `deleted_at` to organizations schema

## 0.3.0
  * Changed the '-' to a '_' in stream names [#9](https://github.com/singer-io/tap-zendesk/pull/9)

## 0.2.1
  * Fixed a bug in metadata generation for the Tags stream [#8](https://github.com/singer-io/tap-zendesk/pull/8)

## 0.2.0
  * Sets replication-keys to 'automatic' inclusion
  * Removes "fields" because they duplicate "custom-fields"
  * Skips tickets that come back by accident (out of the date range)
  * Updates to schemas [#7](https://github.com/singer-io/tap-zendesk/pull/7)

## 0.1.1
  * Update streams' schemas to reflect testing data
  * Add discovery of custom fields for organizations and users (fixes error when syncing these streams due to incorrect schema)

## 0.1.0
  * Add audits stream
  * Update schemas for other streams
  * Misc bug fixes

## 0.0.1
  * Initial end-to-end with most streams, bookmarking, and discovery
