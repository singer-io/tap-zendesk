# tap-zendesk
Tap for Zendesk

## Installation

1. Create and activate a virtualenv
1. `pip install -e '.[dev]'`

---

## Upgrading to 2.10.0

Zendesk is retiring the Incremental APIs for third-party integrations, so the tap
now uses the paginated replacements listed in Zendesk's
[announcement](https://support.zendesk.com/hc/en-us/articles/11249701485338-Announcing-end-of-availability-of-Incremental-APIs-for-third-party-developers).

- **Archived tickets need the Search API.** `tickets` uses
  [List Tickets](https://developer.zendesk.com/api-reference/ticketing/tickets/tickets/#list-tickets),
  which excludes archived tickets (closed for about 120 days, sometimes sooner). The tap picks the
  source from the `tickets` bookmark:
  - no bookmark (a first sync) or a bookmark at least 90 days old: all tickets updated since the
    bookmark (or `start_date`) up to now are read with the
    [Search API](https://developer.zendesk.com/api-reference/ticketing/ticket-management/search/),
    and that sync uses Search only;
  - any other sync: List Tickets only.

  Search runs in `updated` windows of `search_window_days` (optional, default `7`, fractions such
  as `0.5` allowed). Search returns at most 1,000 results per query, so when a window reaches the
  cap, or Search answers 422, the query restarts from the last ticket's `updated_at` (one second
  later if that cannot move it). A Search sync starts 15 minutes before the bookmark, so tickets Search had not
  indexed by the last sync are read again. After a Search sync the bookmark value is the latest ticket
  `updated_at`, stored under the same `generated_timestamp` key. Archived tickets' metrics,
  metric events, audits, comments and side conversations are synced as for any ticket. A
  connection whose bookmark is already newer than its archived tickets does not backfill them:
  reset the `tickets` state or run a full resync.
- **`ticket_metric_events`** is fetched per ticket with
  `GET /api/v2/tickets/{id}?include=metric_events`, because Zendesk documents that
  sideload for a single ticket only, instead of the retired incremental endpoint. This
  costs about one extra request per ticket (batched like audits). It keeps its own `time`
  bookmark, so existing state works unchanged. Search walks from the earlier of the
  `tickets` and `ticket_metric_events` bookmarks. List Tickets stops at the `tickets`
  bookmark even when the event bookmark is older, so events attached to tickets beyond
  that cutoff are not fetched. Events at the bookmark boundary may be replayed; upsert by `id`.
- **Bookmarks are saved only after the ticket walk ends.** List Tickets is requested
  newest-first by `updated_at`, while the `tickets` bookmark and filter remain
  `generated_timestamp`; the walk stops at the first ticket whose `generated_timestamp`
  is older than the bookmark. A ticket whose `generated_timestamp` moved past the
  bookmark through a system update without changing `updated_at` is synced only if it
  is listed before that stop point. Because the order differs from the bookmark, a
  bookmark saved part way through could skip tickets after an interruption, so an
  interrupted sync starts the ticket walk again, and records may be replayed. Search's
  query and ascending sort are unchanged.
- **Both authentication methods work for every stream.** OAuth (`access_token`) is sent
  as a Bearer token and email + `api_token` as Basic authentication.
- **`incremental_ticket_events` is removed.** Zendesk recommends ticket audits instead;
  the `ticket_audits` stream already covers this but is not schema-compatible. A catalog
  or state that still contains `incremental_ticket_events` is ignored with a warning.
  Rediscover the catalog to remove it, and migrate any downstream models that used it.
- Cursor pagination now fails with an error if Zendesk reports more pages but returns a
  missing or repeated cursor, instead of looping forever.

### Incremental list reads and large-account acceptance

`users`, `organizations`, and the List Tickets path sort by `updated_at` descending.
The tap filters on each stream's existing bookmark field (`updated_at` for users and
organizations, `generated_timestamp` for tickets) and stops cursor pagination at the
first record older than the bookmark. This avoids reading older pages on an unchanged account, but still
fetches the page containing the bookmark boundary. If all records are newer than the
bookmark (or the bookmark is before the oldest record), the endpoint is traversed to
the end. Tickets here means the non-archived tickets visible to the credentials;
archived tickets are read with the Search API when the tickets bookmark is missing or
at least 90 days old.

The [List Users](https://developer.zendesk.com/api-reference/ticketing/users/users/#list-users),
[List Organizations](https://developer.zendesk.com/api-reference/ticketing/organizations/organizations/#list-organizations),
and [List Tickets](https://developer.zendesk.com/api-reference/ticketing/tickets/tickets/#list-tickets)
calls used by this tap do not supply a server-side bookmark/date filter. Descending
sorting and client-side early termination reduce pagination work; they do not make
the APIs delta endpoints or avoid fetching records newer than the bookmark. This
migration does not provide a delta-read replacement for the retired Incremental APIs.
This is not a claim that Zendesk has no other APIs:
[Search and Search Export](https://developer.zendesk.com/api-reference/ticketing/ticket-management/search/)
are different interfaces, with search-indexing delays and their own limits; they
are not implemented or validated as equivalent delta sources by this tap.

#### Request and runtime budget

With page size `P` (default **100**; these list endpoints support at most 100 records
per page), budget approximately `max(1, ceil((U + 1) / P))` list requests **per stream,
per sync**, where `U` is the number of records at or newer than the traversal bookmark.
The extra record accounts for the page containing the first older record; if no older
record exists, the scan runs to the end of the endpoint. Sum this across parent streams
being traversed. Empty/final pages, discovery, retries, other streams, and child
requests can add to this estimate. The table below is the upper bound when all available
records are at or newer than the bookmark and the endpoint must be fully traversed.

| Available records in one parent stream | Upper-bound list requests per sync at page size 100 |
| --- | --- |
| 10,000 | 101 |
| 100,000 | 1,001 |
| 1,000,000 | 10,001 |

Parent pages are fetched sequentially. For planning, a lower-bound estimate is
`max(list_requests * average_page_latency_seconds, 60 * list_requests / available_requests_per_minute)`.
Use the effective request budget remaining after other integrations and applicable
endpoint limits, not just the account's advertised maximum. For example, 10,000
list requests at 200 ms per page require about 33 minutes of request latency;
with only 200 requests/minute available, the rate-limit floor is 50 minutes.
These are illustrative calculations, **not measured runtime or an SLA**. Record
processing, child requests, throttling, and retry backoff increase elapsed time.
Concurrent child fetching does not remove the sequential parent-page scan.

Selected children add work for parents at or after their applicable bookmark
(including boundary replays): metric events add one Show Ticket request per
eligible ticket; audits/comments share paginated audit requests; user identities,
user attribute values, and side conversations add their own requests and pages.
Ticket metric sets are side-loaded, so do not require a separate request.
Interrupted scans restart parent pagination; ticket bookmarks are committed only
after traversal and child fetching complete. Budget for repeated scans and
idempotent downstream upserts, not persisted mid-scan cursor resumption.

#### Validation and customer acceptance

The offline tests in `test/unittests/test_ticket_migration.py` currently assert the
previous ascending full-scan behavior; they do not validate the descending early-stop
behavior described above. Their expectations need to be updated separately.
Mocked pagination checks do not establish live Zendesk throughput, rate-limit capacity,
or large-account production readiness. Before accepting
this migration for a large account:

1. Run a representative initial sync and at least one unchanged follow-up sync
   using the intended stream/child selection, page size, credentials, and schedule.
2. Record account record counts, list and child request counts, emitted records,
   total elapsed time, HTTP 429s, retry/backoff time, and the API capacity shared
   with other integrations. Include bookmark-boundary replays in the measurement.
3. Exercise interruption/restart and verify that replayed records are upserted
   safely and that a complete scan fits the operational window.
4. Agree on a sync interval and API budget with headroom for account growth and
   retries; avoid overlapping runs. If a scan cannot fit, do not represent this
   migration as meeting the customer's freshness requirement.
5. Obtain explicit customer acceptance of measured runtime/API usage, replay behavior,
   and the archived-ticket behavior above.
   If delta reads are required, confirm an eligible alternative with Zendesk and
   validate it separately before deployment; this tap has no delta fallback.

Live-account measurements and customer sign-off remain deployment prerequisites;
the offline tests do not substitute for them.

## Authentication

`subdomain` must be a single DNS label (1-63 ASCII letters, digits, or hyphens,
with no leading/trailing hyphen), for example `acme`, not a URL or full hostname.
Authenticated requests use HTTPS on that tenant's `*.zendesk.com` origin.
Absolute pagination URLs must remain on the initial tenant origin; user
information, fragments, nonstandard ports, and foreign hosts are rejected.
HTTP redirects are rejected rather than followed, including during OAuth token
inspection/refresh and Zenpy requests, to prevent forwarding credentials.

### Using OAuth

OAuth is the default authentication method for `tap-zendesk`. To use OAuth, you will need to fetch an `access_token` from a configured Zendesk integration. See https://support.zendesk.com/hc/en-us/articles/203663836 for more details on how to integrate your application with Zendesk.

**config.json**
```json
{
  "access_token": "AVERYLONGOAUTHTOKEN",
  "subdomain": "acme",
  "start_date": "2000-01-01T00:00:00Z",
  "request_timeout": 300
}
```
- `request_timeout` (integer, `300`): It is the time for which request should wait to get response. It is an optional parameter and default request_timeout is 300 seconds.
- `disable_archived_tickets` (boolean, `false`): When `true`, tickets are always read with List Tickets and archived tickets are not synced. It is an optional parameter.
- `search_window_days` (number, `7`): Length in days of each Search window used to read archived tickets. It is an optional parameter and accepts fractions such as `0.5`.
### Using API Tokens

For a simplified, but less granular setup, you can use the API Token authentication which can be generated from the Zendesk Admin page. See https://support.zendesk.com/hc/en-us/articles/226022787-Generating-a-new-API-token- for more details about generating an API Token. You'll then be able to use the admins's `email` and the generated `api_token` to authenticate.

**config.json**
```json
{
  "email": "user@domain.com",
  "api_token": "THISISAVERYLONGTOKEN",
  "subdomain": "acme",
  "start_date": "2000-01-01T00:00:00Z",
  "request_timeout": 300
}
```
- `request_timeout` (integer, `300`):It is the time for which request should wait to get response. It is an optional parameter and default request_timeout is 300 seconds.
- `disable_archived_tickets` (boolean, `false`): When `true`, tickets are always read with List Tickets and archived tickets are not synced. It is an optional parameter.
- `search_window_days` (number, `7`): Length in days of each Search window used to read archived tickets. It is an optional parameter and accepts fractions such as `0.5`.

Copyright &copy; 2018 Stitch
