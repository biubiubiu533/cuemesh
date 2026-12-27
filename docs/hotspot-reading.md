# Hotspot reading state

Use `list_hotspots` in a live automation session or `cuemesh_surface` with
`action: "hotspots"`. Both read the caller's account. Listing and counting
have no side effects. A like and a read mark are independent.

```json
{"query":"lighting","topic":"3D","limit":1,"unread_only":true}
```

The result includes the following fields.

| Field | Meaning |
| --- | --- |
| `totalCount` | Matching items before pagination, after applying the unread-only filter |
| `readStateKnown` | Whether every matching item has a known read state |
| `count` | Number of items returned on this page |
| `hotspots[].read` | `true`, `false`, or `null` when the client supplied no state |
| `unreadCount` | Unread total for the matching feed before pagination, or `null` if any matching item's state is unknown |
| `knownUnreadCount` | Confirmed unread items across the matching feed |
| `unknownReadCount` | Matching items whose state is unknown |

`unread_only` excludes unknown items. Report an unknown total as unknown,
even if the page is empty. A confirmed zero means every matching item is read.
The totals cover the latest mirrored Desktop snapshot and matching native
entries across all pages. Items outside the client's published snapshot
cannot be counted. The server retains up to 60 mirrored Desktop items.

## Change a mark

Pass the stable ID from the query to `control_desktop_ui`.

```json
{"action":"set_hotspot_read","id":"item-42","read":true}
```

For the Super Agent, use `cuemesh_surface` with the following arguments.

```json
{"action":"dispatch","ui_action":"set_hotspot_read","params":{"id":"item-42","read":false}}
```

Repeating a desired state is safe. A missing boolean, missing item, or
unsupported Desktop client returns an error. Check the item's `read`
field afterward. A subscriber count only describes event delivery.

## Storage and reconnect

* DCC Buddy Desktop owns reading state for its feed. Send a boolean `read`
  on each item in `POST /api/v1/client/state`, advertise `set_hotspot_read` in
  `supportedActions`, and persist explicit marks by account and stable item ID.
  On a mark from the client action stream, store the value and publish a fresh
  snapshot. Publish local changes the same way. An omitted value can reuse a previously known mark for the same ID. Otherwise it stays unknown.
* CueMesh retains up to 512 recent Desktop marks in the account database. Repeating an
  older snapshot while a mark is outstanding preserves the requested value.
  A matching snapshot acknowledges the mark. To recover from missed events,
  compare the mirrored state with local values on reconnect before sending
  another edit. For a direct user change during reconciliation, send
  `POST /api/v1/client/actions` with `action` and `params` as above and then
  publish the updated snapshot.
* CueMesh owns the read marks for its native feed (`feed_<sequence>`).
  New entries start unread. Posting the same native entry with the same
  source and event key keeps its sequence and mark. Native marks do not
  require a connected Desktop. Desktop publishers should reserve the
  `feed_<sequence>` namespace for CueMesh.
