# Kanban notification delivery recovery

The gateway records a subscriber-scoped delivery intent before calling an
external transport. An `inflight`, `unknown`, or `exhausted` notification keeps
its subscription claim with no expiry, so it is never replayed automatically.
An explicitly declared artifact that is missing or rejected by the media
allowlist is quarantined the same way before any text send or wake self-post.
Its receipt contains only stable `index`/`kind` tombstones and a redacted
`artifact_missing`, `artifact_not_allowed`, or `artifact_invalid` reason; paths
remain absent. A valid declared artifact on a non-push transport is likewise
quarantined as `artifact_transport_unsupported`, because a wake-only ACK cannot
prove attachment delivery.

Scratch completion preserves provenance while copying files out of the
ephemeral workspace: explicit deliverables remain in the completion event's
`artifacts` field, while paths discovered only in summary/result prose are
emitted as `prose_artifacts`. Prose-only paths remain best-effort references and
do not create an attachment contract on wake-only transports.

Inspect the exact task subscription and delivery events before resolving:

```text
hermes kanban notify-list TASK_ID --json
hermes kanban show TASK_ID --json
```

If transport evidence proves the message was delivered, advance the cursor.
Whenever the pre-send intent declares expected artifacts (including a timeout
or crash before artifact upload), or the latest state is
`artifact_delivery_failed`/partial, first save a JSON object that covers the
same item indexes and kinds, with every status set to `delivered` and `failed`
set to zero:

```json
{"attempted":1,"delivered":1,"failed":0,"items":[{"index":0,"kind":"document","status":"delivered"}]}
```

Then pass that file explicitly with `--artifact-evidence-json`. The flag may be
omitted only when the pre-send manifest expected zero artifacts and the
quarantined receipt is not a partial artifact delivery:

```text
hermes kanban notify-resolve TASK_ID --platform telegram --chat-id CHAT --thread-id THREAD --claim-token TOKEN --event-id EVENT_ID --delivery-id DELIVERY_ID --subscriber-hash SUBSCRIBER_HASH --outcome delivered --transport-message-id MESSAGE_ID --artifact-evidence-json .\artifact-evidence.json --reason "verified in transport audit log" --actor OPERATOR --confirm-delivery-id DELIVERY_ID
```

If transport evidence proves the message was not delivered, release the exact
claim without advancing its cursor. This outcome is refused when the durable
receipt already proves that the text was sent (including partial-artifact and
local-ACK-failure states), because releasing it would duplicate that text:

```text
hermes kanban notify-resolve TASK_ID --platform api_server --chat-id CHAT --thread-id THREAD --claim-token TOKEN --event-id EVENT_ID --delivery-id DELIVERY_ID --subscriber-hash SUBSCRIBER_HASH --outcome not_delivered --reason "verified transport rejection" --actor OPERATOR --confirm-delivery-id DELIVERY_ID
```

Every identity argument participates in one atomic compare-and-swap. Stale,
replayed, wrong-subscriber, or mismatched-confirmation commands make no change.
The operator, reason, outcome, source event, and optional transport receipt are
retained in `task_events` for audit.
