# agentruntime-mcp-go v0.6.0

## Inbound webhooks: an `Enrich` hook for vendors that send only metadata

Additive release; nothing changes for connectors that do not set the new hook. Needed by the Resend email trigger
(root `docs/connectors/INBOUND_EMAIL_TRIGGER_DESIGN_2026-12-10.md`, section 6 row 1): Resend's `email.received` webhook
carries only metadata, so the connector fetches the full email before the event is posted.

### Added

- **`InboundWebhookSpec.Enrich(ctx, ingress, r, body) (*InboundEnrichment, error)`**. Runs after `Verify` accepted the
  delivery and `EventType` named it, before the post to control. It receives the resolved `TriggerIngress` (tenant,
  project, server and connection ids), so it can call the vendor with the connection's credentials
  (`ResolveMCPConnectionConfig`, as payments-lk's `Secret` hook does).
- **`InboundEnrichment`**: `Payload` (replaces the vendor body; must be a JSON object), `EventType` (replaces the type
  `EventType` gave, for example `email.automated` for mail the loop guard sets aside), `EventKey` (replaces the key; must be
  stable across vendor retries), `ChannelMessage` (the shared "record a channel message" object of the website-chat design
  §5A.3, for a source whose manifest declares a channel). A nil result or an empty field keeps the vendor's value.
- **`TriggerEvent.ChannelMessage`**, posted as `channel_message` next to `payload` and omitted when empty. Control ignores it
  until the shared recording step ships (website-chat build), so email phase 2 needs no SDK change.
- **Conformance**: `InboundWebhookConformance.WantPayload` (the enriched payload the valid delivery must carry),
  `WantChannelMessage` (none may be posted unless set) and `BreakEnrich` (a failing enrichment must answer 503 and post
  nothing). The suite's new subtest is skipped for connectors without `Enrich`.

### Behaviour

- An `Enrich` error, or a payload or channel message that is not a JSON object, answers **503** and posts nothing, so the
  vendor retries. Keep errors for what can clear up (the vendor API down, a timeout); a body `Enrich` could never read
  should get no event type (400), or the vendor retries it for hours.
- An enriched payload is posted with `content_type: application/json`.
- `Enrich` never runs for a delivery that failed `Verify` or that `EventType` did not recognise.

### Upgrading

`go get github.com/agentruntime-io/agentruntime-mcp-go@v0.6.0` in `connectors/go-connectors` (router) and in the connector
modules that use the hook (`resend-connector`).
