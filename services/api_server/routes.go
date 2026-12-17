package api_server

import (
	"io/fs"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/web"
)

// RouteHeader documents a single HTTP request header for the API docs page.
// Requirement is one of "Required", "Recommended", "Optional" — these map
// directly onto pill styling in the rendered docs.
type RouteHeader struct {
	Name        string `json:"name"`
	Requirement string `json:"requirement"`
	Description string `json:"description"`
}

// RouteBody documents one acceptable request body shape for a route. Routes
// with multiple bodies (e.g. POST /tx) render a content-type selector so
// clients only see one example at a time.
type RouteBody struct {
	ContentType string `json:"contentType"`
	Description string `json:"description,omitempty"`
	Example     string `json:"example,omitempty"`
}

// RouteDoc describes a single API endpoint for the rendered docs page.
// Summary is the short tagline shown in the collapsed card header;
// Description is the long-form explanation revealed on expand.
//
// The JSON shape is the docs site's web/content/routes.json (WriteRoutesJSON).
type RouteDoc struct {
	Method         string        `json:"method"`
	Path           string        `json:"path"`
	Summary        string        `json:"summary"`
	Description    string        `json:"description,omitempty"`
	Headers        []RouteHeader `json:"headers"`
	RequestBodies  []RouteBody   `json:"requestBodies"`
	ResponseStatus string        `json:"responseStatus,omitempty"`
	ResponseBody   string        `json:"responseBody,omitempty"`
	Notes          string        `json:"notes,omitempty"`
}

// docsPage is the template data root: the route list plus any page-level
// fields we want to expose later (e.g. version, environment).
type docsPage struct {
	Routes []RouteDoc
}

var callbackSubscriptionHeaders = []RouteHeader{
	{
		Name:        "X-CallbackUrl",
		Requirement: "Optional",
		Description: "Webhook URL BSV Broadcaster should POST status events to as this transaction progresses through the network. Must be a public HTTPS endpoint; private/loopback hosts are rejected unless the deployment is configured to allow them. Every POST carries User-Agent: bsv-broadcaster-webhook/<version> — allowlist the bsv-broadcaster-webhook/ prefix so edge bot rules don't reject deliveries; per-submission delivery health is inspectable via GET /tx/:txid?callbackToken=<token>.",
	},
	{
		Name:        "X-CallbackToken",
		Requirement: "Recommended",
		Description: "Opaque bearer token. Sent on every outbound webhook as Authorization: Bearer <token>, and used to scope Server-Sent Events streams when the client subscribes via SSE.",
	},
	{
		Name:        "X-FullStatusUpdates",
		Requirement: "Optional",
		Description: "Set to \"true\" to POST every webhook status transition except RECEIVED, which is never posted (it is an SSE frame only, with or without this header). With the header, webhooks include ACCEPTED_BY_NETWORK, SEEN_ON_NETWORK, SEEN_MULTIPLE_NODES, and PENDING_RETRY as well as MINED and REJECTED. Default behavior delivers only terminal statuses: MINED and REJECTED. IMMUTABLE and DOUBLE_SPEND_ATTEMPTED are in that terminal set but are not emitted.",
	},
}

var routeDocs = []RouteDoc{
	{
		Method:         "GET",
		Path:           "/health",
		Summary:        "Liveness probe",
		Description:    "Reports liveness of the API server process and the upstream Datahub endpoints it depends on. Suitable as a Kubernetes liveness probe. blockHeight is this instance's processed chain-tip height — a freshness signal (datahub_urls[].healthy is reachability-only), letting clients detect a stale chain view and route around it. Each datahub_urls entry also carries the transaction policy that node advertised, so a policy rejection can be traced to the endpoint that enforced it; policy is absent for endpoints no node_status has announced.",
		ResponseStatus: "200 OK",
		ResponseBody:   "{\n  \"healthy\": true,\n  \"version\": \"v0.8.0\",\n  \"status\": \"ok\",\n  \"blockHeight\": 958779,\n  \"datahub_urls\": [\n    {\n      \"url\": \"https://...\",\n      \"source\": \"discovered\",\n      \"healthy\": true,\n      \"policy\": {\n        \"miningFee\": { \"satoshis\": 100, \"bytes\": 1000 },\n        \"maxtxsizepolicy\": 100000000,\n        \"maxscriptsizepolicy\": 500000,\n        \"maxtxsigopscountspolicy\": 4294967295\n      }\n    }\n  ]\n}",
	},
	{
		Method:         "GET",
		Path:           "/ready",
		Summary:        "Readiness probe",
		Description:    "Indicates that the process has finished start-up and is ready to accept traffic. Suitable as a Kubernetes readiness probe.",
		ResponseStatus: "200 OK",
		ResponseBody:   "{\n  \"status\": \"ready\"\n}",
	},
	{
		Method:         "GET",
		Path:           "/policy",
		Summary:        "Discover the current fee and size policy (ARC-compatible)",
		Description:    "Returns BSV Broadcaster's effective transaction policy in the ARC schema so clients can discover the fee rate and size limits before building transactions. Every value reflects exactly what intake enforces. When the operator hasn't pinned a fee, miningFee tracks the lowest fee the network will accept — the minimum advertised across peer node_status announcements — and BSV Broadcaster enforces that same floor at intake; it falls back to the built-in default until a peer is heard. Also served at /v1/policy. The upstream section is a BSV Broadcaster extension that ARC clients ignore. upstream.nodes lists the policy each upstream Teranode advertises. upstream.minerQuorum.miningFee is the lowest fee rate that the miners of thresholdPercent of the last windowBlocks blocks accept (both in the response; 51% and 100 by default): pay it for the best chance of inclusion in the next block at the lowest fee. Its basis says how it was derived: blocks (from miner shares), nodes (the miners could not be linked to enough node policies, so thresholdPercent of upstream nodes) or unavailable. It never exceeds feeCeiling: node announcements are unauthenticated, so a node advertising more is listed but not counted (nodesAboveCeiling). It is never below policy.miningFee, the rate intake enforces, and is raised to it when the upstream rate is lower, even above feeCeiling. The section is rebuilt on the observed-policy refresh interval (updatedAt), not on each request.",
		ResponseStatus: "200 OK",
		ResponseBody:   "{\n  \"policy\": {\n    \"miningFee\": {\n      \"satoshis\": 100,\n      \"bytes\": 1000\n    },\n    \"maxtxsizepolicy\": 10485760,\n    \"maxscriptsizepolicy\": 500000,\n    \"maxtxsigopscountspolicy\": 4294967295,\n    \"standardFormatSupported\": false\n  },\n  \"timestamp\": \"2026-08-07T12:00:00Z\",\n  \"upstream\": {\n    \"updatedAt\": \"2026-08-07T11:59:45Z\",\n    \"nodes\": [\n      {\n        \"url\": \"https://teranode-1.example-miner.com/api/v1\",\n        \"source\": \"discovered\",\n        \"lastSeen\": \"2026-08-07T11:59:40Z\",\n        \"miner\": \"/ExampleMiner/\",\n        \"miningFee\": {\n          \"satoshis\": 50,\n          \"bytes\": 1000\n        },\n        \"maxtxsizepolicy\": 10485760,\n        \"maxscriptsizepolicy\": 500000\n      }\n    ],\n    \"minerQuorum\": {\n      \"miningFee\": {\n        \"satoshis\": 50,\n        \"bytes\": 1000\n      },\n      \"basis\": \"blocks\",\n      \"thresholdPercent\": 51,\n      \"windowBlocks\": 100,\n      \"blocksObserved\": 100,\n      \"tipHeight\": 958779,\n      \"attributedBlocks\": 64,\n      \"coveredBlocks\": 55,\n      \"nodesCovered\": 3,\n      \"nodesTotal\": 5,\n      \"feeCeiling\": {\n        \"satoshis\": 1000,\n        \"bytes\": 1000\n      },\n      \"nodesAboveCeiling\": 0,\n      \"miners\": [\n        {\n          \"miner\": \"/ExampleMiner/\",\n          \"blocks\": 55,\n          \"miningFee\": {\n            \"satoshis\": 50,\n            \"bytes\": 1000\n          },\n          \"nodes\": [\n            \"https://teranode-1.example-miner.com/api/v1\"\n          ]\n        },\n        {\n          \"miner\": \"unknown\",\n          \"blocks\": 36\n        }\n      ]\n    }\n  }\n}",
		Notes:          "maxtxsigopscountspolicy of 4294967295 means unlimited (the BSV post-Genesis default), matching the ARC convention. upstream is absent until the first snapshot after start-up, and when the operator sets validator.miner_quorum.disabled. A miner is linked to a node when its coinbase tag equals the owner label of the node's URL host (teranode-eu-1.taal.com gives taal), or when the node's URL host is one of a validator.miner_quorum.miners entry's hosts or a subdomain of one. Node announcements are unauthenticated, so every advertised rate is bounded by feeCeiling. Blocks whose miner has no linked node count against the threshold, so they never lower the result. Always returns 200.",
	},
	{
		Method:      "GET",
		Path:        "/tx/:txid",
		Summary:     "Look up transaction status by txid",
		Description: "Returns the current lifecycle state of a previously submitted transaction, including its merkle path once mined. With ?callbackToken=<token> the response adds a callbacks array: the webhook delivery state (attempts, lastAttemptAt, lastResult, nextRetryAt) of that token's submissions — lastResult \"status 403\" with climbing attempts means BSV Broadcaster is POSTing and the receiver's edge is refusing.",
		Headers: []RouteHeader{
			{
				Name:        "Accept",
				Requirement: "Optional",
				Description: "application/json (default).",
			},
		},
		ResponseStatus: "200 OK",
		ResponseBody:   "{\n  \"txid\": \"<hex>\",\n  \"txStatus\": \"SEEN_ON_NETWORK\",\n  \"status\": \"SEEN_ON_NETWORK\",\n  \"timestamp\": \"2026-05-20T12:00:00Z\",\n  \"blockHash\": \"<hex|null>\",\n  \"blockHeight\": 870123,\n  \"merklePath\": \"<BUMP hex|null>\",\n  \"extraInfo\": \"\",\n  \"competingTxs\": [],\n  \"callbacks\": [\n    {\n      \"callbackUrl\": \"https://...\",\n      \"lastDeliveredStatus\": \"SEEN_ON_NETWORK\",\n      \"attempts\": 14,\n      \"lastAttemptAt\": \"2026-05-20T12:00:00Z\",\n      \"lastResult\": \"status 403\",\n      \"nextRetryAt\": \"2026-05-20T12:05:00Z\"\n    }\n  ]\n}",
		Notes:          "Returns 404 when this instance has no stored verdict for the txid: it was never submitted here, or its only submissions were non-persisting 400s (for example the non-final gate). A stored row is served until it is deleted: kept forever by default, or until the submitter's tier retention_days expiry, after which this returns 404 again. The callbacks array appears only with a matching ?callbackToken= and covers only that token's submissions. The numeric status code and competingTxs are left in place by a later write that does not replace them, so a row that recovered from REJECTED to ACCEPTED_BY_NETWORK, SEEN_* or MINED can still carry 466 and a competitor.",
	},
	{
		Method:      "GET",
		Path:        "/events",
		Summary:     "Stream status updates over Server-Sent Events · separate service, default port 8082",
		Description: "Long-lived Server-Sent Events stream that pushes lifecycle updates for every transaction submitted under the supplied callback token. Hosted by BSV Broadcaster's standalone SSE service — a separate listener from the main API (default port 8082, fronted by its own Kubernetes Service in production). CORS is permissive on this endpoint so browsers can connect directly with the EventSource API.",
		Headers: []RouteHeader{
			{
				Name:        "Accept",
				Requirement: "Recommended",
				Description: "text/event-stream",
			},
			{
				Name:        "Last-Event-ID",
				Requirement: "Optional",
				Description: "Nanosecond timestamp returned by BSV Broadcaster as the id of the last event the client received. Triggers a catchup replay of every status update that occurred strictly after this timestamp. Omit on first connect to receive the current persisted status of every txid registered under the token.",
			},
		},
		RequestBodies: []RouteBody{
			{
				ContentType: "(query parameters)",
				Description: "?callbackToken=<token>   the same opaque token sent as X-CallbackToken when submitting transactions. Scopes the stream to that token's transactions.",
				Example:     "GET /events?callbackToken=my-token",
			},
			{
				ContentType: "(browser, EventSource)",
				Description: "Open a stream from JavaScript. Last-Event-ID is handled automatically by the browser on reconnect.",
				Example:     "const es = new EventSource(\n  \"https://broadcaster.example.com/events?callbackToken=my-token\"\n);\nes.addEventListener(\"status\", (e) => {\n  const status = JSON.parse(e.data);\n  console.log(status.txid, status.txStatus);\n});",
			},
			{
				ContentType: "(cli, curl)",
				Description: "Tail the stream from a shell.",
				Example:     "curl -N \"https://broadcaster.example.com/events?callbackToken=my-token\"",
			},
		},
		ResponseStatus: "200 OK · text/event-stream",
		ResponseBody:   "id: 1716205200123456789\nevent: status\ndata: {\"txid\":\"<hex>\",\"txStatus\":\"SEEN_ON_NETWORK\",\"timestamp\":\"2026-05-20T12:00:00Z\"}\n\nid: 1716205260987654321\nevent: status\ndata: {\"txid\":\"<hex>\",\"txStatus\":\"MINED\",\"timestamp\":\"2026-05-20T12:01:00Z\"}\n\n: keepalive\n\n",
		Notes:          "Lines prefixed with ':' are SSE comments — BSV Broadcaster sends a `: keepalive` comment every 15 seconds to hold the connection open through intermediaries. The 'id' field is the event timestamp in nanoseconds; clients reconnecting after a network blip should send it back as Last-Event-ID. The SSE service exposes its own /health and /ready endpoints on the same port. event: status txStatus values that are published: RECEIVED, ACCEPTED_BY_NETWORK, SEEN_ON_NETWORK, SEEN_MULTIPLE_NODES, MINED, PENDING_RETRY, REJECTED. IMMUTABLE is reserved and is not emitted. The stream also emits event: gap when it is discontiguous (reconcile with GET /tx/:txid) and event: shutdown with {\"reason\":\"draining\"} — plus reconnectAfterMs, and an SSE retry line, when a reconnect delay is set — when the server drains. See docs/sse.md.",
	},
	{
		Method:      "POST",
		Path:        "/tx",
		Summary:     "Submit a single transaction",
		Description: "Submits one Bitcoin SV transaction for validation, propagation, and lifecycle tracking. Synchronous policy, script, and fee validation runs in this process before the 202 is returned. X-SkipFeeValidation and X-SkipScriptValidation are not read; fee checks are always enabled. The body must be Extended Format (EF). A plain raw transaction is refused with 400 and ARC 460 and, when the status lattice allows it, stored as REJECTED. BEEF is not accepted. Pick the body encoding that matches your client — octet-stream has no hex overhead.",
		Headers: append(
			[]RouteHeader{
				{
					Name:        "Content-Type",
					Requirement: "Required",
					Description: "One of application/octet-stream, text/plain (hex), or application/json — see the request body tabs below.",
				},
			},
			callbackSubscriptionHeaders...,
		),
		RequestBodies: []RouteBody{
			{
				ContentType: "application/octet-stream",
				Description: "Extended Format (EF) transaction bytes. No encoding overhead. A plain (standard-format) transaction is rejected with ARC 460 because validation needs each input's source output. BEEF is not accepted. The canonical txid is derived from the parsed transaction, not from a hash of the wire bytes.",
				Example:     "<binary raw transaction bytes>",
			},
			{
				ContentType: "text/plain",
				Description: "Hex-encoded Extended Format (EF) transaction as a UTF-8 string. Whitespace is trimmed before decoding. A plain raw transaction is rejected with ARC 460.",
				Example:     "0100000001abc...def00000000",
			},
			{
				ContentType: "application/json",
				Description: "JSON envelope carrying the hex-encoded Extended Format (EF) transaction. A plain raw transaction is rejected with ARC 460. BEEF is not accepted.",
				Example:     "{\n  \"rawTx\": \"0100000001abc...def00000000\"\n}",
			},
		},
		ResponseStatus: "202 Accepted",
		ResponseBody:   "{\n  \"txid\": \"<hex>\",\n  \"status\": 202,\n  \"txStatus\": \"RECEIVED\"\n}\n\n// Idempotent re-submit of a row already at ACCEPTED_BY_NETWORK, SEEN_*, or MINED. txStatus echoes the stored state. The body is only these three fields — status (ARC code) and competingTxs are on GET /tx/:txid:\n{\n  \"txid\": \"<hex>\",\n  \"status\": 202,\n  \"txStatus\": \"SEEN_ON_NETWORK\"\n}\n\n// Re-submit of a stored REJECTED or RECEIVED row republishes the transaction and answers txStatus RECEIVED. GET /tx/:txid keeps the stored status (REJECTED, with the previous reason) until a later write the lattice allows. SSE publishes no new RECEIVED frame for this re-post:\n{\n  \"txid\": \"<hex>\",\n  \"status\": 202,\n  \"txStatus\": \"RECEIVED\"\n}",
		Notes:          "Returns 400 with a reason field on validation failure. A validator failure (including a plain raw transaction, ARC 460) is persisted as REJECTED when the lattice allows it: it can replace RECEIVED, ACCEPTED_BY_NETWORK, or PENDING_RETRY, and it does not replace SEEN_* or MINED. A non-final transaction (nLockTime ahead of this instance's median-time-past with a non-final input sequence) is different: 400 with ARC 476 and a reason stating when it becomes final, and nothing is persisted — resubmit it once the locktime expires. 503 with Retry-After: 1 is returned when the broker is under backpressure; the transaction was not queued and a retry is safe.",
	},
	{
		Method:      "POST",
		Path:        "/txs",
		Summary:     "Submit a batch of transactions",
		Description: "Submits a batch of concatenated Extended Format (EF) transactions in a single HTTP request. Each transaction is parsed, validated with the same policy, script, and fee checks as POST /tx, dedup-CAS'd, and published as part of one fan-out. A plain raw member is not accepted. Bodies are capped at 256 MiB.",
		Headers: append(
			[]RouteHeader{
				{
					Name:        "Content-Type",
					Requirement: "Required",
					Description: "application/octet-stream — the only encoding accepted for batches.",
				},
			},
			callbackSubscriptionHeaders...,
		),
		RequestBodies: []RouteBody{
			{
				ContentType: "application/octet-stream",
				Description: "Concatenated Extended Format (EF) transaction bytes. No length prefixes or separators — each transaction is parsed sequentially using the stream parser. One non-EF member fails the whole batch.",
				Example:     "<binary raw tx 1><binary raw tx 2>...<binary raw tx N>",
			},
		},
		ResponseStatus: "202 Accepted",
		ResponseBody:   "{\n  \"submitted\": 42,\n  \"duplicates\": 3,\n  \"total\": 45\n}",
		Notes:          "If any transaction fails validation the whole call returns 400 with the offending txid and reason, and nothing else in the batch is published. A validator failure (including ARC 460 for a non-EF member) records that member as REJECTED. A non-final (locktime) failure persists nothing and still fails the whole batch — see POST /tx.",
	},
	{
		Method:      "POST",
		Path:        "/api/v1/merkle-service/callback",
		Summary:     "Internal — receive callbacks from Merkle Service",
		Description: "Internal endpoint used by the Merkle Service to deliver SEEN_ON_NETWORK, SEEN_MULTIPLE_NODES, STUMP and BLOCK_PROCESSED events. Bearer authentication is mandatory; the deployment refuses to start without a configured callback token.",
		Headers: []RouteHeader{
			{
				Name:        "Authorization",
				Requirement: "Required",
				Description: "Bearer <callback_token>. Compared in constant time against the configured token.",
			},
			{
				Name:        "Content-Type",
				Requirement: "Required",
				Description: "application/json",
			},
		},
		RequestBodies: []RouteBody{
			{
				ContentType: "application/json",
				Description: "CallbackMessage envelope; the type field discriminates the variant.",
				Example:     "{\n  \"type\": \"SEEN_ON_NETWORK\",\n  \"txid\": \"<hex>\",\n  \"txids\": [\"<hex>\", \"...\"],\n  \"blockHash\": \"<hex>\",\n  \"subtreeIndex\": 0,\n  \"stump\": \"<base64>\"\n}",
			},
		},
		ResponseStatus: "200 OK; 500 Internal Server Error",
		ResponseBody:   "200 OK:\n(empty body)\n\n500 Internal Server Error:\n{\n  \"error\": \"failed to store seen status\"\n}",
		Notes:          "Request bodies are capped (default 16 MiB) to bound memory cost of embedded STUMP blobs; oversize bodies return 413 Payload Too Large. A SEEN_ON_NETWORK or SEEN_MULTIPLE_NODES callback whose store write fails returns 500 so Merkle retries; a successful or duplicate callback stays 200. An unknown type is acknowledged with 200 and a warning: a 5xx would retry a message this build cannot apply.",
	},
	{
		Method:      "GET",
		Path:        "/api/v1/blocks/processing-status",
		Summary:     "List block processing milestones",
		Description: "Lists block processing milestones (header seen, BLOCK_PROCESSED received, compound BUMP built) in descending-height order. Paginates via a height-cursor; pass the lowest height returned from the previous page as before-height to fetch the next page.",
		Headers: []RouteHeader{
			{
				Name:        "Accept",
				Requirement: "Optional",
				Description: "application/json (default).",
			},
		},
		RequestBodies: []RouteBody{
			{
				ContentType: "(query parameters)",
				Description: "?limit=<int>   default 50, max 200.\n?before-height=<int>   cursor — pass the lowest height from the previous page.",
				Example:     "GET /api/v1/blocks/processing-status?limit=50&before-height=870000",
			},
		},
		ResponseStatus: "200 OK",
		ResponseBody:   "{\n  \"blocks\": [\n    {\n      \"blockHash\": \"<hex>\",\n      \"blockHeight\": 870123,\n      \"headerSeenAt\": \"2026-05-20T12:00:00Z\",\n      \"processedAt\": \"2026-05-20T12:00:30Z\",\n      \"bumpBuiltAt\": \"2026-05-20T12:00:45Z\",\n      \"status\": \"compound-bump-built\",\n      \"orphanedAt\": null,\n      \"hasBlockProcessed\": true,\n      \"hasCompoundBUMP\": true\n    }\n  ],\n  \"nextCursor\": 870000\n}",
	},
	{
		Method:         "GET",
		Path:           "/api/v1/blocks/processing-status/:blockHash",
		Summary:        "Get processing status for a single block",
		Description:    "Returns the block processing milestones for one block, looked up by block hash.",
		ResponseStatus: "200 OK",
		ResponseBody:   "{\n  \"blockHash\": \"<hex>\",\n  \"blockHeight\": 870123,\n  \"headerSeenAt\": \"2026-05-20T12:00:00Z\",\n  \"processedAt\": \"2026-05-20T12:00:30Z\",\n  \"bumpBuiltAt\": \"2026-05-20T12:00:45Z\",\n  \"status\": \"compound-bump-built\",\n  \"orphanedAt\": null,\n  \"hasBlockProcessed\": true,\n  \"hasCompoundBUMP\": true\n}",
		Notes:          "Returns 404 if BSV Broadcaster has no record of the block hash.",
	},
	{
		Method:         "POST",
		Path:           "/api/v1/blocks/:blockHash/reprocess",
		Summary:        "Ask Merkle Service to re-emit STUMP + BLOCK_PROCESSED",
		Description:    "Requests that the upstream Merkle Service re-emit STUMP and BLOCK_PROCESSED callbacks for the given block hash. Useful for healing a deployment whose callback stream missed a block.",
		ResponseStatus: "202 Accepted",
		ResponseBody:   "{\n  \"status\": \"accepted\",\n  \"blockHash\": \"<hex>\"\n}",
		Notes:          "Returns 503 if Merkle Service is not configured for this deployment. When admin.enabled, this route is served only on the admin listener as POST /admin/v1/blocks/{blockHash}/reprocess and requires the admin token.",
	},
}

func (s *Server) registerRoutes(r *gin.Engine) {
	r.GET("/health", s.handleHealth)
	r.GET("/ready", s.handleReady)
	// Prometheus scrape endpoint. Mounted on the API server (in addition to
	// the per-pod health server) so api-server-only deployments still expose
	// metrics.
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	// Internal: authenticated by callback_token, never rate limited.
	r.POST("/api/v1/merkle-service/callback", s.handleCallback)

	// Public routes. guarded() adds API-key identification and the tier
	// quota when auth/ratelimit are enabled, charging the given cost units.
	read := s.cfg.RateLimit.Costs.Read
	r.GET("/api/v1/blocks/processing-status", s.guarded("v1/blocks/status", read, s.handleListBlockProcessingStatus)...)
	r.GET("/api/v1/blocks/processing-status/:blockHash", s.guarded("v1/blocks/status", read, s.handleGetBlockProcessingStatus)...)
	// With the admin listener enabled, reprocess is served only there
	// (admin.go), behind the admin token.
	if !s.cfg.Admin.Enabled {
		r.POST("/api/v1/blocks/:blockHash/reprocess", s.handleReprocessBlock)
	}
	r.GET("/tx/:txid", s.guarded("v1/tx/status", read, s.handleGetTransaction)...)
	r.POST("/tx", s.guarded("v1/tx", s.cfg.RateLimit.Costs.SubmitTx, s.handleSubmitTransaction)...)
	// /txs pays the read cost up front, then ChargeTxs(n × submit_tx) once
	// the batch is parsed (handleSubmitTransactions).
	r.POST("/txs", s.guarded("v1/txs", read, s.handleSubmitTransactions)...)
	// ARC-compatible policy discovery (issue #212). Bare /policy matches the
	// path clients 404'd on; /v1/policy is the alias used by the ARC spec.
	r.GET("/policy", s.guarded("v1/policy", read, s.handlePolicy)...)
	r.GET("/v1/policy", s.guarded("v1/policy", read, s.handlePolicy)...)

	// The docs site: "/", "/docs" and their assets (site.go). Registered
	// last, so an export entry that would collide with an API route is
	// skipped rather than panicking the router. Not guarded, so page views
	// are neither rate limited nor counted as API usage, and recorded in
	// siteRoutes so they stay out of traces (newRouter) and their 404s out
	// of Warn logs (requestLogger).
	routes, skipped, err := registerSite(r, s.siteFS(), firstSegments(r.Routes()))
	if err != nil {
		s.logger.Error("docs site unreadable; serving the built-in docs page", zap.Error(err))
		handleGetHead(r, "/", serveFallbackDocs)
		routes = []string{"/"}
	}
	if len(skipped) > 0 {
		s.logger.Error("docs site entries collide with API routes; not served", zap.Strings("entries", skipped))
	}
	s.siteRoutes = make(map[string]bool, len(routes))
	for _, route := range routes {
		s.siteRoutes[route] = true
	}
}

// siteFS is the docs site export the server serves: the embedded one unless a
// test injected its own.
func (s *Server) siteFS() fs.FS {
	if s.site != nil {
		return s.site
	}
	return web.FS()
}
