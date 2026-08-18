# Security policy

Please report suspected vulnerabilities privately to the repository maintainers rather than opening a public issue. No supported release line has been declared yet.

## Current posture

- Upstream destinations come only from validated configuration and must use HTTP or HTTPS with no embedded credentials.
- Incoming requests cannot turn FaultGate into an unrestricted forward proxy.
- Go's standard HTTP server and reverse proxy handle protocol parsing, hop-by-hop headers, cancellation, and response streaming.
- Read-header deadlines mitigate slow-header attacks. Operators remain responsible for placing appropriate body-size and network controls around untrusted public traffic.
- Debug logging does not log request headers or bodies.
- Retry buffering defaults to 1 MiB and cannot exceed 64 MiB per request. Oversized bodies are sent once without replay.
- Health checks do not follow redirects and target only configured upstream hosts.
- Rate limiting occurs before retry buffering or upstream work.
- Fault responses carry an explicit marker and active fault routes are warned at startup.
- Shadow concurrency, request bodies, response hashing, headers, redirects, and time are bounded. Shadow-marked requests cannot recursively shadow themselves.
- Captures use mode-`0600` atomic persistence and redact common credential headers by default.
- Replay omits redacted and hop-by-hop headers, refuses incomplete bodies, does not follow redirects, and requires explicit confirmation.
- The dashboard, JSON event feed, and Prometheus endpoint expose operational metadata and can bind only to a loopback address.
- Request paths appear in the bounded local event stream but never in metric labels. Query strings and request headers are not emitted as observability events.

Shadowing can forward credentials to its configured target, and replay can repeat side effects. Treat both destinations as trusted and inspect mutating captures before replay. Access the local dashboard directly or through an authenticated operator-managed tunnel; FaultGate exposes no remote fault-control or replay HTTP endpoint.
