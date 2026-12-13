# Security policy

The [protocol draft](rfc.md) and its [generated reference](docs/frame-index.md)
define the target of security review. Development revisions are not a
production-support promise.

Report vulnerabilities privately through GitHub **Security → Report a
vulnerability**. Include the affected commit and crate or section, a minimal
reproduction with synthetic credentials and the expected security boundary.
Do not disclose a live system, user payload or secret in an issue.

In scope: authentication and principal isolation, authorization and revocation,
attachment control, idempotency and fencing, schema and frame handling,
confidentiality of public projections, replay isolation and resource bounds.
A host must protect its transport and authorize its own effects independently.
