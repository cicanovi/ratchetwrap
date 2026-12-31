# Security

[Home](README.md) · [Privacy](PRIVACY.md) · [Support boundaries](docs/support.md)

## Reporting a vulnerability

GitHub private vulnerability reporting is the preferred confidential reporting route. If the project’s GitHub repository displays **Report a vulnerability** under its Security tab, use that form to submit a private report. Do not post vulnerabilities, exploit details or sensitive data in a public issue, discussion or pull request. If private reporting is not available, keep the sensitive details private until a confidential route is available. There is no dedicated technical support service, promised response time or commitment to a particular fix.

The project owner coordinates triage and disclosure. A useful private report identifies the affected package and version, host profile, expected protection, observed behavior, impact and a minimal synthetic reproduction. Omit credentials, real subjects, full stores, user directories and raw logs. No response deadline is promised.

If credentials escaped, stop the affected activity, notify the responsible operator privately, revoke or rotate exposed credentials through the provider and assess other copies, archives and logs. Limiting future access alone cannot retract prior disclosures.

## Scope and responsibilities

Security review for this Alpha focuses on the [reference Linux profile](docs/support.md). Verify artifacts against independently trusted digests and install into clean environments. Treat dependencies, Python callbacks, configuration, policy code and executable paths as trusted inputs. A statechart controls declared operations. Arbitrary Python can use ambient host privileges outside those declarations.

- Permit only reviewed actions and effects. Use real current decisions for protected work. Never treat a generated proposal, prompt reply, diagnostic or readback as a grant.
- Keep durable storage and execution evidence outside agent-writable locations. Use owner-only roots. Quarantine an unresolved claim. Preserve the evidence and leave the resource unavailable until reconciled.
- Verify endpoint identity and provider controls. Local ACP trust permits launching code. Tool restrictions in one request do not contain the entire harness.
- Check actual process custody, resource restrictions, data access and cleanup for each worker route. A custom callback inherits no automatic sandbox. An unconfirmed effect or release needs review before reuse.

Read the [operator manual](docs/manual.md) before connecting real agents, tools or sensitive data.
