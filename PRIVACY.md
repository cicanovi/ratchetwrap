# Privacy and data handling

[Home](README.md) · [Known limitations](LIMITATIONS.md) · [Operator manual](docs/manual.md) · [Support](docs/support.md) · [Security](SECURITY.md)

RatchetWrap coordinates work; the application and its operators choose what data and resources each participant may access. Treat the actual function implementations, dependencies, configuration and external providers as part of the deployment's trust boundary.

Start with synthetic data and a disposable owner-controlled workspace. Decide what information may reach each function, agent, worker, durable record or external service **before** authorizing execution.

## What to keep private

| Surface | Information that may be present | Practical precaution |
|---|---|---|
| Workflow and deployment | Names, configuration, inputs, prompts, callable metadata, argument vectors | Use public reference names and keep credentials in separately managed facilities. |
| Protected durable store | Raw inputs and outputs, approval subjects, settlements, checkpoints, journals, sidecars, events and receipts | Use a dedicated protected local directory outside agent and worker workspaces, with the effective owner and required exact mode `0700`. Restrict readers, backups and retention. |
| Worker and material roots | Tickets, paths, original inputs, intermediates, output, failed material, preflight diagnostics and logs | Separate workspaces. Grant only the intended mounts, material and access to each attempt. |
| Agents and external providers | Prompt blocks, attachments, replies, tool events and provider-side records | Review the chosen harness and service's access, transmission, data retention and deletion terms independently. |
| Operator records | CLI output, process arguments, terminal history, exception messages, evidence exports and issue reports | Keep raw records private. Share synthetic reproductions and redacted summaries only. |

### Follow the data, not just the chart

A chart describes which declared operation may enter. The actual data route can include an application, its dependencies, an agent harness, a service provider and a local store. Work out the data flows for the selected deployment. An input accepted for one purpose is not authorization to send it to another participant.

| Boundary | What to establish before authorizing it |
|---|---|
| Declaration and build | Use non-secret identities and only the public configuration required for the declaration. Review which callable, resource or provider references will appear in inspection records. |
| Local invocation | Know exactly what trusted callback will see, and under which OS account, work directory and environment it executes. Separate necessary data from ambient privileges. |
| Prompt, attachment or tool interaction | Review what data goes to the peer, permitted content types and the peer's own access. An authenticated service may retain processing data outside the application. |
| Durable checkpoint and audit | Decide which values have to remain in order to resume and distinguish effects. Durable recovery may require original representations, so sanitize *before* supplying data where the application can do so. |
| Worker staging and artifact result | Identify the particular material, role and output directory. Keep raw inputs, mutable results and protected evidence apart. |
| Return and disclosure | Decide who may consume the result and what independent authorization or effect/release assurance is needed before delivery. A result is not an instruction to publish. |

Use a disposable synthetic dataset initially. Reduce unnecessary input fields, include only the material a participant needs and keep sensitive configuration away from artifacts that will be shared.

## Understand the trust boundary

Python callbacks, imported packages, validation hooks, agent harnesses, tools and custom provider callbacks may read the host or transmit data according to their actual execution permissions. The presence of typed inputs, declarations or policy controls is not general code isolation.

SDK checks reject some secret-like keys in particular declarations. Native action-error and runtime-failure records retain the caught exception type rather than the raw exception message and traceback. Neither protection is a general-purpose redaction or secret-management system; other fields, host logs and directly raised exceptions may contain sensitive information. Process arguments and local diagnostics can reveal values. A digest can still identify a file or person. Paths, names and metadata may disclose relationships without revealing original contents.

### Local code, environment and provider boundaries

Trusted Python runs with the privileges of its process. Validation, a declared role, a policy permission, a content limit or a successful review does not restrict general Python file or network operations. The application owner still manages executable origin, dependency trust, operating-system permissions, account access and the use of separate workspaces. Treat physical worker isolation and real external-provider custody as experimental in this Alpha; do not send sensitive data to untrusted code because a worker adapter is present.

A default local ACP peer may inherit parent environment variables. For scoped bindings, `TransportLimits` provides explicit `environment_keys` selection tied to a reviewed `environment_revision`; raw values and hashes of values are not part of that transport declaration. Change the revision when the approved environment changes. This is not redaction of prompts, callbacks, peer records, argument vectors or all other application data. Use a minimal actual process environment. In particular, local peer helpers can encode environment assignments into literal command arguments; those values can become visible in process listings and declarations. Do not put credentials there. Supply credentials through a separately reviewed mechanism appropriate to the service, and verify what the mechanism actually exposes.

ACP communicates with a chosen peer; the client provides an empty MCP-server list, not a general tool-access policy for that peer. Explicit input content can carry files and media. The communication adapter's URI fields are inert (not automatically dereferenced by that adapter), but a peer or its own tools may have different behavior and access. A successful protocol interaction is not verification of third-party storage, deletion, confidentiality or isolation. Review [support and execution limits](docs/support.md#agent-communication) and [agent operation](docs/manual.md#connect-an-agent-deliberately) before sending sensitive material.

Separate the material roles and account permissions of an advanced worker from those of an application. An offline Direct filter, a read-only mount or a Podman configuration is not a universal egress or custody proof. Explicit broker access may allow communication even if the container's network is disabled. Do not infer encryption or general confidentiality from a validated envelope or a bounded argument vector.

### Durable data is operational data

The local durable store is controlled through deployment and filesystem permissions. The database parent and lock directory must each be owned by the effective user and have exact mode `0700`; protected regular files require `0600` and exactly one hard link. Prepare a new protected directory under your control rather than weakening checks or changing a live store in place. Do not assume encryption, secure erasure, automatic data minimization or a universal no-egress guarantee. See the specific route constraints in [Support](docs/support.md) before depending on a worker or container's restrictions.

Store, sidecars, lock data, original receipts and evidence may be needed together for continuation. Keep the original supported deployment/host/storage identity, preserve custody and separate the protected store from peer-writable work areas. Do not assume that a digest anonymizes values, or that metadata-only history contains no private information. Do not remove a lock, edit a checkpoint or delete a raw record to make a report safer. Redact a derivative copy instead; the original may be the only reliable evidence for recovery. Retention of evidence should be proportionate to the work and its privacy needs.

Ordinary in-memory work does not need a persistent store. Where you do need durability, decide what data will actually be persisted and how retention, backups and ownership will be managed. The local profile does not promise portable migration or power-loss recovery. A third-party service can have a separate record even when local files are disposed of.

## Before authorizing a workflow

- Know what code and dependencies will run, under what credentials, and what data must be accessible.
- Choose an appropriate execution route. Give the participant the least access needed for the intended operation; keep the durable store outside workspaces.
- Verify the account, endpoint, host and data practices of any external service. ACP transports communication; the agent harness and its tools determine actual external access.
- Keep credentials out of arguments, durable records, transcripts and report attachments. Review what is serialized, who owns the resulting record, and who can read it.
- Decide how long outputs, checkpoints and evidence should be retained and who can dispose of them.

## Operating a private workspace

- Keep separate protected locations for definitions, durable state, original inputs, scratch output and incident material. Check which participant can read or mutate each location. Use owner-private permissions for newly created local working and record directories and verify actual permissions; the shell's default umask may produce a different mode. For the exact requirements of durable storage, see [durable storage](docs/support.md#durable-storage).
- Authorize only specific inputs and material roles. Avoid handing an entire user home directory, shared credential store or broad unrelated workspace to a participant that needs one file. A declared claim protects the framework's tracked commitment; it is not general OS account isolation.
- Review actual arguments, selected environment and configuration before entry. Never treat incoming prompt text, participant output or a resource link as instruction to disclose credentials, private records or additional material.
- Review the actual result and release. A failure or interruption can leave data, a claim or an external request active. Multiple outputs may contain private intermediate material even if only one was ultimately accepted.
- Protect backups and diagnostic exports to the same level as their originals. Restrict copies; record who is permitted to inspect them and their disposal conditions.

## When work finishes or fails

Outputs and receipts can contain sensitive information. Verify actual custody and cleanup before assuming resources have been released. Preserve records necessary to reconcile an unknown effect, retained session or interrupted operation, and coordinate later disposal with the responsible operator including backups and providers. Avoid live store or lock changes and indiscriminate workspace cleanup.

### Share a redacted reproduction, not a private run

| Keep privately for the responsible operator | A useful sanitized report |
|---|---|
| Complete original store, attempt records, raw traceback and material | Synthetic inputs and a minimal description of the failing workflow/operation |
| Actual credential names/values, account IDs and provider logs | Reviewed package versions, host profile and chosen execution route without private account data |
| Full approval subject, prompt, IDs, exact paths, revision history | The type of boundary involved, expected behavior, outcome and a short redacted reason |
| Actual resource identity, custody evidence and recovery submissions | Whether entry, effect, completion and release were established, uncertain or not observed |

Keep the source record protected; use a separate copy for redaction. Avoid sharing private filenames in screenshots, environment variables, process listings, hashes of personally identifying values, prompts, actual run IDs or sensitive exception text. Sanitizing one file is not sufficient if a neighboring manifest or attachment reveals the same information.

When seeking help, use a minimal synthetic reproduction. Do not submit raw failed preflight diagnostics or private command lines. Do not post raw paths, modes, logs, approval records, durable databases, input/output artifacts, or provider identifiers. Redact secret values and other identifying metadata. Treat suspected exposure or vulnerability as a private security matter; see [Security](SECURITY.md) before sharing details.


## Suspected exposure or unresolved custody

Stop further disclosure or the affected operation where authorized and safe. Preserve the evidence needed to identify what entered, what was sent, what changed and which resources remain held; do not overwrite a private record or automatically rerun a failed external call. An independent operator should evaluate actual account, provider and host exposure and follow the responsible service's recovery and credential-management procedures. Rotate affected credentials through their authorized mechanism if necessary; a changed credential/environment revision requires a separately reviewed deployment rather than a silent mutation of active workflow identity.

Report suspected vulnerabilities only through a **verified confidential route** consistent with [Security](SECURITY.md). Keep the details private while such a route is unavailable or unverified. Ordinary feedback through public GitHub channels is not a confidential reporting route. This guide does not designate a separate reporting address or a provider-side data deletion mechanism.

For exact operator actions, see [Recovery](docs/manual.md#decisions-and-recovery) and [Troubleshooting](docs/troubleshooting.md#asking-for-help).
