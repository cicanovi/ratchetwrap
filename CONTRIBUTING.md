# Contributing to RatchetWrap

[Home](README.md) · [Known limitations](LIMITATIONS.md) · [Roadmap](ROADMAP.md) · [Support](docs/support.md) · [Security](SECURITY.md)

RatchetWrap is intended to support work we haven't imagined. We welcome ideas from people who are learning to author a single workflow, building complex systems, studying the architecture or simply exploring what might be possible.

## Tell us about your experience

You don't need to submit a patch to help. Useful feedback includes:

- What you tried to build and why.
- What felt easy, what was confusing, and where you encountered friction.
- A missing capability that prevented you from completing a real task.
- A concrete unexpected result, refusal or bug.
- A better explanation, small API improvement, or alternative design.

When reporting unexpected behavior, include the exact native and SDK package versions used, host OS and Python version, interpreter-linked SQLite details when relevant, optional provider profile, what you expected, what actually happened, and the smallest synthetic reproduction you can share safely. Good documentation improvements can explain a problem without needing a code change.

Keep actual application data, credentials, durable stores, raw logs, provider records, private paths and unrelated personal information out of public reports; see [Privacy](PRIVACY.md). For ordinary feedback, use the project’s GitHub Issues when available; if GitHub Discussions is enabled, informal questions and ideas are welcome there as well. Suspected vulnerabilities require confidential treatment; read [Security](SECURITY.md) before disclosure. Responses and fixes are not promised.

## What kind of feedback is most useful?

| What you experienced | What to share through an appropriate ordinary or confidential feedback route |
|---|---|
| Confusing guide or onboarding step | The exact page and section, what you expected, what you tried, and the wording or example that would have helped. |
| Unexpected workflow result | A minimal synthetic definition, API route used, package versions, expected and observed outcome, and whether external work was involved. |
| A refusal or exhausted limit | The smallest non-sensitive relevant declaration, the stage in the lifecycle and the outcome/reason; avoid raw approval subjects, stores or provider logs. |
| A missing capability | The actual workload and the smallest capability that would remove unnecessary friction; mention the native/SDK route you considered. |
| A possible vulnerability, confidentiality breach or unsafe authority/custody behavior | Keep the sensitive details private. Follow [Security guidance](SECURITY.md) and use a verified confidential route when available. Do not put the details into ordinary feedback. |

Please distinguish observations from interpretation. “The program returned this outcome” is different from “the external operation must not have happened.” A report does not need the complete production workspace, a dump of a durable store, a service transcript, or secrets.

### A small problem report

The following text illustrates the level of information that can be useful without including personal data. It is a reporting format, not a delivered test fixture or a requirement to recreate a failure.

```text
Package versions: matching native and SDK version used
Environment: supported Python/OS; linked SQLite version only if relevant
Interface: native Workflow or SDK composition, lifecycle route
Expected: what the program should do
Observed: actual outcome and non-sensitive reason, if known
Smallest safe illustration: invented values and a short inline fragment
External effects/custody: not involved, observed, or uncertain (as established)
Evidence limits: what was observed vs what was not investigated
```

Do not include raw filesystem paths, process or account identifiers, credentials, request subjects, prompts containing sensitive material, private output artifacts or real data. If an external action is unresolved, retain authorized evidence privately and investigate through the appropriate operator or confidential route rather than blindly repeating the action to obtain a cleaner report.

## Propose a change

1. Describe the problem first. Explain how the present API falls short and what concrete benefit the proposed change provides.
2. Prefer small reusable capabilities. Keep domain assumptions, provider accounts and deployment policies outside general framework logic. Maintain the option to author directly with the native runtime or through the SDK.
3. Explain which trust, authority, resource, compatibility or recovery contracts could change. A convenience path must not accidentally acquire capabilities or obscure an uncertain external effect.
4. Provide focused, deterministic checks for the intended behavior and meaningful refusals. State prerequisites, actual observations, skipped or blocked paths, limitations and unresolved effects. Use disposable local inputs. Do not include live credentials, paid services or destructive actions in routine checks. The project test suite is not distributed with this Alpha; include the focused check you used.
5. Describe the user-facing change, affected imports and support boundary, and update the corresponding documentation. Keep original notices and relevant compatibility information.

Small, well-understood improvements are welcome. A long-standing question, a useful default, or clearer explanation can matter more than a large new abstraction.

Proposals remain proposals until reviewed and accepted. Integration and release are separate decisions. A request that fits the current architecture may need only a documentation change; a proposed shortcut that affects admission, resource accounting, identity or recovery needs a clear reason and narrow evidence. There is no benefit in accumulating speculative changes without a user need.

## Documentation contributions

Clear writing can improve a framework without changing a line of implementation. For changes to the documentation, prefer a complete minimal explanation at the point of need, with exact imports and supported behavior.

- Make first-use code short enough to understand. More involved examples belong in the relevant guide, not at the top of every page.
- Identify the actual profile: native alone, matched native and SDK, local durable, optional ACP, or an advanced route with separate limits.
- Keep source snapshot, individual package archive and installed module names distinct. Check internal links in the appropriate context.
- Use static source review and focused observations with an explicit distinction between a snippet that executed and a listing that illustrates only a configuration shape.
- Put detailed prerequisites and execution boundaries in the canonical [support guide](docs/support.md), and link to them rather than maintaining contradictory duplicate tables.
- Do not promise an implementation change, release date, production guarantee or public reporting route that has not been established.

## Rights and transparency

Contribute only material you have the right to submit under the applicable project terms. Identify external sources, licenses, attribution requirements, copied fragments and generated material; describe what was generated with AI assistance, what was independently verified and what remains uncertain. Check relevant employment, contributor and service terms. Do not submit proprietary prompts, personal data or employer-owned material without appropriate rights.

RatchetWrap is licensed under the GNU Affero General Public License version 3 only (AGPL-3.0-only). See [LICENSE](LICENSE), [NOTICE](NOTICE) and [third-party terms](THIRD_PARTY.md). External software retains its own terms. Only submit material you have the right to contribute under the applicable project terms; preserve applicable notices.

## Working together

Be respectful, precise and open to correction. Discuss behavior and evidence, not assumptions about people. Distinguish a design suggestion from an implementation, and an observed result from a verified general guarantee. Refer to AI models by name in project prose. Acknowledge the contributions of people, AI collaborators and upstream software communities.

Many thanks to everyone who takes the time to make RatchetWrap or its documentation more useful.
