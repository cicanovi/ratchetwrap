# Where RatchetWrap could go

[Home](README.md) · [Known limitations](LIMITATIONS.md) · [Contributing](CONTRIBUTING.md)

RatchetWrap begins with a simple ambition: make useful work easier to express, compose, govern and carry forward. A general framework becomes meaningful through what people build with it. The most valuable next steps may become apparent only after people have used it in situations its original developers did not anticipate.

This is a collection of **possible directions**, not a committed schedule, promise of features or claim that these capabilities already exist. Work should follow demonstrated needs and the effort required to deliver dependable results.

| Direction | What we hope to learn or improve |
|---|---|
| Easier authoring | Make the shortest paths feel like ordinary Python, and improve the way users graduate to explicit graphs, richer types, feedback and reviewed deployments. |
| Reusable composition | Improve discovery, inspection and safe reuse of components across different applications without tying them to a particular factory or provider. |
| Durability and scale | Learn from real persistent workloads; improve performance, diagnostics and operational ergonomics without compromising identity, authority or transactional correctness. |
| Observability and tooling | Make it easier to understand the structure of a workflow, why a decision was made, what consumed a budget, and what remains unresolved after interruption. |
| Interoperability | Expand support for useful agents, workers and execution facilities as concrete use cases justify specific adapters and their support obligations. |
| Flexible planning and adaptation | Continue exploring controlled definition generation, reuse and dynamic work organization, preserving authorizations and limits. |
| Broader environments and distributed work | Investigate other supported platforms and larger/decentralized deployments carefully. Neither broad portability nor distributed execution is currently a promise. |
| Learning and participation | Improve guides, accessible APIs, contributed reusable parts and small-scale integration patterns in response to how people actually use the framework. |

## Questions we want real usage to answer

The most useful next step may be taking a step out of the author’s way. A framework improves when its interfaces remove recurring problems, not simply when there are more interfaces. We are particularly interested in learning about the problems people encounter at the boundaries between small and larger workflows.

### Authoring and composition

Where do ordinary Python functions stop being enough? Are typed ports and guarded routes easy to understand? When do users need to repeat configuration, duplicate a declaration, traverse multiple levels of the API or drop down to a native definition unexpectedly? Which useful patterns would benefit from a reusable component rather than another mandatory abstraction?

Possible improvements include clearer error diagnostics, easier inspection of ports and placements, more convenient ways to describe and compare a proposed change, and better guidance when a shorthand cannot express a legitimate callable. Such improvements should preserve explicit authority and keep the direct native path available.

### Decisions, continuity and practical operation

Which workflows need a human answer hours or days later? What information do operators need when a workflow waits, refuses, parks, exhausts a limit, or has uncertain external effects? Can current run identifiers and readback make that situation understandable without exposing people's private data? Which durable workloads need more efficient inspection, storage behavior or family accounting?

The goal is to reduce uncertainty and operational friction, while keeping identity, permission, reconciliation and resource custody meaningful. Useful directions could include read-only workflow visualizations, explanations of pending decisions, and clearer descriptions of the scope of an attempt. A visual display or a more convenient API should not be a stronger authorization mechanism merely because it is convenient.

### Interoperability and controlled change

Different participants, tools and execution environments have different capabilities. We want to learn which real integrations are most useful, what a dependable boundary for each looks like, and what belongs in a reusable framework rather than a particular application. External provider assurance, supported platforms and larger distributed deployments need their own design and evidence; they should not be inferred from an existing local interface.

We are similarly interested in the point at which fixed composition is insufficient: discovering work, proposing a bounded definition, reusing a verified component, and adapting a permitted section of a more involved workflow. The ability to propose a change must remain distinct from the right to grant it more resources or authority.

### A long-term aspiration

A person should be able to describe a small, meaningful piece of work and gradually grow that piece into something sophisticated without having to throw away the original design. A framework should make reusable capabilities composable and understandable while letting the application decide what constitutes a useful result.

That aspiration guides experimentation; it is not a promise that automatic workflow synthesis, distributed execution or universal provider safety is already available.

## Principles for future work

- Make simple things simpler before adding another layer.
- Build reusable capabilities rather than application-specific special cases.
- Keep deterministic computation, judgment and authority distinct.
- Preserve correctness while improving ergonomics and measured performance.
- Be honest about execution environments, resource limits, external effects and support.
- Introduce complexity when it solves a real problem, not merely because a more complicated design is possible.

## Your ideas

What would you like to build? Which parts of RatchetWrap make that easier? Which parts get in the way? What other kinds of workflows or factories would you like the framework to support?

We are particularly interested in concrete use cases, short sanitized reproductions, practical accessibility improvements and alternatives we haven't considered. Ideas from people working outside the project's original use cases are very welcome.

Examples of especially helpful feedback include:

- “This two-step local calculation was easy; adding a human decision required me to learn three new concepts that I could not distinguish.”
- “I had a reusable unit, but changing one placement made it difficult to see which other bindings or resource claims were affected.”
- “I could not tell whether an interrupted operation had entered the participant, returned a result, or released a workspace.”
- “I want to express this dependency relationship while retaining a feedback loop inside the selected task.”
- “The library refused something correctly, but the error did not tell me what supported route to use.”

These are hypothetical forms of useful reports, not claims about known bugs or commitments to implement a specific fix. Please include context and expected behavior using synthetic data.

No proposal needs to be a complete implementation. A useful question, a discovered limitation or a description of unnecessary friction can be as valuable as a feature. Please see [Contributing](CONTRIBUTING.md) and follow [private security guidance](SECURITY.md) for vulnerabilities.
