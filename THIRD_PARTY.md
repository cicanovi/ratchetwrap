# Software and corresponding source

The two project distributions contain RatchetWrap code and documentation. The framework source includes the native and SDK build contexts, user guides and notices. External dependencies are obtained separately. Any matching release artifacts or locks must be provided and verified separately. Each external project retains its own terms. Read its license and any notices in its installed distribution or original wheel, including notices for embedded components.

## Building the same version

If distributing wheels for 0.1 Alpha, keep the complete matching framework source, both source archives and the public release checksum record alongside them. Ask the distributor for these exact sources if any are missing. Compare the artifact checksums and source identity with the authenticated release record. Use the source location verified by the distributor. A branch tip can change. Match the exact release.

| Wheel | Source archive | Project directory in source snapshot |
|---|---|---|
| ratchetwrap-0.1.0a1-py3-none-any.whl | ratchetwrap-0.1.0a1.tar.gz | Repository root |
| ratchetwrap_sdk-0.1.0a1-py3-none-any.whl | ratchetwrap_sdk-0.1.0a1.tar.gz | packages/ratchetwrap-sdk |

Each project includes its own pyproject.toml, source under src, README and three license documents. In a fresh Linux x86_64 CPython 3.12.16 environment with the build tools below installed, enter either project directory or the corresponding extracted source archive. Choose a new output directory outside the project.

```sh
umask 022
export SOURCE_DATE_EPOCH=946684800 LC_ALL=C.UTF-8 TZ=UTC
python -I -B -m build --no-isolation --wheel --sdist --outdir ../dist .
```

The source snapshot contains user documentation and embedded instructional snippets, not bundled applications. The quickstart explains clean-environment installation from matching source. Neither a private build hook nor a provider account is required. When conveying a covered modified work, review the full license, including the source obligations for conveyance and the offer of source to users interacting remotely with a modified version under section 13.

## Reference packages

The table identifies the license designations for the listed reference dependency and build-tool versions. These are reference versions, not a claim about every installation. Binary wheels may include further upstream components. Check the actual packages, licenses and bundled components you redistribute, and preserve applicable notices.

| Use | External packages and versions | License identification |
|---|---|---|
| Statecharts and validation | python-statemachine 3.2.2, pydantic 2.14.4, pydantic-core 2.50.5, annotated-types 0.9.0, typing-inspection 0.4.5 | MIT |
| Typing support | typing-extensions 4.16.0 | PSF-2.0 |
| Optional ACP | agent-client-protocol 1.1.0 | Apache-2.0 |
| Build tooling | pluggy 1.7.0 | MIT |
| Build tooling | packaging 26.4 | Apache-2.0 OR BSD-2-Clause |
| Builds | build 1.4.0, hatchling 1.29.0, pyproject-hooks 1.3.3 | MIT |
| Builds | pathspec 1.1.1 | MPL-2.0 |
| Builds | trove-classifiers 2026.9.21.13 | Apache-2.0 |

The interpreter, SQLite, installer, operating system, container engine, agent programs and hosted services are separate dependencies or optional tools. Their licenses, service terms and access controls apply independently. The reference installer is pip 26.3.1 with its own bundled notices. No provider is bundled or provisioned.
