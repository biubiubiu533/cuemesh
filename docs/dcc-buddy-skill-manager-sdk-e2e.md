# DCC Buddy Skill manager SDK integration

This optional offline check exercises the same marketplace API that DCC Buddy Desktop uses. The bridge is compiled outside CueMesh's Cargo workspace and points to the read-only cached dcc-mcp-sdk checkout at revision b4a43959623d0e74b9e644834e7be4de170edea8.

The check uses MarketplaceService for source registration, catalog lookup, installation, installed-state reads and the SkillScanner and build_skill_manifest verification path. It creates one inert SKILL.md and a local catalog under a fresh temporary root. The source directory contains only that text file. The fixture is never executed.

The Python harness then exposes a loopback dcc-buddy/automation-v1 peer. Its receipts cover approval fencing, a deliberately lost install acknowledgement, fresh-process reconnect, durable duplicate suppression, cancellation before SDK dispatch and an empty second account root. The peer is a test transport for the production protocol. The marketplace and skill operations remain real SDK calls.

Run it from the repository root on Windows.

~~~
$env:CARGO_TARGET_DIR = 'P:/codex/cuemesh-1227/build-skill-host'
$env:CARGO_BUILD_JOBS = '2'
$env:CARGO_PROFILE_TEST_DEBUG = '0'
$env:CARGO_PROFILE_DEV_DEBUG = '0'
$env:CARGO_INCREMENTAL = '0'
vx python -I -B tests/e2e/dcc-buddy-skill-manager-sdk.py --sdk-root 'C:/Users/hallong/.cargo/git/checkouts/dcc-mcp-core-1f126f2d96c8aea7/b4a43959623d0e74b9e644834e7be4de170edea8' --build-root 'P:/codex/cuemesh-1227/build-skill-host'
~~~

The harness forces Cargo offline mode, uses dead-loopback proxy settings and supplies private values for HOME, profile directories, CueMesh account paths, marketplace storage and Skill discovery paths. It does not validate Desktop UI behavior, a real provider, remote catalog signatures, remote downloads or Desktop reload execution. The SDK result reports reload_required and skill_reload because that is the official API contract. A Desktop host still owns the actual reload.

The optional bridge is useful when the cached official SDK is available. A checkout without that exact SDK revision should report the missing path and skip this check. Copying SDK sources into CueMesh or adding a production Rust dependency is outside this integration.
