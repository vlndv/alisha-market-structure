# Standalone test results

| Interpreter | Installed-wheel tests | Failures | Skips |
| --- | --- | --- | --- |
| Python 3.11 | 50 | 0 | 0 |
| Python 3.14 | 50 | 0 | 0 |

Each test suite ran in a separate wheel-only environment with the required pytest tools.
The package imported from site-packages and RAGNATELA was deliberately unavailable.
The tests cover deterministic state transitions, research packet schemas and replay contracts.
The README synthetic example executed. Wheel and source distribution passed strict Twine validation.
The replay test waits for the observed outcome receipt to become visible to the Windows wall clock.
The test retains the original decision, availability and maturity assertions.
Checksums are recorded in the [release manifest](PUBLIC_RELEASE_MANIFEST.json).
