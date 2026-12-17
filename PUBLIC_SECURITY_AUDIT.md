# Public security audit

The release uses an explicit file allowlist. The source package, tests, frozen specifications and
versioned schemas were reviewed for local paths, identities, authentication material, internal operational
receipts and raw datasets. The copyright notice retains the required attribution. Runtime URL handling
is limited to an optional loopback model adapter. Tests use synthetic local input.

Both distributions were opened and their member names and file bytes checked against the public source.
Publication also requires a single clean root commit, exact Git object review and an empty or compatible
destination. The [release manifest](PUBLIC_RELEASE_MANIFEST.json) records the payload and build hashes.
