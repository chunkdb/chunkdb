# Release policy

Release operators must validate the [compatibility promise](../COMPATIBILITY.md), [durability contract](../DURABILITY_CONTRACT.md) and documented platform boundary before publishing.
Clients version independently and must be validated against protocol 3.

Use the [release checklist](RELEASE_CHECKLIST.md) for tests, archives and artifact checks.
Publish only artifacts whose target architecture, runtime dependencies and supported platform behavior have been verified.
Native Windows TLS claims cover MSYS2 UCRT64 and its OpenSSL package on Windows 10 or later.

Document known limitations and compatibility changes before release rather than weakening those claims after publication.
Historical release descriptions are in [the release history](../history/CHANGELOG_HISTORY.md).
