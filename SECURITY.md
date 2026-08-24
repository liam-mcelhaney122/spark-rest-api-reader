# Security Policy

## Supported versions

Only the latest release receives security fixes.

## Reporting a vulnerability

This library handles credentials (bearer tokens, API keys, OAuth client
secrets) on your behalf, so security reports are taken seriously.

**Please do not open a public issue for a vulnerability.** Instead, use
GitHub's private vulnerability reporting: go to the repository's
**Security** tab and click **Report a vulnerability**, or email
liam.mcelhaney122@gmail.com.

You can expect an acknowledgement within a few days. Please include a
description of the issue, steps to reproduce, and the affected version.

## Scope notes

- Reader options are plain strings that Spark ships to executor processes;
  secrets passed via `.option(...)` are visible in the Spark UI's query
  plans on some Spark versions. Treat cluster access as equivalent to
  access to those secrets.
- `verify_ssl=false` disables TLS verification by explicit user choice; it
  is documented as not recommended and is not considered a vulnerability.
