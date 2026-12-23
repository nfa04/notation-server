# Security Policy

## Supported Versions

Notation Server does not have tagged releases yet. Security fixes are applied to the `main` branch
and published to the `latest` container image.

| Version | Supported |
| --- | --- |
| `main` (`latest`) | Yes |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues or pull requests.

Instead, report them privately using either:

- GitHub's [private vulnerability reporting](https://github.com/nfa04/notation-server/security/advisories/new)
- Email: `aeby.noel@gmail.com`

To help verify and fix the issue quickly, please include:

- The affected commit SHA (or image digest)
- The affected route, component, or file path
- Steps to reproduce or a clear explanation of the flaw
- Expected impact

## Scope and Security Model

Before reporting, please review [docs/server/security.md](docs/server/security.md), which describes
the server's threat model and intentional design choices (for example, transparent accounts vs.
blind accounts, and the fact that file paths and metadata are visible to the server in both modes).

## Disclosure and Credit

I will acknowledge receipt of your report, verify the issue, and work on a fix. If you would like
credit, please let me know the name (and optional handle or URL) to include in the fix commit and
any advisory.
