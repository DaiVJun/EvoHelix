# Security Policy

## Supported Versions

EvoHelix is currently in active pre-1.0 development on the `main` branch. Security fixes are applied to `main` and included in the next release tag.

| Version / Branch | Supported |
| :--- | :---: |
| `main` (latest) | Yes |
| Older snapshots | No |

## Security Scope

We particularly welcome responsible reports affecting EvoHelix's core trust boundaries:

1. **Kubernetes Code Sandbox Isolation (`internal/sandbox`, `deploy/k8s/sandbox-policy.yaml`, `deploy/k8s/access.yaml`)**:
   - Container escape, privilege escalation, RBAC over-permissioning, network egress bypasses, or resource-limit / TTL reaping bypasses.
2. **Replay Proxy Side-Effect Protection (`internal/proxy`)**:
   - Any bug allowing non-read-only (`read_only: false`) tool calls to leak to live downstream backends during `replay` mode.
3. **PII & Secret Redaction (`internal/evolution`)**:
   - Failures in `maskPII` redaction when mining badcases from ClickHouse into datasets or candidate prompts.
4. **Control-Plane Integrity (`internal/configcenter`, `internal/release`, `internal/scheduler`)**:
   - Out-of-order route injection bypassing etcd `generation` CAS, or stale worker writes bypassing PostgreSQL `attempt_id` Fencing Token CAS.
5. **Denial of Service on the Online Hot Path (`cmd/gateway`, `internal/collector`)**:
   - Unbounded memory allocation bypassing `COLLECTOR_BUDGET_BYTES` or WAL disk limits.

> **Note on local development defaults:** `deploy/docker-compose.yml` and `deploy/apps.yml` ship with hardcoded local credentials (e.g., `evohelix` / `evohelix-local`) and plaintext internal connections for zero-friction local benchmarking. Production deployments must override all credentials, enable TLS/mTLS, and place internal control-plane APIs (`scheduler`, `replay-proxy`, `canary-controller`, `model-consumer`, `PPROF_ADDR`) behind private networks and authentication proxies.

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub Issues or Pull Requests.**

Instead, please report them privately using GitHub's Private Vulnerability Reporting feature:

1. Navigate to the repository's **Security** tab on GitHub: `https://github.com/Tsubaki-01/EvoHelix/security/advisories/new`.
2. Provide:
   - Affected component(s), file paths, and commit SHA.
   - Step-by-step reproduction instructions or a minimal proof of concept.
   - Potential impact and any suggested remediation.

### Response Timeline

- **Acknowledgment**: Within 72 hours of receiving your report.
- **Triage & Assessment**: Within 7 business days, including severity classification and expected remediation plan.
- **Coordinated Disclosure**: We will work with you to verify the fix and coordinate public disclosure once a patch is merged.
