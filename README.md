# Kerbernetes (k10s)

[![Artifact Hub](https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/kerbernetes)](https://artifacthub.io/packages/search?repo=kerbernetes)
![GitHub License](https://img.shields.io/github/license/froz42/kerbernetes)


![Kerbernetes Logo](assets/kerbernetes_tiny.png)

## Description

Kerbernetes is a Kubernetes authentication service that integrates with Kerberos and LDAP for secure access control.

## Auth Mecanism Overview

```mermaid
sequenceDiagram
    participant Client
    participant KDC as Kerberos KDC
    participant Kerbernetes as Kerbernetes API
    participant LDAP as LDAP Server
    participant Kubernetes as Kubernetes API Server

    Client->>KDC: kinit user@EXAMPLE.COM (request TGT)
    KDC-->>Client: TGT (Ticket Granting Ticket)

    Client->>KDC: Request Service Ticket for HTTP/kerbernetes.example.com
    KDC-->>Client: Service Ticket (TGS)

    Client->>Kerbernetes: HTTPS request with SPNEGO token
    Kerbernetes->>KDC: Validate SPNEGO ticket
    KDC-->>Kerbernetes: Ticket valid

    alt LDAP integration enabled
        Kerbernetes->>LDAP: Lookup user & groups
        LDAP-->>Kerbernetes: User info & groups
    end

    Kerbernetes->>Kubernetes: Map user/groups to RBAC roles
    Kubernetes-->>Kerbernetes: Authorization result

    Kerbernetes-->>Client: Response with auth token / access granted

```

## Features

- Kerberos-based authentication endpoint.
- LDAP integration for user and group management.
- Automatic reconciliation of Kubernetes RoleBindings and ClusterRoleBindings.

## Setup

See the [Setup Guide](https://github.com/froz42/kerbernetes/wiki/Setup) for detailed instructions on how to set up Kerbernetes in your environment.

### Deployment

Kerbernetes can be deployed using Helm. The Helm chart is available on [Artifact Hub](https://artifacthub.io/packages/helm/kerbernetes/kerbernetes).

```bash
helm repo add froz42 oci://ghcr.io/froz42/kerbernetes
helm install kerbernetes froz42/kerbernetes
```

## Authorization consistency under concurrent logins

Each login flows through
`SPNEGO → AuthAccount → UpsertServiceAccount → LDAP reconcile → IssueToken`.
The reconcile step is what turns LDAP group mappings into managed
`RoleBinding`/`ClusterRoleBinding` objects, and it is the focus of the
correctness guarantees below:

- **Per-user serialization.** Concurrent logins for the same account are
  serialized through a reference-counted keyed mutex, so their
  read-modify-write reconciliation cannot interleave. Concurrent logins for
  different accounts still run in parallel.
- **Convergent mutations.** Service-account and binding creation is idempotent
  (`AlreadyExists` is treated as success), so a retry or a second replica
  converges on the same objects instead of returning an opaque 500.
- **Atomic, detached reconciliation.** The create/update/delete sequence runs on
  a context detached from the request (`context.WithoutCancel`) with a bounded
  timeout, so a client disconnect or shutdown cannot stop it midway and leave a
  half-created binding set.
- **Fresh binding snapshots.** The LDAP group bindings informer deep-copies
  returned objects (no shared-slice mutation) and relists periodically, so a
  CRD create/update/delete is reflected for subsequent logins well within the
  2 second budget.
- **Graceful drain.** On `SIGINT`/`SIGTERM` the service stops admitting new
  logins (`503`, retryable), waits for in-flight logins to finish, drains HTTP,
  then stops the informer.

### Reproducible local verification

The acceptance checks run against an in-process simulated Kubernetes API (the
fake clientset) and a simulated LDAP directory, with no real cluster or Kerberos
credentials:

```bash
make test        # all simulated-chain tests
make test-race   # concurrent convergence under the race detector
make bench       # login latency / allocation figures
```

The tests cover: 20-way concurrent login convergence (no partial 500s),
exact desired binding sets (missing added, surplus removed), 2-second binding
change freshness, revocation after binding/membership removal, graceful
shutdown without half-created bindings, the P95/P99 latency budgets, and the
informer snapshot-detachment guarantee.

## Contributing

Contributions are welcome! To contribute:

1. Fork the repository.
2. Create a new branch:

   ```bash
   git checkout -b feature-name
   ```

3. Commit your changes following the conventionnal commit message format:

   ```bash
   git commit -m "feat: add new feature"
   ```

4. Push to your branch:

   ```bash
   git push origin feature-name
   ```

5. Open a pull request.

## License

MIT License

Copyright (c) 2025 froz

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
