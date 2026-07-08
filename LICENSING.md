# Zenith Grid OS — Licensing

Zenith Grid OS uses a **dual license** model (Open Core):

## Community Edition (Free)

Everything **outside** the `enterprise/` directory is licensed under the
[Apache License 2.0](LICENSE). You can freely use, modify, and distribute
the Community Edition for any purpose, including commercial use.

**Includes:**
- Raft consensus engine
- TCP/mTLS networking + NAT traversal
- Task execution + WASM sandbox
- KV store + erasure coding
- REST API + JWT authentication
- CLI + REPL
- Basic scheduler + Prometheus metrics
- Connection pool, hash ring, phi detector
- UDP discovery, gossip protocol

## Enterprise Edition (Commercial License)

Everything **inside** the `enterprise/` directory requires a commercial
license. These features are designed for production deployments at scale.

**Includes:**
- Web monitoring dashboard
- Multi-tenant cluster isolation
- LDAP / SSO / SAML authentication
- Advanced AI scheduler (ONNX runtime, custom models)
- Enterprise audit logging + compliance
- Priority support + SLA guarantees
- Auto-scaling policies
- Role-based access control (RBAC)

## FAQ

**Can I use the Community Edition in production?**
Yes. Apache 2.0 allows commercial use with no restrictions.

**Can I fork the Community Edition?**
Yes. You must retain the copyright notice and license.

**Can I contribute to the Community Edition?**
Yes. Contributions to the `crates/` directory are welcome under Apache 2.0.
By contributing, you agree to license your contribution under the same terms.

**How do I get an Enterprise license?**
Contact us at veliercann10@gmail.com. We offer per-node, per-cluster,
and unlimited licensing options.

**What if I need one Enterprise feature but not all?**
We offer modular licensing. You can license individual Enterprise
components separately.

---

*This model is used by companies like GitLab, Grafana, CockroachDB, and Sentry.*
