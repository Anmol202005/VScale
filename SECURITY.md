# Security

VScale is experimental development software. Frontend authentication, TLS, authorization, and production hardening are not implemented. The admin API includes a SQL execution endpoint and binds to loopback by default. Keep the gate, tablets, admin service, PostgreSQL, and etcd on trusted development networks.

Do not include credentials, connection strings, private data, or full query logs in a public issue. For a suspected vulnerability, use GitHub's private vulnerability reporting feature if it is enabled on this repository. Otherwise, contact the maintainer through the contact details on their GitHub profile before publishing sensitive details.

Public issues are appropriate for non-sensitive correctness bugs and documentation improvements.
