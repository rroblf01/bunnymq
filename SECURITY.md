# Security Policy

## Reporting a vulnerability

Email **ricardo.r.f@hotmail.com** with a description, reproduction steps and the
affected version. Please do not open a public issue for an unfixed
vulnerability. You will receive an acknowledgement as soon as possible.

## Defaults

- The default account is `guest`/`guest`. Change it before exposing the broker
  to a network.
- `loopback_users` is empty by default so the Docker quick start works from the
  host. Set it to `guest` (or a comma-separated list) to restrict accounts to
  loopback connections.
- TLS is disabled until `tls_cert` and `tls_key` are configured. Use TLS for
  every listener that crosses an untrusted network.
- Management HTTP uses Basic authentication. Put it behind a TLS terminator or
  enable the AMQP TLS configuration for the WebSocket endpoints; the management
  listener itself does not currently terminate TLS.

## Hardening checklist

- Replace the default password and remove unused users.
- Restrict vhost permissions to the smallest resource patterns.
- Enable TLS and disable plaintext listeners that are not needed.
- Keep the data directory writable only by the broker UID.
- Run the container as the provided non-root user.
- Monitor `/metrics` and set connection/message limits appropriate to the host.
