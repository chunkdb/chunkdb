# Rotate a password

A user can hold two verifiers, so clients move to a new password while the old one still logs in:

```cql
ALTER USER bot ADD VERIFIER $1
ALTER USER bot DROP OLD VERIFIER
```

With chunk-cli, connect as the user itself and let the CLI compute the verifier:

```sh
chunk-cli --uri 'chunk://bot@127.0.0.1:4242/' "ALTER USER bot ADD PASSWORD"
```

Elsewhere, compute the new verifier with the salt and iteration count of the current one.
They are the `<iterations>:<salt>` part of the current verifier text, and a login as the user receives them as `i=` and `s=` in the SCRAM server-first message.
In chunkdb-js use `scramVerifier(password, { salt, iterations })` with the decoded salt bytes, and in chunkdb-go `ComputeVerifierWithSalt`.
After ADD VERIFIER both passwords log in.
Move every client to the new password, then run DROP OLD VERIFIER; from then on only the new password logs in.
Connections logged in with the old password stay open.
SHOW USERS reports `verifiers = 2` while a user has two, and the audit log records each change of a verifier.

[User and grant reference index](../USER_STATEMENTS.md)
