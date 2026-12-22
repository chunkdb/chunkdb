# Errors

| Error | When | What to do |
| --- | --- | --- |
| AUTH_FAILED | Login credentials are incorrect. | Check the password or use [Reset a forgotten password](../../PASSWORD_RESET.md). |
| INVALID_ARGUMENT | ADD VERIFIER supplies a third distinct verifier or changes the salt or iteration count. | Run DROP OLD VERIFIER first, or compute the verifier with the user's salt and iteration count. |
| INVALID_ARGUMENT | The name, prefix, verifier, rights, or final manager removal is invalid. | Correct the reported argument. |
| INVALID_ARGUMENT | The user already exists without IF NOT EXISTS, or is missing for ALTER, GRANT, REVOKE or DROP without IF EXISTS. | Check SHOW USERS. |
| INVALID_ARGUMENT | You change a user or a right on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| INVALID_ARGUMENT | You run a user or grant statement on a server with `--auth none`. | Connect to a server using SCRAM. |
| PERMISSION_DENIED | You lack MANAGES USERS or change another user's password without it. | Request access. |
| RATE_LIMITED reason=auth_ban | Repeated failures temporarily ban the source address. | Wait for the returned `retry_after_ms`. |
| RATE_LIMITED reason=max_connections | The user's connection limit is reached. | Close an existing connection or wait for capacity. |
| RATE_LIMITED reason=statements_per_sec | The user's statement window is full. | Wait `retry_after_ms` before retrying. |
| SYNTAX | MONITOR, BACKUP or REPLICATION is granted on a table or prefix rather than `*`. | Grant it ON *. |

[User and grant reference index](../USER_STATEMENTS.md)
