# Errors

| Error | When | What to do |
| --- | --- | --- |
| AUTH_FAILED | The user name or password is wrong, or the user requires channel binding and the login is not bound. | Check the password, use `chunks://`, or [reset a forgotten password](../../PASSWORD_RESET.md). |
| AUTH_FAILED reason=channel_binding | The login is bound to another TLS connection than the one the server sees. | Connect without anything that ends TLS in between, or turn channel binding off in the client. |
| AUTH_FAILED reason=stale_login | The user's verifiers or channel binding requirement changed, or the user was dropped, while the login ran. | Start again from HELLO. |
| AUTH_FAILED reason=no_group_users | The server looks for its replication group or still copies the first directory of it, so it does not know the users of the group. It says this for every name and password. | Use another member. Your password can be right. |
| AUTH_REQUIRED | The login names no user. | Name the user in the URI and give the client its password. |
| AUTH_REQUIRED reason=channel_binding | The server runs with `--auth-channel-binding require` and the login is not bound. | Use `chunks://` and a client that supports channel binding. |
| AUTH_REQUIRED reason=user_dropped | Your user was dropped. The connection closes. | Log in as an existing user. |
| BUSY reason=user_admission_memory | The server cannot allocate the user's statement history. The statement did not run. | Try again later. |
| INVALID_ARGUMENT | ADD VERIFIER supplies a third distinct verifier or changes the salt or iteration count. | Run DROP OLD VERIFIER first, or compute the verifier with the user's salt and iteration count. |
| INVALID_ARGUMENT | The name, prefix, verifier, rights, or final manager removal is invalid. | Correct the reported argument. |
| INVALID_ARGUMENT | The user already exists without IF NOT EXISTS, or is missing for ALTER, GRANT, REVOKE or DROP without IF EXISTS. | Check SHOW USERS. |
| INVALID_ARGUMENT | You change a user or a right on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| INVALID_ARGUMENT | You run a user or grant statement on a server with `--auth none`. | Connect to a server using SCRAM. |
| OUTCOME_UNKNOWN stage=users_record | The change is visible, but its durability is not confirmed. | Run the statement again. |
| PERMISSION_DENIED | You lack MANAGES USERS. Only your own password needs no right. | Request access. |
| RATE_LIMITED reason=auth_ban | Repeated failures temporarily ban the source address. | Wait for the returned `retry_after_ms`. |
| RATE_LIMITED reason=max_connections | The user's connection limit is reached. | Close an existing connection or wait for capacity. |
| RATE_LIMITED reason=statements_per_sec | The user's statement window is full. | Wait `retry_after_ms` before retrying. |
| SYNTAX | MONITOR, BACKUP or REPLICATION is granted on a table or prefix rather than `*`. | Grant it ON *. |
| SYNTAX | A LIMIT names an unknown setting or repeats one, or `statements_per_sec` is above 65536. | Correct the setting. |

[User and grant reference index](../USER_STATEMENTS.md)
