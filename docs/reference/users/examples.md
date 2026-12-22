# Examples

The CLI computes a password verifier locally from your password file:

```sh docs-check-shell
printf 'example-private-password\n' > "$EXAMPLE_DIR/bot.password"
chunk-cli --uri "$CHUNKDB_URI" --new-password-file "$EXAMPLE_DIR/bot.password" "CREATE USER bot PASSWORD"
chunk-cli --uri "$CHUNKDB_URI" --new-password-file "$EXAMPLE_DIR/bot.password" "ALTER USER bot PASSWORD"
```

```output
OK
OK
```

`EXAMPLE_DIR` is a writable directory you choose.
Continue in the CLI shell:

```cql docs-check session=main
GRANT READ, WRITE ON world TO bot
REVOKE WRITE ON world FROM bot
ALTER USER bot MANAGES USERS
ALTER USER bot NO MANAGES USERS
ALTER USER bot LIMIT max_connections = 4, statements_per_sec = 200
SHOW USERS
DROP USER bot
```

```output
OK
OK
OK
OK
OK
1)
  name = admin
  manages_users = true
  requires_channel_binding = false
  verifiers = 1
  grants:
    * = ADMIN
  server_rights = []
2)
  name = bot
  manages_users = false
  requires_channel_binding = false
  verifiers = 1
  grants:
    world = READ
  server_rights = []
OK
```

[User and grant reference index](../USER_STATEMENTS.md)
