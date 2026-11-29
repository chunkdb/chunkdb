# Statement and reply deadlines

The statement timeout starts after the complete request is framed and includes queue wait.
`CANCELLED` and statement `TIMEOUT` carry `applied=false` and mean that the statement did not apply.
An operation admitted to its irreversible decision completes with its real result.
Transport timeouts remain independent and close the connection.
Large chunk, area and RETURNING replies retain their schema, projection and immutable state while bounded output continuations drain.
Output progress renews the reply deadline; a stalled writer closes the connection.
TLS replies are written in slices of up to 16 KiB, and each successful write renews the deadline while output remains.
