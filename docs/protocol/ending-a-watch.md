# Ending a watch

DROP TABLE ends watches with NO_TABLE; a fenced or recovered table ends them with INTERNAL, and a new WATCH resumes; watches have no idle timeout.
SWAP TABLES and RENAME TO end watches with INTERNAL `watched table was swapped; watch it again` or `watched table was renamed; watch it again`; watch the table by its name from the saved position.
On Windows, SWAP TABLES requires the exclusive writer lock and returns `OK` when both names serve the swapped tables durably. An interrupted swap can return INTERNAL and fence both names until RECOVER TABLE or a writer restart.
Losing READ on the table ends an ordinary or slot watch with a best-effort `NO_TABLE reason=watch_access_lost`. The same reply ends a watch of another user's slot after loss of ADMIN on `*`. An open replication watch loses access with best-effort `PERMISSION_DENIED reason=watch_access_lost right=REPLICATION table=*`. A dropped user receives a best-effort `AUTH_REQUIRED reason=user_dropped`. See [users](../USERS.md#rights).
See [change feed](../CHANGE_FEED.md) for catch-up, resync, retention and consumer recovery.
