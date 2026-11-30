# Writer ownership

The exclusive writer holds the operating system lock for the data directory and refreshes its heartbeat in `writer.meta`.
Writable access requires a filesystem whose operating system locks work across hosts. The exclusive lock conflicts with both exclusive and shared writers. Catalogs opened with the multiple-process option hold a shared lock and do not publish a heartbeat. The heartbeat provides diagnostics on filesystems with host-local locking.
Metadata naming another host refuses writer startup regardless of heartbeat age. A clean shutdown leaves the last record in place. To move the directory to another host, verify that the old writer has stopped before clearing `writer.meta`.
A new exclusive writer that acquires the OS lock may archive a local record whose process has exited before publishing its own. Windows checks process exit through a synchronization handle.
An error opening or reading writer metadata, including a record larger than 4096 bytes, refuses startup and preserves the record.
A watchdog reports a stale heartbeat at five seconds of age, including while a refresh is blocked. The writer keeps its operating system lock and continues serving requests.
