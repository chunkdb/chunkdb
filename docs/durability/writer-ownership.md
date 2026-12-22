# Writer ownership

One writer opens a data directory at a time. It holds an operating system lock on the directory and refreshes its heartbeat in `.chunkdb.lock/writer.meta`. A second writer refuses to start while the lock is held. Keep the directory on a local filesystem, or on one whose operating system locks work across hosts.

Metadata that names another host refuses writer startup whatever the heartbeat's age. A clean shutdown leaves the last record in place. To move the directory to another host, verify that the old writer has stopped before you clear `writer.meta`.

After a crash on the same host, a new writer takes the lock and replaces the old record. A record that cannot be read, or that is larger than 4096 bytes, refuses startup and stays in place.

The writer logs an error when its heartbeat is five seconds old, also while a refresh is blocked. It keeps its lock and continues serving requests.
