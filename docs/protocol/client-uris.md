# Client URIs

Client URIs use `chunk://user:password@host:4242/` or `chunks://user:password@host:4242/`; percent escapes encode reserved credential characters.
Enclose an IPv6 literal in brackets, as in `chunk://user:password@[::1]:4242/`. Explicit ports are decimal digits.
A URI path selects a client's default table; wire statements still name the table explicitly.
