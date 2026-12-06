# Known issues

Host Maven was absent from PATH. Setup uses a pinned project-local Maven distribution. The Docker engine was initially stopped. On a cold start wait for docker info to succeed. Disk space is tighter than RAM for a full stack; check available space before pulling optional profiles. Gate production TLS, replicated storage and credential management before any deployment outside localhost.
