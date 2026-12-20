# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Changes made in versions prior to this changelog were not tracked here. For those versions, please
refer to the [commit history](https://github.com/Remy2701/hive/commits/main) instead.

## [1.2.2] - 2026-12-20

### Fixed

- Messages taken out of a full queue could be silently dropped even though `hive.send` had
  returned `Ok`. The dispatcher now hands a queued message directly to a free worker (or starts a
  new one) when it takes it out of the queue, instead of re-scheduling it through its own mailbox
  where newer messages could overtake it.
- Queued messages could be re-queued behind newer messages, which broke the configured queue
  strategy (e.g. first in first out).
