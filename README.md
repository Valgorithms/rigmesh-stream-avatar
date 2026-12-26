# rigmesh-stream-avatar

Opt-in loopback-only (`127.0.0.1`) `RM01` Stream Avatar control bridge with deep privacy/secret/media scrubbing and DiscordPHP `CommandRouter` integration extracted from `rigmesh` (PHP 8.6).

## Components

- **`LoopbackRm01ClientInterface`**: Loopback `RM01` client contract (`host`, `port`, `timeout`, `run`, `close`).
- **`LoopbackRm01Client`**: Persistent keep-alive loopback TCP `RM01` client with serialized queue and one-shot reconnect.
- **`StreamAvatarBridge`**: Policy-guarded bridge (`avatar.status`, `avatar.diagnose`, `avatar.chip`, `avatar.move`, `avatar.preset`, `avatar.stop`); emergency stop is never blocked by soft move restrictions.

## Verification

```bash
composer install --no-interaction
composer test
```

## License

MIT — see [LICENSE](LICENSE).
