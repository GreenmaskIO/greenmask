# Greenmask 0.3.1

Greenmask 0.3.1 was released on 2026-12-07. This is a bugfix release. It fixes the restore of subset dumps in which a table that is part of a reference cycle has a generated column, and updates Go dependencies.

## Changes

* fix: a subset dump of a table that is part of a reference cycle, for example one that references itself, wrote its generated columns too, so the restore of that table failed with `extra data after last expected column`. The cycle query now selects the same columns as the other subset queries, as [#472](https://github.com/GreenmaskIO/greenmask/pull/472) did for tables outside a cycle. Which rows are dumped is unchanged [#593](https://github.com/GreenmaskIO/greenmask/pull/593)
* chore: update Go dependencies, including [greenmaskio/storages](https://github.com/greenmaskio/storages) v0.5.2, `aws-sdk-go-v2` 1.49.0, `filippo.io/age` 1.4.0 and `golang.org/x/crypto` 0.60.0 [ab89643](https://github.com/GreenmaskIO/greenmask/commit/ab89643414739cd75ff451789487f32c85a19605)

## Upgrade notes

The dump format has not changed. A subset dump made by an earlier version that hit this bug still fails to restore: make it again with 0.3.1.

#### Full Changelog: [v0.3.0...v0.3.1](https://github.com/GreenmaskIO/greenmask/compare/v0.3.0...v0.3.1)

## Links

Feel free to reach out to us if you have any questions or need assistance:

* [Discord](https://discord.gg/tAJegUKSTB)
* [Email](mailto:support@greenmask.io)
* [Twitter](https://twitter.com/GreenmaskIO)
* [Telegram [RU]](https://t.me/greenmask_ru)
* [DockerHub](https://hub.docker.com/r/greenmask/greenmask)
