# Greenmask 0.3.2

Greenmask 0.3.2 was released on 2026-12-12. This is a bugfix release. It makes client-side encryption accept the keys that `age-keygen` now generates by default, fixes encrypted dumps that failed at random, keeps the `subset_conds`, `query` and `when` of a table that inherits transformers from another table, fixes the subset of tables that reference a partitioned table, rejects `apply_for_references` on a partition, and stops `latest` from panicking when no dump is complete.

## Changes

* fix: the encryption key now accepts the post-quantum hybrid age keys, `AGE-SECRET-KEY-PQ-1...`, that `age-keygen` generates by default since age 1.4. Before, such a key failed at startup with `invalid encryption key: not an age X25519 identity`. X25519 keys, `AGE-SECRET-KEY-1...`, work as before, and a whole key file as `age-keygen` writes it is accepted too. See [Client-side encryption](https://www.greenmask.io/docs/greenmask/configuration/#client-side-encryption) [#599](https://github.com/GreenmaskIO/greenmask/pull/599)
* fix: a `dump` with an encryption key failed now and then with `cannot encrypt into a plain dump`, leaving a dump that held only its `heartbeat`. With the `directory` storage about 1 dump in 10 failed. The dump is now created as encrypted from its first object, without guessing its mode from the listing of the dump directory [#600](https://github.com/GreenmaskIO/greenmask/pull/600)
* fix: `dump` checks that the dump ID is free before it writes anything, and fails with `dump already exists` if it is taken. Before, two dumps with the same ID overwrote each other silently [#600](https://github.com/GreenmaskIO/greenmask/pull/600)
* fix: a table that gets transformers from another table through `apply_for_references` or `apply_for_inherited` could lose its own `subset_conds`, `query` and `when` without a warning, so the dump held every row of the table, including the data the filter was there to leave out. It happened when the table was created before the one it inherits from, which is common in a database restored with `pg_restore`. The table's own config is now always applied last, so its own transformers also run after the inherited ones, as the docs say [#598](https://github.com/GreenmaskIO/greenmask/pull/598). Closes [#597](https://github.com/GreenmaskIO/greenmask/issues/597)
* fix: with subset, a table that references a partitioned table was dumped with 0 rows without a warning. PostgreSQL copies such a foreign key onto every partition, and the subset query joined the referencing table with the partitioned table and with each partition. The copies that point at a partition are now skipped, while keys declared on a partition itself still filter it [#605](https://github.com/GreenmaskIO/greenmask/pull/605). Dumping partitioned tables through their root with subset is tracked in [#604](https://github.com/GreenmaskIO/greenmask/issues/604)
* fix: `restore --restore-in-order` with `--jobs` above 1 hung on a dump in which a table references a partitioned table, waiting for the partitioned table, which has no data of its own. Restore now waits only for the tables it restores, so `--table` and `--schema` restores no longer hang either [#605](https://github.com/GreenmaskIO/greenmask/pull/605)
* fix: a transformer with `apply_for_references` on a partition now fails validation with `apply_for_references is not supported on a partition`. A foreign key to a partitioned table references the table, not its partitions, so such a transformer changed either every referencing row or none, and the dump held references to rows that do not exist. Set the transformer on the partitioned table with `apply_for_inherited` instead [#605](https://github.com/GreenmaskIO/greenmask/pull/605)
* fix: `restore latest` and `show-dump latest` no longer panic with `index out of range` when no dump in the storage has `metadata.json`, for example after a failed dump, and `show-dump latest` no longer panics on an empty storage. Both now fail with `no dumps available in storage` [#602](https://github.com/GreenmaskIO/greenmask/pull/602)
* docs: [RandomEmail](https://www.greenmask.io/docs/greenmask/built_in_transformers/standard_transformers/random_email/) shows the right syntax for a column reference in a template, `{{ column_name }}` [#596](https://github.com/GreenmaskIO/greenmask/pull/596)
* chore: [greenmaskio/storages](https://github.com/greenmaskio/storages) is updated to v0.6.0 [#599](https://github.com/GreenmaskIO/greenmask/pull/599)

## Upgrade notes

The dump format and the storage layout have not changed. Dumps made by 0.3.0 and 0.3.1 are read by 0.3.2, and the other way round, as long as the dump is not encrypted to a hybrid key.

* **Hybrid keys.** A dump encrypted to a post-quantum hybrid key can be read only by 0.3.2 and later. A hybrid key adds about 1.6 KiB to every encrypted object, against about 200 bytes for an X25519 key.
* **Key errors.** A key that is not one age secret key now fails with `invalid encryption key: need one age secret key`. Scripts that match the old message need a change.
* **Dump IDs.** A `dump` into an ID that already exists in the storage now fails instead of overwriting it.
* **Tables that reference a partitioned table.** A subset dump made by an earlier version holds such tables with 0 rows. 0.3.2 restores it without hanging, but the tables stay empty: dump them again.
* **`apply_for_references` on a partition.** A config with such a transformer now fails validation. Move the transformer to the partitioned table and set `apply_for_inherited`, then dump again: earlier dumps made with such a config hold broken references.
* **Subset of inheriting tables.** A table that inherits transformers and lost its own `subset_conds`, `query` or `when` in an earlier version now gets them, so its dump has fewer rows. Dump it again to drop the rows that leaked into earlier dumps.

#### Full Changelog: [v0.3.1...v0.3.2](https://github.com/GreenmaskIO/greenmask/compare/v0.3.1...v0.3.2)

## Links

Feel free to reach out to us if you have any questions or need assistance:

* [Discord](https://discord.gg/tAJegUKSTB)
* [Email](mailto:support@greenmask.io)
* [Twitter](https://twitter.com/GreenmaskIO)
* [Telegram [RU]](https://t.me/greenmask_ru)
* [DockerHub](https://hub.docker.com/r/greenmask/greenmask)
