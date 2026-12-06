# Troubleshooting

Start with `/readyz` and `/info` (on the `ops` listener). The logs hold the text of a failure. `/info` shows codes only.

| Symptom | Cause | Fix |
|---|---|---|
| The relay exits at start with `version 2 required` | The file lacks `version: 2` or is in an old format | Add `version: 2` and write the file as in [bootstrap file](bootstrap-config.md) |
| The relay exits and names a key and a line | The file has an unknown or invalid key | Fix the key. Run `semaphore-cli config validate bootstrap.yaml` |
| The relay exits and names a variable | A `fromEnv` or `fromFile` secret is not set | Set the variable or create the file |
| Every request gets `401` | Wrong key, or the flag set is not loaded yet | Check the `X-API-Key` header. Check `flagSets` in `/info` |
| A request without a key gets `401` | No flag set is public | Add a flag set with no `apiKeys`, see [public flag sets](public-flag-sets.md) |
| An ops path answers `404` | The relay has no `ops` listener | Add a listener with `role: ops` |
| `/readyz` stays at `waiting-for-flag-sets` | A source does not answer | Check the connection and its credentials. `/readyz` turns ready after `startTimeout` |
| `/readyz` says `degraded` | A source or a file has a problem | Read `config.flagSources` and `config.flagSets[].problems` in `/info` |
| A changed flag is not served | The file is invalid, so the last good version stays | Find it under `invalid` in `/info`, fix it, and wait one `pollInterval` |
| A flag file is not found in a flag set | The file does not exist, or the `key` or `prefix` is wrong | Write the flag file first. Check the path |
| A bootstrap change has no effect after `SIGHUP` | The setting needs a restart | Look at `pendingRestart` in `/info` and restart |
| `/info` says `admin-key-collision` | An admin key is also a flag set key | Give the admin key a different value |

## Check a flag file before you ship it

```shell
semaphore-cli lint flags.yaml --format=yaml
```

The relay can check a file too: `POST /admin/v1/flags/validate` on the `ops` listener, see [endpoints](endpoints.md).
