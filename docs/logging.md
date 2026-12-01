# Logging: user-facing vs developer-only (Scala / JVM)

Every log record carries an `audience` field (`"user"` or `"developer"`).
Python driver and Scala/JVM records end up in the same Elasticsearch data stream,
so Kibana shows everything, while `GET /jobs/{id}/logs` returns the `user` records
(and records without audience) by default.
See [#872](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/872).

Level and audience are independent: the level controls verbosity (debug logging has to be enabled explicitly),
the audience controls who gets the record.

## Default behavior

The JSON log layouts (`OpenEOJsonLogLayout.json`, `OpenEOBatchJobJsonLogLayout.json` in `openeo-logging`)
derive `audience` from the SLF4J marker only, independent of the level:

| Statement                                         | `audience` |
|---------------------------------------------------|------------|
| any level (`error` ... `trace`), no marker        | **`user`** (default) |
| any level with `JsonLayout.DEVELOPER`             | `developer` |
| any level with `JsonLayout.USER`                  | `user` (explicit, same as default) |

```scala
private val logger = LoggerFactory.getLogger(classOf[MyClass])

logger.warn(s"load_stac/load_collection: Band '$name' not found in collection $collectionId, available band names are: $...")   // user
logger.error("save_result: Failed to write sample for $name", e)                            // user
logger.debug(s"load_stac/load_collection: Reading ${files.size} files for $collectionId")                         // user (only recorded when debug is enabled)
```

## Developer-only messages

Mark technical statements with `JsonLayout.DEVELOPER` and keep the level that fits the message:
the audience is the preferred way to separate developer-only logs, the level only says
whether a record is always recorded or only when debug logging is explicitly enabled.

```scala
import org.openeo.logging.JsonLayout

logger.info(JsonLayout.DEVELOPER, s"merge_cubes: Merging cubes with partitioners: $left - $right")   // always recorded, developer only
logger.warn(JsonLayout.DEVELOPER, "MyProcess: Retry failed while doing X, will try again", e)                    // developer only (exception stays last)
logger.debug(JsonLayout.DEVELOPER, s"MyProcess: Cube partitioner index: ${partitioner.index} for process with arguments $X and $Y")     // only with debug enabled, developer only
```

## Guideline

Ask for each statement: *would a user understand it and could they act on it?*
If not, mark it with `JsonLayout.DEVELOPER`, and don't lower its level just to hide it from users.
Typical developer-only content: partitioners and layouts, retry/back-off noise, internal state, Spark internals.

Modules that use `JsonLayout` need a dependency on `openeo-logging`.

For ** all** log statements:

- Add the openEO process name if any.
- Add process graph node id if you have it.
- Add context that allows to related the log message to what is being processed, such as an asset url, collection id, process parameters like band names.
- Log arguments that are relevant to the context that triggered the message. 
## Spark executors

MDC context (`mdc.job_id`, `mdc.req_id`, `mdc.user_id`) is already propagated, so
markers work the same in code running on executors.
