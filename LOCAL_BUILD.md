# Build the Processes API with its Prefect manager

Supply a wheel directory matching requirements.lock, the matching pygeoapi-prefect source and the 52North pygeoapi source at 2e04dc29b83447f87baa80a943fe79a8b20c184b. Run from the repository root with these directory variables set.

```sh
docker build --build-context dependency_cache="$WHEEL_DIR" --build-context prefect_source="$PREFECT_SOURCE" --build-context pygeoapi_source="$PYGEOAPI_SOURCE" -t processes-api .
```

## Execution context

The API records `PROCESS_DM_CONTEXT_MODE` when it creates an authenticated job. Changing the setting on the API affects new jobs. Workers use the mode recorded for each job.

- `exchange` (default) supports separate workers and personal schedules. Configure the Keycloak client for token exchange on behalf of the job owner, with the Data Management API as the audience (`KC_TARGET_CLIENT_ID`). The API and worker use the configured Keycloak client credentials and check the returned token's subject, expiry and permissions.
- `request` uses the caller's bearer while the authenticated request is active. The Data Management API must accept that token. Execution fails if the request context has expired or is unavailable.

`ALLOWED_ROLES` controls authenticated access. Only `SingleExport`, `MultipleExport` and `SpatialUnitExport` allow anonymous execution. An invalid or unauthorized bearer is rejected even for these exports. Prefect parameters and result manifests do not store bearer tokens.

## Prefect and results

Point the API and worker at the same Prefect server with `PREFECT_API_URL`. Run a process worker in `kommonitor-work-pool` for deployments. Install identical processor source files in both environments and share the results directory at the same `PROCESS_RESULTS_DIR` path. Restrict access to the Prefect API, state storage and result directories. Serve downloads through the Processes API so it can check the job manifest and current Data Management permissions for the records used.

Shapefile exports include a `.fields.json` mapping for shortened DBF field names. Empty GeoJSON feature collections retain property definitions in the `schema` member. Selecting value dates leaves geometry reads undated. A selection that exceeds 100,000 Prefect objects fails to avoid returning an incomplete count.

## Recover a private result

Keep the Data Management writer lock active and use its authenticated read-only recovery mode. Configure `PA_PRIVATE_RESULT_TARGETS` with the digest of the installed processor source bundle. From `/app` in the Processes API image, run `python -m processor.private_result_recovery` and supply one UTF-8 JSON object over a private stdin pipe. It takes three fields.

- `target` is the target returned by Data Management when preparing recovery.
- `actorAuthorization` is the current personal bearer authorization for that target.
- `input` contains `processId` and the process's `inputs`. Select the prepared indicator, its single spatial unit and exactly the prepared dates in `target_time` using `mode: DATES` and `includeDates`.

On success, pass the returned `body` and separate `producerAuthorization` to Data Management to finalize recovery. Keep the input and output in private pipes or memory. Data Management rechecks the result and source permissions before accepting it.
