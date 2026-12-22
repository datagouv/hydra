# Changelog

## 2.14.8 (2026-12-22)

- ci: remove pypi publish ([#535](https://github.com/datagouv/hydra/pull/535))
- docs: rename api-tabular to tabular-api in comments ([#533](https://github.com/datagouv/hydra/pull/533))
- feat(db): add transaction for csv-to-db ([#456](https://github.com/datagouv/hydra/pull/456))
- fix: merge nested tables of local config with defaults ([#532](https://github.com/datagouv/hydra/pull/532))


## 2.14.7 (2026-12-16)

- chore: upgrade CSV detective to 0.13.1 ([#531](https://github.com/datagouv/hydra/pull/531))
- feat: analyse the single tabular file held in a zip archive ([#469](https://github.com/datagouv/hydra/pull/469))
- fix: read Excel files like csv-detective does, with computed formula values and integers as int ([#528](https://github.com/datagouv/hydra/pull/528))
- fix: speed up in_progress count in /api/status/crawler ([#529](https://github.com/datagouv/hydra/pull/529))


## 2.14.6 (2026-12-11)

- clean: remove entry in .gitignore ([#526](https://github.com/datagouv/hydra/pull/526))
- docs: fix renamed repo ([#524](https://github.com/datagouv/hydra/pull/524))
- fix: change load_catalog logic order ([#527](https://github.com/datagouv/hydra/pull/527))
- fix(ogc): raise only ParseException on download failure
- remove more context from raise exception


## 2.14.5 (2026-12-02)

- feat: analyse the parquet files of producers with csv-detective and export them again, like a CSV ([#517](https://github.com/datagouv/hydra/pull/517))
- feat(ogc): raise limits and parse layer(s) param ([#516](https://github.com/datagouv/hydra/pull/516))
- fix: detect a forced analysis from scratch, instead of validating the file against the previous one ([#520](https://github.com/datagouv/hydra/pull/520))
- fix: find the previous inspection of a table whose reserved column names are renamed, instead of failing every analysis after the first one ([#518](https://github.com/datagouv/hydra/pull/518))
- fix: keep the time of datetime columns in the parquet export, instead of truncating them to the day with date64 ([#512](https://github.com/datagouv/hydra/pull/512))
- perf: cast dates with the format inferred by csv-detective ([#470](https://github.com/datagouv/hydra/pull/470))


## 2.14.4 (2026-11-23)

- feat: add EXCEPTION_TIMEOUT_MULTIPLIER to the config instead of hardcoded 5 ([#511](https://github.com/datagouv/hydra/pull/511))
- fix: export the parquet rows in __id order, which readers number them by ([#513](https://github.com/datagouv/hydra/pull/513))
- refactor: dedicated SQL table for resource job statuses ([#474](https://github.com/datagouv/hydra/pull/474))


## 2.14.3 (2026-11-18)

- chore(deps): upgrade dependencies ([#508](https://github.com/datagouv/hydra/pull/508))
- feat: declare table indexes in resources_indexes, independently of resources exceptions ([#502](https://github.com/datagouv/hydra/pull/502))
- feat(ogc): trigger analysis independently of change detection ([#499](https://github.com/datagouv/hydra/pull/499))
- fix: remove non-existing type ([#509](https://github.com/datagouv/hydra/pull/509))


## 2.14.2 (2026-11-12)

- chore: upgrade aioresponse ([#505](https://github.com/datagouv/hydra/pull/505))
- chore: use aiohttp 3.14 and remove aioresponses ([#507](https://github.com/datagouv/hydra/pull/507))
- clean: remove resource cors stats endpoint ([#501](https://github.com/datagouv/hydra/pull/501))
- feat: expose max allowed size for each format ([#494](https://github.com/datagouv/hydra/pull/494))
- feat: normalize UTC date format ([#495](https://github.com/datagouv/hydra/pull/495))
- fix: apply exception timeout to analyse_resource jobs ([#504](https://github.com/datagouv/hydra/pull/504))
- fix: notify udata after an export even when the check is no longer the last one ([#496](https://github.com/datagouv/hydra/pull/496))
- refactor: change var name ([#500](https://github.com/datagouv/hydra/pull/500))


## 2.14.1 (2026-10-27)

- fix: stream unzip ([#497](https://github.com/datagouv/hydra/pull/497))


## 2.14.0 (2026-10-21)

- chore: escape quote identifiers in SQL queries and expose only safe errors in analysis:parsing:error ([#485](https://github.com/datagouv/hydra/pull/485))
- chore(deps): upgrade dependencies to latest versions ([#490](https://github.com/datagouv/hydra/pull/490))
- ci: publish to PyPI without triggering a deploy ([#486](https://github.com/datagouv/hydra/pull/486))
- feat: embed csv-detective inspection and ingestion date in exported parquet metadata ([#489](https://github.com/datagouv/hydra/pull/489))
- feat: remove MIN_LINES_FOR_PARQUET to export parquet for every resource ([#487](https://github.com/datagouv/hydra/pull/487))
- feat: use csv-detective 0.13.0 ([#491](https://github.com/datagouv/hydra/pull/491))
- fix: dont send error to sentry when file too big ([#483](https://github.com/datagouv/hydra/pull/483))
- fix: fix error message ([#480](https://github.com/datagouv/hydra/pull/480))
- fix: parse resources whose URL has no table yet and compare checks with their own predecessor ([#488](https://github.com/datagouv/hydra/pull/488))
- fix(api): index validation errors on resource exception update ([#473](https://github.com/datagouv/hydra/pull/473))
- refactor: replace Marshmallow with Pydantic ([#465](https://github.com/datagouv/hydra/pull/465))
- test: add crawl helpers unit tests ([#462](https://github.com/datagouv/hydra/pull/462))
- tests: remove useless test ([#493](https://github.com/datagouv/hydra/pull/493))


## 2.13.5 (2026-09-07)

- fix: fix gz octet stream detection ([#479](https://github.com/datagouv/hydra/pull/479))


## 2.13.4 (2026-09-04)

- fix: circular import ([#478](https://github.com/datagouv/hydra/pull/478))


## 2.13.3 (2026-09-04)

- feat: upgrade csv-detective 0.12.1 ([#477](https://github.com/datagouv/hydra/pull/477))


## 2.13.2 (2026-09-04)

- chore: add logs to trace check-notify gap on resource update ([#466](https://github.com/datagouv/hydra/pull/466))
- chore: better corrupted gzip resilience ([#467](https://github.com/datagouv/hydra/pull/467))
- chore: update .gitignore
- docs: add comment about [#466](https://github.com/datagouv/hydra/pull/466)
- feat: perf benchmarks ([#464](https://github.com/datagouv/hydra/pull/464))
- fix: add dummy migration of resources_exceptions ([#457](https://github.com/datagouv/hydra/pull/457))
- fix(crawl): fallback to GET when HEAD times out ([#461](https://github.com/datagouv/hydra/pull/461))
- fix(gz): remove Csvgz dataformat, create Gz dataformat which routes to right format after decompression ([#476](https://github.com/datagouv/hydra/pull/476))


## 2.13.1 (2026-07-08)

- chore(CI): use recommended UV_PUBLISH_TOKEN ([#451](https://github.com/datagouv/hydra/pull/451))
- feat: align check resource CLI with API ([#459](https://github.com/datagouv/hydra/pull/459))
- feat: upgrade csv-detective to 0.12.0 ([#463](https://github.com/datagouv/hydra/pull/463))
- fix: check head request fallback ([#460](https://github.com/datagouv/hydra/pull/460))
- refactor: DB utils split ([#452](https://github.com/datagouv/hydra/pull/452))
- Revert "refactor: DB utils split ([#452](https://github.com/datagouv/hydra/pull/452))"


## 2.13.0 (2026-06-17)

- Don't try to delete a file from a table ([#447](https://github.com/datagouv/hydra/pull/447))
- Ensure we pass dicts to enqueue ([#446](https://github.com/datagouv/hydra/pull/446))
- fix: enqueue Ogc subclass analysis ([#444](https://github.com/datagouv/hydra/pull/444))
- fix: fix linting check in CI and remove unused imports ([#445](https://github.com/datagouv/hydra/pull/445))
- Remove remainders targets `storage_path` ([#450](https://github.com/datagouv/hydra/pull/450))
- test: add file.py unit tests ([#449](https://github.com/datagouv/hydra/pull/449))
- Un-revert data formats and fix file routing ([#443](https://github.com/datagouv/hydra/pull/443))
- Use the correct kwarg in Geojson + PMTiles export ([#448](https://github.com/datagouv/hydra/pull/448))


## 2.12.3 (2026-06-15)

- Revert "Introduce data formats ([#430](https://github.com/datagouv/hydra/pull/430))"


## 2.12.2 (2026-06-15)

- fix(cli): make fd var bound (initialize to None) ([#441](https://github.com/datagouv/hydra/pull/441))
- Introduce data formats ([#430](https://github.com/datagouv/hydra/pull/430))


## 2.12.1 (2026-06-12)

- chore: remove ogc layers in payload ([#440](https://github.com/datagouv/hydra/pull/440))
- docs: refresh README for current API, CLI, and worker behavior ([#439](https://github.com/datagouv/hydra/pull/439))
- fix(cli): silence botocore logs when using --quiet ([#436](https://github.com/datagouv/hydra/pull/436))
- fix(deps): constrain urllib3 for GHSA-mf9v-mfxr-j63j ([#420](https://github.com/datagouv/hydra/pull/420))
- refactor: refactor cli ([#437](https://github.com/datagouv/hydra/pull/437))
- test: add tests to improve test coverage ([#434](https://github.com/datagouv/hydra/pull/434))
- test: refactor tests ([#435](https://github.com/datagouv/hydra/pull/435))


## 2.12 (2026-06-02)

- feat(status): include python version in health endpoint ([#433](https://github.com/datagouv/hydra/pull/433))
- perf: use Python 3.14 ([#378](https://github.com/datagouv/hydra/pull/378))


## 2.11.1 (2026-06-02)

- Add `header` field to parquet analysis ([#431](https://github.com/datagouv/hydra/pull/431))
- fix(cli): apply --quiet to all loggers globally ([#432](https://github.com/datagouv/hydra/pull/432))


## 2.11.0 (2026-05-27)

- feat(csv): parquet and GeoJSON exports on dedicated RQ queues ([#425](https://github.com/datagouv/hydra/pull/425))


## 2.10.3 (2026-05-26)

- Fix S3 uploads ([#428](https://github.com/datagouv/hydra/pull/428))
- One bucket per env, prefixes made from file extentions ([#429](https://github.com/datagouv/hydra/pull/429))


## 2.10.2 (2026-05-26)

- docs: fix minor enqueue docstring error
- feat(s3): S3 Object Storage via boto3 ([#415](https://github.com/datagouv/hydra/pull/415))


## 2.10.1 (2026-05-19)

- feat: db only parquet export ([#424](https://github.com/datagouv/hydra/pull/424))
- fix(conversion): drop stale CSV_TO_GEOJSON guard in standalone helper
- test: align test layout with conversion package ([#427](https://github.com/datagouv/hydra/pull/427))


## 2.10.0 (2026-05-15)

- chore(csv): remove redundant __all__ from csv analysis ([#426](https://github.com/datagouv/hydra/pull/426))
- feat(analysis): GeoJSON export from DB only in CSV pipeline ([#423](https://github.com/datagouv/hydra/pull/423))
- refactor(conversion): separate conversion methods into dedicated files in `/conversion` ([#422](https://github.com/datagouv/hydra/pull/422))


## 2.9.0 (2026-05-06)

- feat: generate GeoJSON from PostgreSQL instead of re-reading CSV ([#404](https://github.com/datagouv/hydra/pull/404))


## 2.8.1 (2026-05-05)

- clean: remove ununsed import
- fix: use basename as param in jobs  ([#416](https://github.com/datagouv/hydra/pull/416))
- refactor: separate stats endpoints into two, rename keys for more clarity ([#387](https://github.com/datagouv/hydra/pull/387))


## 2.8.0 (2026-04-14)

-  feat: generate parquet from PostgreSQL table instead of re-reading CSV  ([#402](https://github.com/datagouv/hydra/pull/402))
- Bump csv-detective to 0.11.2 ([#407](https://github.com/datagouv/hydra/pull/407))
- chore: use TEMPORARY_DOWNLOAD_FOLDER config and clean up tmp files in extract_gzip ([#400](https://github.com/datagouv/hydra/pull/400))
- chore(ogc): silence log warning ([#399](https://github.com/datagouv/hydra/pull/399))
- clean: add integrated type checking ([#391](https://github.com/datagouv/hydra/pull/391))
- feat: add detailed timer marks for geojson and pmtiles conversion steps ([#403](https://github.com/datagouv/hydra/pull/403))
- feat(ogc): add support for WMS analysis ([#401](https://github.com/datagouv/hydra/pull/401))
- Fix publish step in CI on release ([#398](https://github.com/datagouv/hydra/pull/398))
- Fix tables_index insertion if `nan` or `inf` in profile ([#397](https://github.com/datagouv/hydra/pull/397))
- Fix URL in checks ([#406](https://github.com/datagouv/hydra/pull/406))
- fix: handle FileNotFoundError when temporary file is missing in analysis workers ([#395](https://github.com/datagouv/hydra/pull/395))
- fix: use a default max size for unknown format ([#414](https://github.com/datagouv/hydra/pull/414))
- Upgrade `csv-detective` to 0.11.0 ([#396](https://github.com/datagouv/hydra/pull/396))


## 2.7.0 (2026-03-12)

- Only cast strings from loaded file ([#390](https://github.com/datagouv/hydra/pull/390))
- feat: add uptime_since to /api/health/ ([#394](https://github.com/datagouv/hydra/pull/394))
- feat: parse wfs for meta and layers infos ([#385](https://github.com/datagouv/hydra/pull/385))


## 2.6.1 (2026-02-09)

- Upgrade `csv-detective` ([#384](https://github.com/datagouv/hydra/pull/384))
- Upgrade `csv-detective` ([#388](https://github.com/datagouv/hydra/pull/388))
- Upgrade `csv-detective` to 0.10.4 ([#389](https://github.com/datagouv/hydra/pull/389))
- Upgrade `csv-detective` to v0.10.3 ([#380](https://github.com/datagouv/hydra/pull/380))
- chore: use nest-asyncio2 ([#379](https://github.com/datagouv/hydra/pull/379))
- ci: use latest debian version for docker containers in CI ([#351](https://github.com/datagouv/hydra/pull/351))
- clean: remove useless import
- docs: refactor deprecated comment and remove TODO ([#383](https://github.com/datagouv/hydra/pull/383))
- feat: add `/resources/stats` route and endpoint with CORS stats ([#381](https://github.com/datagouv/hydra/pull/381))
- fix: fix typo in comment


## 2.6.0 (2026-01-30)

- feat: CORS probe ([#359](https://github.com/datagouv/hydra/pull/359))


## 2.5.0 (2026-01-20)

- Adapt to the new `csv-detective` output ([#369](https://github.com/datagouv/hydra/pull/369))
- Better pick latitude/longitude columns when there are multiple options ([#376](https://github.com/datagouv/hydra/pull/376))
- chore: move pyproject optional-dependencies to dependency-groups ([#368](https://github.com/datagouv/hydra/pull/368))
- Fix stable resource URL syntax ([#375](https://github.com/datagouv/hydra/pull/375))
- fix: unlink pmtiles once only ([#373](https://github.com/datagouv/hydra/pull/373))
- Move file cleanup condition to the config ([#374](https://github.com/datagouv/hydra/pull/374))
- refactor: refactor docker-compose files to use profiles ([#370](https://github.com/datagouv/hydra/pull/370))
- Upgrade `csv-detective` ([#377](https://github.com/datagouv/hydra/pull/377))


## 2.4.5 (2026-01-12)

- chore(rq): set failure ttl to 10 days ([#372](https://github.com/datagouv/hydra/pull/372))
- chore: clean remaining pmtiles files ([#371](https://github.com/datagouv/hydra/pull/371))
- fix: fix tag_version.sh to work with MacOS ([#367](https://github.com/datagouv/hydra/pull/367))


## 2.4.4 (2025-11-27)

- Add binary type support ([#364](https://github.com/datagouv/hydra/pull/364))
- Bring `tables_index` update closer to db insertion ([#366](https://github.com/datagouv/hydra/pull/366))
- Change how we spot tables to delete ([#358](https://github.com/datagouv/hydra/pull/358))
- Handle empty geometry cells ([#365](https://github.com/datagouv/hydra/pull/365))
- Revert "feat: better logs for CLI commands run by crons ([#354](https://github.com/datagouv/hydra/pull/354))" ([#355](https://github.com/datagouv/hydra/pull/355))
- chore: remove parallel tests executors and add minimum test coverage of 80% ([#356](https://github.com/datagouv/hydra/pull/356))
- docs: fix README
- docs: fix README ([#352](https://github.com/datagouv/hydra/pull/352))
- feat: add parsing_table index on checks ([#357](https://github.com/datagouv/hydra/pull/357))
- feat: add resource_id index on tables_index ([#353](https://github.com/datagouv/hydra/pull/353))
- feat: add total resources and deleted resources in crawler status health check ([#362](https://github.com/datagouv/hydra/pull/362))
- feat: better logs for CLI commands run by crons ([#354](https://github.com/datagouv/hydra/pull/354))
- feat: optimize cleanup of stuck status resources ([#363](https://github.com/datagouv/hydra/pull/363))
- fix: resolve async/await compatibility issues with Typer CLI ([#361](https://github.com/datagouv/hydra/pull/361))
- refactor: replace Minicli dependency with Typer ([#233](https://github.com/datagouv/hydra/pull/233))


## 2.4.3 (2025-10-21)

- fix: fix entrypoint ([#350](https://github.com/datagouv/hydra/pull/350))


## 2.4.2 (2025-10-20)

- build: add tag_version.sh script ([#342](https://github.com/datagouv/hydra/pull/342))
- build: use uv instead of Poetry for lock file and in CI ([#241](https://github.com/datagouv/hydra/pull/241))
- chore: bump version to 2.4.2
- docs: fix changelog
- docs: fix error in changelog
- docs: remove "current" section in changelog to prepare it for automatic update of changelog
- docs: update changelog for merged PR [#328](https://github.com/datagouv/hydra/pull/328)
- Enable to analyse and insert parquet files ([#343](https://github.com/datagouv/hydra/pull/343))
- feat: add performance tests and CLI tools for geographical file conversion benchmarking ([#319](https://github.com/datagouv/hydra/pull/319))
- feat: allow to crawl non-data.gouv URLs ([#312](https://github.com/datagouv/hydra/pull/312))
- feat: benchmarks CI workflow ([#339](https://github.com/datagouv/hydra/pull/339))
- feat: dynamic version in user agent ([#328](https://github.com/datagouv/hydra/pull/328))
- feat: flag deleted resources in CSV DB instead of deleting them ([#340](https://github.com/datagouv/hydra/pull/340))
- feat: store dataset_id in CSV tables_index ([#341](https://github.com/datagouv/hydra/pull/341))
- Fix after parquet ([#346](https://github.com/datagouv/hydra/pull/346))
- fix: fix docker image
- fix: fix release in CI ([#349](https://github.com/datagouv/hydra/pull/349))
- fix: fix user agent string ([#337](https://github.com/datagouv/hydra/pull/337))
- Revert "chore: bump version to 2.4.2"
- Update to version 2.4.2.dev for next development cycle


## 2.4.1 (2025-09-03)

- Only delete the table if the insertion was not successful [#332](https://github.com/datagouv/hydra/pull/332)
- Handle cases of empty table in db when getting the previous analysis [#333](https://github.com/datagouv/hydra/pull/333)
- Better discriminate long column names [#334](https://github.com/datagouv/hydra/pull/334)

## 2.4.0 (2025-09-02)

- Simplify CI configuration [#290](https://github.com/datagouv/hydra/pull/290)
- Remove unused dependencies [#292](https://github.com/datagouv/hydra/pull/292)
- Fill in check throughout the process to send previous steps infos in case of late crash [#293](https://github.com/datagouv/hydra/pull/293)
- Fix purge csv tables CLI by using the csv db connection [#294](https://github.com/datagouv/hydra/pull/294)
- Better gz files extraction function name [#295](https://github.com/datagouv/hydra/pull/295)
- Add more detailed statuses [#298](https://github.com/datagouv/hydra/pull/298)
- Handle cases of too long columns labels for postgres [#299](https://github.com/datagouv/hydra/pull/299)
- Fix rare issue in `/status/crawler/` endpoint [#301](https://github.com/datagouv/hydra/pull/301) [#302](https://github.com/datagouv/hydra/pull/302)
- Fix typos, deprecated examples and add emojis in README [#304](https://github.com/datagouv/hydra/pull/304)
- Upgrade dependencies and fix pytest-asyncio deprecated code [#305](https://github.com/datagouv/hydra/pull/305)
- Handle new cases of geo columns from csv-detective [#303](https://github.com/datagouv/hydra/pull/303)
- Fix custom Sentry error by capturing original exception stack trace and add test [#308](https://github.com/datagouv/hydra/pull/308)
- Optimize queue priorities for resource processing [#311](https://github.com/datagouv/hydra/pull/311)
- Add `resource_id` info in timer logs and add timer for analysing resource [#313](https://github.com/datagouv/hydra/pull/313)
- Add check id in udata extras to facilitate debug [#307](https://github.com/datagouv/hydra/pull/307)
- Split `csv_to geojson_and_pmtiles` function into a new intermediary function `csv_to_geojson` for better unit testing/benchmarking [#317](https://github.com/datagouv/hydra/pull/317)
- Add download resource CLI command [#320](https://github.com/datagouv/hydra/pull/320)
- Fix custom exception `ExceptionWithSentryDetails` to include Python stack trace [#315](https://github.com/datagouv/hydra/pull/315)
- Fix deprecated Sentry method [#323](https://github.com/datagouv/hydra/pull/323)
- Upgrade csv-detective [#322](https://github.com/datagouv/hydra/pull/322) [#324](https://github.com/datagouv/hydra/pull/324) [#327](https://github.com/datagouv/hydra/pull/327)
- Stream geojson conversion to prevent RAM consumption [#326](https://github.com/datagouv/hydra/pull/326)
- Gracefully crash if any of the column names is too long for Postgres [#329](https://github.com/datagouv/hydra/pull/329)
- Return updated check in `handle_resource_exception` to send the right payload to udata [#330](https://github.com/datagouv/hydra/pull/330)

## 2.3.0 (2025-07-15)

- Delete tmp files if error in download [#277](https://github.com/datagouv/hydra/pull/277)
- Add parsing_table in extra analysis payload [#279](https://github.com/datagouv/hydra/pull/279)
- Add a column in catalog that indicates when the status was last changed and delete the status-specific endpoint [#276](https://github.com/datagouv/hydra/pull/276)
- Remove F401 (unused import) ignore rule and clean up __init__.py files with explicit __all__ declarations [#281](https://github.com/datagouv/hydra/pull/281)
- Update PostgreSQL version in CI to match Docker Compose (15.13) [#282](https://github.com/datagouv/hydra/pull/282)
- Add a CI job to create a release on Sentry [#246](https://github.com/datagouv/hydra/pull/246)
- Use pre-cast dataframe from csv-detective instead of re-reading the file [#236](https://github.com/datagouv/hydra/pull/236)
- Enable csv to GeoJSON and PMTiles converion if relevant [#278](https://github.com/datagouv/hydra/pull/278) [#285](https://github.com/datagouv/hydra/pull/285) [#291](https://github.com/datagouv/hydra/pull/291)
- Add conversions state to health endpoint [#284](https://github.com/datagouv/hydra/pull/284)
- Better logs in Sentry [#287](https://github.com/datagouv/hydra/pull/287) [#289](https://github.com/datagouv/hydra/pull/289)
- Consistent return types for CRUD methods [#288](https://github.com/datagouv/hydra/pull/288)

## 2.2.1 (2025-06-11)

- ⚠️ resources_exceptions migration from main to csv db. Code is updated accordingly [#264](https://github.com/datagouv/hydra/pull/264)
   - Migration should be made manually. See migrations instructions in the migrations files.
- Fix some CLI functions to improve local debug [#269](https://github.com/datagouv/hydra/pull/269)
- Upgrade csv-detective and use previous analysis to validate if available [#266](https://github.com/datagouv/hydra/pull/266)
- Fix and add new purge tables CLI utils [#271](https://github.com/datagouv/hydra/pull/271) [#272](https://github.com/datagouv/hydra/pull/272) [#273](https://github.com/datagouv/hydra/pull/273)
- Increase timeout for exception resources [#274](https://github.com/datagouv/hydra/pull/274)
- Fix logs when creating indexes [#275](https://github.com/datagouv/hydra/pull/275)
- Fix datetime insertion in db [#280](https://github.com/datagouv/hydra/pull/280)

## 2.2.0 (2025-05-16)

- Better prioritizing [#255](https://github.com/datagouv/hydra/pull/255)
- Reset same category udata extra fields on sending [#256](https://github.com/datagouv/hydra/pull/256)
- Make sure detected_last_modified_at is set even if HAS_NOT_CHANGED [#257](https://github.com/datagouv/hydra/pull/257)
- Fill in new check even if no update [#258](https://github.com/datagouv/hydra/pull/258)
- Better change detections and add related tests [#259](https://github.com/datagouv/hydra/pull/259)
- Enable GeoJSON to PMTiles conversion [#260](https://github.com/datagouv/hydra/pull/260) [#267](https://github.com/datagouv/hydra/pull/267)
- Parquet files are named after resource ids [#262](https://github.com/datagouv/hydra/pull/262)
- Upgrade csv-detective [#263](https://github.com/datagouv/hydra/pull/263)
- Fix call to a sync function after demo crash test [#265](https://github.com/datagouv/hydra/pull/265)

## 2.1.2 (2025-03-19)

- Add a status resetting mechanism for stuck resources [#251](https://github.com/datagouv/hydra/pull/251)
- Update harvest_modified_at on load catalog [#252](https://github.com/datagouv/hydra/pull/252)
- Unify exceptions to prevent unhandled ones in Sentry [#253](https://github.com/datagouv/hydra/pull/253)
- Get max allowed size even in CLI process [#254](https://github.com/datagouv/hydra/pull/254)

## 2.1.1 (2025-03-12)

- Fix CLI analyse-csv and allow analysis from a resource id [#248](https://github.com/datagouv/hydra/pull/248)
- Rework handling of too large files [#248](https://github.com/datagouv/hydra/pull/248)

## 2.1.0 (2025-01-13)

- Refactor ParseError to enrich Sentry with context and to inquire about Sentry errors like #4096 [#218](https://github.com/datagouv/hydra/pull/218)
- Remove legacy routes [#203](https://github.com/datagouv/hydra/pull/203)
- More explicit error reporting when sending to udata without raising errors for udata responding with a 404 [#213](https://github.com/datagouv/hydra/pull/213)
- Minor cleaning: remove unused arg in function [#219](https://github.com/datagouv/hydra/pull/219)
- Fix type issue regarding `resource_id` [#220](https://github.com/datagouv/hydra/pull/220)
- Use bump'X [#226](https://github.com/datagouv/hydra/pull/226)
- Get actual resource URL in case of 404 (change since last catalog load) [#225](https://github.com/datagouv/hydra/pull/225)
- Add CLI util to insert or update a resource into the catalog (change since last catalog load) [#228](https://github.com/datagouv/hydra/pull/228)
- Fix deadlocks errors when purging CSV tables by refactoring `purge_csv_tables` to use atomic transactions [#230](https://github.com/datagouv/hydra/pull/230)
- Improve timing of checks depending on changes since last check [#163](https://github.com/datagouv/hydra/pull/163)
- Remove bad default value in CLI to insert a resource [#235](https://github.com/datagouv/hydra/pull/235)
- Trigger GitLab deployment in CI when pushing on `main` [#186](https://github.com/datagouv/hydra/pull/186)
- Fix GitLab deployment in CI [#239](https://github.com/datagouv/hydra/pull/239)
- Add indexes to improve resource filtering and batch selection [#240](https://github.com/datagouv/hydra/pull/240)
- Parallelize tests in CI [#238](https://github.com/datagouv/hydra/pull/238)
- Refactor analysis logic to remove 5 non necessary queries, using the existing data in the code instead of re-querying it [#227](https://github.com/datagouv/hydra/pull/227)
- Use a package-manager-agnostic pyproject.toml instead of a Poetry pyproject.toml [#170](https://github.com/datagouv/hydra/pull/170)
- Remove unused setup.cfg [#244](https://github.com/datagouv/hydra/pull/244)
- Use a bash file instead of text file to store env vars across CI jobs [#245](https://github.com/datagouv/hydra/pull/245)

## 2.0.5 (2024-11-08)

- Fix minor types issues [#204](https://github.com/datagouv/hydra/pull/204)
- Return resources statuses count in crawler status endpoint response [#206](https://github.com/datagouv/hydra/pull/206)
- Fix deprecated CircleCI config [#207](https://github.com/datagouv/hydra/pull/207)
- Fix Sentry issue #4195 [#209](https://github.com/datagouv/hydra/pull/209)
- Clean doctrings for more consistent style [#215](https://github.com/datagouv/hydra/pull/215)
- Fix some type hints [#214](https://github.com/datagouv/hydra/pull/214)
- Add option to force analysis even if resource has not changed [#205](https://github.com/datagouv/hydra/pull/205)
- Fix get all checks CRUD method [#217](https://github.com/datagouv/hydra/pull/217)
- Deactivate parquet export for small CSVs [#216](https://github.com/datagouv/hydra/pull/216)

## 2.0.4 (2024-10-28)

- Fix wrong resource status [#196](https://github.com/datagouv/hydra/pull/196)
- Fix issue related to empty `table_indexes` column instead of default `{}` [#197](https://github.com/datagouv/hydra/pull/197)
- Make the `last_check` column of the `catalog` table as a foreign key to `checks` table, in order to fix error when crawling resources with last checks that don't exist anymore [#195](https://github.com/datagouv/hydra/pull/195)
- Fix `analyse-csv` CLI when using by url, and refactor errors for cases when resource or url not found [#200](https://github.com/datagouv/hydra/pull/200)
- Fix errors when sending malformed request, and make API error responses more consistent [#202](https://github.com/datagouv/hydra/pull/202)

## 2.0.3 (2024-10-22)

- Save git commit hash in CI and use it for health check [#182](https://github.com/datagouv/hydra/pull/182) and [#185](https://github.com/datagouv/hydra/pull/185)
- Add comment column/field to ressources exceptions [#191](https://github.com/datagouv/hydra/pull/191)
- Add extra args and DB fields for parquet export [#193](https://github.com/datagouv/hydra/pull/193)
- Fix CircleCI config for packaging version not to include commit hash when publishing [#194](https://github.com/datagouv/hydra/pull/194)

## 2.0.2 (2024-10-07)

- Fix typos in README in curl commands examples [#189](https://github.com/datagouv/hydra/pull/189)
- Bump csv-detective to 0.7.3 [#192](https://github.com/datagouv/hydra/pull/192)

## 2.0.1 (2024-10-04)

- Refactor function to get no_backoff domains and add PostgreSQL indexes to improve DB queries perfs [#171](https://github.com/datagouv/hydra/pull/171)
- Clean changelog and remove useless section in pyproject.toml [#175](https://github.com/datagouv/hydra/pull/175)
- Refactor purge_checks CLI to use a date limit instead of a number [#174](https://github.com/datagouv/hydra/pull/174)
- Fix resources exceptions routes responses, add resources exceptions tests [#176](https://github.com/datagouv/hydra/pull/176)
- Fix CSV analysis CLI [#181](https://github.com/datagouv/hydra/pull/181)
- Add a `PUT` `/api/resources-exceptions/{id}` route to update a resource exception [#178](https://github.com/datagouv/hydra/pull/178)
- Add a `quiet` argument for `purge_check` and `purge_csv_table` CLIs [#184](https://github.com/datagouv/hydra/pull/184)
- Fix wrong resource status [#187](https://github.com/datagouv/hydra/pull/187)
- More informative error relative to check resource CLI [#188](https://github.com/datagouv/hydra/pull/188)

## 2.0.0 (2024-09-24)

- Use Python 3.11 instead of 3.9 for performance improvements and future compatibility [#101](https://github.com/datagouv/hydra/pull/101)
- Refactor and split code from `crawl.py` into separate files using refactored `db.Resource` class methods and static methods [#135](https://github.com/datagouv/hydra/pull/135)
- Allow routes with or without trailing slashes [#158](https://github.com/datagouv/hydra/pull/158)
- Delete resource as a CRUD method [#161](https://github.com/datagouv/hydra/pull/161)
- Refactor routes URLs to be more RESTful and separate legacy routes code from new routes code [#132](https://github.com/datagouv/hydra/pull/132)
- Display app version and environment in health check endpoint [#164](https://github.com/datagouv/hydra/pull/164)
- Use ENVIRONMENT from config file instead of env var [#165](https://github.com/datagouv/hydra/pull/165)
- Manage large resources exceptions differently [#148](https://github.com/datagouv/hydra/pull/148)
- Add checks aggregate route [#167](https://github.com/datagouv/hydra/pull/167)

## 1.1.0 (2024-09-26)

- Use profiling option from csv-detective [#54](https://github.com/etalab/udata-hydra/pull/54)
- Remove csv_analysis, integrate into checks [#52](https://github.com/etalab/udata-hydra/pull/52)
- Add new types for csv parsing: json, date and datetime [#51](https://github.com/etalab/udata-hydra/pull/51)
- Notify udata of csv parsing [#51](https://github.com/etalab/udata-hydra/pull/51)
- Allow `None` values in udata notifications [#51](https://github.com/etalab/udata-hydra/pull/51)
- Add tests for udata-triggered checks [#49](https://github.com/etalab/udata-hydra/pull/49)
- Include migration files in package
- Allow to configure a dedicated PostgreSQL schema [#56](https://github.com/etalab/udata-hydra/pull/56)
- Fix typo in handle_parse_exception and schema in CLI [#57](https://github.com/etalab/udata-hydra/pull/57)
- Skip archived dataset when loading catalog [#58](https://github.com/etalab/udata-hydra/pull/58)
- Update resources expected dates in API following udata refactoring [#60](https://github.com/etalab/udata-hydra/pull/60)
- Download csv resource only if first check [#61](https://github.com/etalab/udata-hydra/pull/61)
- Send content-type and content-length info from header to udata [#64](https://github.com/etalab/udata-hydra/pull/64)
- Add timezone values to dates sent to udata [#63](https://github.com/etalab/udata-hydra/pull/63)
- Rename analysis filesize to content-length [#66](https://github.com/etalab/udata-hydra/pull/66)
- Sleep between all batches [#67](https://github.com/etalab/udata-hydra/pull/67)
- Support having multiple crawlers by setting a status column in the catalog table [#68](https://github.com/etalab/udata-hydra/pull/68)
- Add a health route [#69](https://github.com/etalab/udata-hydra/pull/69)
- Make temporary folder configurable [#70](https://github.com/etalab/udata-hydra/pull/70)
- Fix conflict on updating catalog with multiple entries for a resource [#73](https://github.com/etalab/udata-hydra/pull/73)
- Set check:available to None in case of a 429 [#75](https://github.com/etalab/udata-hydra/pull/75)
- Improve conditional analysis logic and readability [#76](https://github.com/etalab/udata-hydra/pull/76) [#80](https://github.com/etalab/udata-hydra/pull/80)
- Use latest csv-detective version [#89](https://github.com/etalab/udata-hydra/pull/89)
- Compare content type / length to check if changed [#78](https://github.com/etalab/udata-hydra/pull/78) [#79](https://github.com/etalab/udata-hydra/pull/79)
- Create a list of exceptions to analyse despite larger size [#85](https://github.com/etalab/udata-hydra/pull/85)
- Enable csv.gz analysis [#84](https://github.com/etalab/udata-hydra/pull/84)
- Add worker default timeout config [#86](https://github.com/etalab/udata-hydra/pull/86)
- Return None value early when casting in csv analysis [#87](https://github.com/etalab/udata-hydra/pull/87)
- Ping udata after loading a csv to database [#91](https://github.com/etalab/udata-hydra/pull/91)
- Allow for none value in resource schema [#93](https://github.com/etalab/udata-hydra/pull/93)
- Handle other file formats [#92](https://github.com/etalab/udata-hydra/pull/92)
- Add a quiet option on load catalog [#95](https://github.com/datagouv/hydra/pull/95)
- Select distinct parsing tables to delete [#96](https://github.com/datagouv/hydra/pull/96)
- Enable parquet export [#97](https://github.com/datagouv/hydra/pull/97)
- Update documentation [#98](https://github.com/datagouv/hydra/pull/98) and [#106](https://github.com/datagouv/hydra/pull/106)
- Add linter and formatter with `pyproject.toml` config, add lint and formatting step in CI, add pre-commit hook to lint and format, update docs and lint and format the code [#99](https://github.com/datagouv/hydra/pull/99)
- Update `sentry-sdk` dependency, and update Sentry logic to be able to send environment, app version and profiling/performance info [#100](https://github.com/datagouv/hydra/pull/100)
- Basic cleaning: use Python 3.11 in CI, remove Pandas in project dependencies, add type hints, fix wrong type hints, remove deprecated version field in docker compose files, update `.gitignore` [#102] [https://github.com/datagouv/hydra/pull/102] and [#107](https://github.com/datagouv/hydra/pull/107)
- Add missing content-type for csv.gz [#103](https://github.com/datagouv/hydra/pull/103)
- Remove deprecated `pytz` module [#109](https://github.com/datagouv/hydra/pull/109)
- Refactor project structure to use DB classes for each DB table, with their factorized DB methods [#112](https://github.com/datagouv/hydra/pull/112) and [#55](https://github.com/datagouv/hydra/pull/55)
- Add tests coverage feature [#122](https://github.com/datagouv/hydra/pull/122)
- Refactor routes [#117](https://github.com/datagouv/hydra/pull/117)
- Fix Ruff configuration [#125](https://github.com/datagouv/hydra/pull/125)
- Add some API tests to improve coverage [#123](https://github.com/datagouv/hydra/pull/123)
- Fix health check endpoint route which was wrongly removed, and add test for API health check endpoint to make sure this endpoint is working as expected [#128](https://github.com/datagouv/hydra/pull/128)
- Add basic authentication via API key using a bearer token auth for all POST/PUT/DELETE endpoints [#130](https://github.com/datagouv/hydra/pull/130)
- Simplify getting Sentry info by loading pyproject.toml info in config [#138](https://github.com/datagouv/hydra/pull/138)
- Add a `POST` `/api/checks/` route for force crawling [#118](https://github.com/datagouv/hydra/pull/118)
- Update `csv-detective` to 0.7.2 which doesn't include yanked version of `requests` anymore [#142](https://github.com/datagouv/hydra/pull/142) and [#144](https://github.com/datagouv/hydra/pull/144)
- Update resource statuses in DB when crawling and analysing, and add resource status route [#119](https://github.com/datagouv/hydra/pull/119)
- Simplify `save_as_parquet` method, and fix type not compatible with Python 3.9; remove unused import [#156](https://github.com/datagouv/hydra/pull/156)
- Fix and simplify project metadata loading [#157](https://github.com/datagouv/hydra/pull/157)
- Pin Numpy version to 1.26.4 to avoid conflicts with pandas and csv-detective

## 1.0.1 (2023-01-04)

- Packaging-fix release

## 1.0.0 (2023-01-04)

- Initial version
