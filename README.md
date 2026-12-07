<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">United Nations SDG, UNESCO, Population, Refugee and Health Statistics in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-un/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-un/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-un/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-un?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/un/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-un</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Curated United Nations data as tidy `(country, year, indicator, value)` tables from the UN SDG
Global Database, the UNESCO Institute for Statistics and World Heritage List, UN DESA World
Population Prospects, UNHCR refugee statistics and the WHO Global Health Observatory. Each schema
talks to one portal's own JSON API and pushes indicator, country and year filters into it, and
countries join on ISO 3166-1 alpha-3 (`country_iso3`) everywhere.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/un/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'un' AS un (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-un@v0.2.0 vgi-un-worker'
);

-- Life expectancy at birth in India by sex, 2015-2021
SELECT year, sex, value
FROM un.health.data('WHOSIS_000001')
WHERE country_iso3 = 'IND' AND year BETWEEN 2015 AND 2021
ORDER BY year, sex;

-- Life expectancy in 2019 in three South Asian countries, with M49 names
SELECT d.country_iso3, m.country_or_area, d.value
FROM un.health.data('WHOSIS_000001') d
JOIN un.main.m49_countries m ON m.iso_alpha3 = d.country_iso3
WHERE d.country_iso3 IN (
  'BGD',
  'IND',
  'PAK'
) AND d.year = 2019 AND d.sex = 'SEX_BTSX'
ORDER BY d.value DESC;

-- Decode the SEX dimension
SELECT code, title FROM un.health.dimension_values('SEX') ORDER BY code;
```

## Documentation

- **[Orchard: United Nations SDG, UNESCO, Population, Refugee and Health Statistics](https://query.farm/products/orchard/connectors/un/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/un/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check                 # ruff, mypy, pydoclint, pytest, SQL tests over stdio/launch/http, vgi-lint
make test-unit
make test-sql TRANSPORT=stdio
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm

### Discover population projection variants

The live, keyless dictionary exposes projection ids and assumptions:

```sql
SELECT variant_id, name, description FROM un.population.variants ORDER BY variant_id;
-- After configuring a un_population secret, select an id from that lookup:
SELECT year, value FROM un.population.data('49', countries := 'IND', variants := '4')
WHERE year BETWEEN 2030 AND 2035 AND sex = 'Both sexes' ORDER BY year;
```

`variants := ''` keeps the provider's median default; `'all'` requests all available
variants. The dictionary is global: availability still depends on the selected
indicator, country and year. See the [Data Portal API](https://population.un.org/dataportalapi/index.html).
