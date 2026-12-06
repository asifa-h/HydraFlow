# Source catalogue

| Source and publisher | Coverage and contract | Access and attribution | Evidence |
|---|---|---|---|
| [Open-Meteo forecast](https://open-meteo.com/en/docs) | Global gridded hourly forecast, UTC and units arrays | Public noncommercial API. Credit Open-Meteo and contributing providers under stated terms. | Java parsed and Kafka acknowledged 144 records from Chennai. |
| [Open-Meteo archive](https://open-meteo.com/en/docs/historical-weather-api) | Global hourly reanalysis; availability varies by model | Same public-use conditions, model attribution required | Chennai reanalysis for 2015-12-01 yielded 144 acknowledged records. |
| [Open-Meteo flood](https://open-meteo.com/en/docs/flood-api) | Daily modelled discharge, m³/s. Never a gauge level. | Credit Open-Meteo and Copernicus Emergency Management Service GloFAS | Java parsed and Kafka acknowledged one daily modelled discharge record. |
| [USGS Water Data](https://api.waterdata.usgs.gov/docs/) | USGS monitoring locations; continuous and daily series have distinct statistics. GeoJSON. | Public access with limits; attribute USGS and retain provisional status | Two Kafka acknowledgements for USGS-02292740. Independent broker readback verified gauge conversion. Response included actual feature ID, series ID, station ID, provisional approval, coordinates, feet and modification time. |
| [NWDP water levels](https://nwdp.nwic.gov.in/dataset/river-water-level-telemetry-hourly-central-water-commission-cwc) / [rainfall](https://nwdp.nwic.gov.in/dataset/rainfall-cwc-telemetry-hourly) | Indian CWC telemetry with timestamps and station geography | Verify each selected file's terms, fields and coverage before importing | Catalogue pages reviewed. File acquisition and Tamil Nadu coverage pending. |
| [IMD](https://api.imd.gov.in/public/api_reference.html) | District rainfall, AWS, warnings and river-basin QPF | Documented endpoints. Authorization and reuse terms depend on product. | Documentation reviewed, access unverified. |
| [US NWS](https://www.weather.gov/documentation/services-web-api) | US official alerts, forecasts and observations | Identifying User-Agent; retain attribution and upstream expiry | Chennai reanalysis for 2015-12-01 yielded 144 acknowledged records. |
| NASA GPM IMERG | Global gridded satellite precipitation | Earthdata access and product version to verify | Optional, deferred. |
| HydraFlow simulator | Deterministic test scenarios only | Local generated data, always synthetic | Pending verification. |
