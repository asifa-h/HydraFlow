# Measurement grain and provenance

One event is one version of a source-series value at a valid instant. Compare metadata.logical_id to group revisions and event_id to deduplicate exact revisions. A polling trace identifies a retrieval, while metadata.kafka identifies one transport occurrence. Different series can have the same value and timestamp.

| Dataset | Time and identity | Unit and interpretation |
|---|---|---|
| Open-Meteo weather | Sampling location, coordinates, variable, UTC valid hour | Temperature °C, rain and total precipitation mm, relative humidity %, wind km/h, surface pressure hPa. Rain is a component of precipitation. Adding the two double counts it. |
| Open-Meteo historical | Per-day archive request, same sampling and hour identity | Reanalysis retains its own origin and can be used for historical context. |
| Open-Meteo flood | Modelled day and grid, no exposed issue time in this request | River discharge in cubic metres per second. |
| USGS OGC | Provider station, series ID, time, upstream last_modified revision | 00065 gauge height in ft becomes m. 00060 flow in ft³/s becomes m³/s. Preserve source units and provisional flags. |
| CWC NWDP | Resource UUID and DataStore row ID, local acquisition time, published station name | Rain in mm or water level in m as labelled by the source. The API omits timestamp offsets. Preserve source local time and flag the explicit Asia/Kolkata assumption. Preserve supplied gauge metadata without deriving a vertical datum. |
| Simulator | Seed and sequence number, synthetic station and controlled clock | Test workload only. Missing values and malformed units exercise rejection paths. |

Silver retains revisions. Gold selects the latest revision within each logical identity and groups by day, source, origin, site, variable and unit. Official station names and constructed sampling locations remain distinguishable. Source corrections without a published revision use a local content fingerprint. Model issue times unavailable from the upstream payload remain null.
