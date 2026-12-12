"""Apply only station-specific, referenced thresholds to a fresh observed series."""
from datetime import datetime


def assess(row, now: datetime):
    base = {k: row[k] for k in ("source","site","kind","event_time","value","unit")}
    status = "UNKNOWN"
    if row["source_reference"] is None:
        reason = "No referenced thresholds are configured for this measured series."
    elif row["value"] is None:
        reason = "The source has no measurement value for this time."
    elif row["datum"] is not None and row["datum"] != row["observed_datum"]:
        reason = "The measurement datum differs from the configured reference."
    elif row["kind"] == "river_water_level" and not row["datum"]:
        reason = "The gauge reference datum is unconfirmed."
    elif not 0 <= (now-row["event_time"]).total_seconds() <= row["max_age_seconds"]:
        reason = "The observation is outside the configured freshness window."
    else:
        status = "NORMAL"
        for level in ("watch","elevated","high"):
            if row["value"] >= row[level]:
                status = level.upper()
        reason = "Compared the latest observed value with the thresholds for this source, series and unit."
    return {**base, "status":status, "reason":reason, "authority":"experimental",
            "source_reference":row["source_reference"]}
