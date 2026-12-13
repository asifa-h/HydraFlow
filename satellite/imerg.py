"""Read a bounded IMERG Final V07 half-hour. The network command uses one CMR-verified granule."""
import argparse
import hashlib
import io
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.request import Request, build_opener, HTTPRedirectHandler

import boto3
import h5py
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

URL = "https://data.gesdisc.earthdata.nasa.gov/data/GPM_L3/GPM_3IMERGHH.07/2015/335/3B-HHR.MS.MRG.3IMERG.20151201-S000000-E002959.0000.V07B.HDF5"
GRANULE = URL.split("/")[-1]
DOI = "10.5067/GPM/IMERG/3B-HH/07"
MAX_BYTES = 64*1024**2


def text(value):
    item = np.asarray(value).reshape(-1)[0]
    return item.decode() if isinstance(item,bytes) else str(item)


def extract(filename, bounds=(76.0,8.0,80.5,13.6), fixture=False):
    west,south,east,north = bounds
    if not (75 <= west < east <= 82 and 7 <= south < north <= 15):
        raise ValueError("Use a bounded southern India rectangle")
    path = Path(filename)
    if not 0 < path.stat().st_size <= MAX_BYTES:
        raise ValueError("Expected a single bounded granule")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    with h5py.File(path,"r") as f:
        header = text(f.attrs["FileHeader"])
        if fixture != ("SYNTHETIC" in header) or (not fixture and DOI not in header):
            raise ValueError("Expected IMERG Final V07 identification")
        grid = f["Grid"]
        lat,lon = grid["lat"][:],grid["lon"][:]
        data,t = grid["precipitation"],grid["time"]
        if (data.shape != (1,len(lon),len(lat)) or not np.all(np.diff(lat)>0) or
                not np.all(np.diff(lon)>0) or not np.allclose(np.diff(lat),.1,atol=.0001) or
                not np.allclose(np.diff(lon),.1,atol=.0001)):
            raise ValueError("Expected time, longitude, latitude at 0.1 degrees")
        if not fixture and (len(lon),len(lat)) != (3600,1800):
            raise ValueError("Expected the global V07B HDF5 grid")
        x = np.flatnonzero((lon>=west)&(lon<=east))
        y = np.flatnonzero((lat>=south)&(lat<=north))
        if not len(x) or not len(y):
            raise ValueError("Empty subset")
        units = text(data.attrs["units"]).strip()
        if units not in ("mm/hr","mm/h","mm h-1"):
            raise ValueError("Unknown rain rate")
        base = text(t.attrs["units"])
        if not base.startswith("seconds since "):
            raise ValueError("Unknown time axis")
        epoch = datetime.fromisoformat(base[14:].strip().replace(" UTC","+00:00").replace("Z","+00:00"))
        if epoch.tzinfo is None:
            epoch = epoch.replace(tzinfo=timezone.utc)
        edges = grid["time_bnds"][:].reshape(-1)
        if len(edges)!=2 or not edges[0]<=t[0]<=edges[1] or edges[1]-edges[0] not in (1799,1800):
            raise ValueError("Invalid half-hour bounds")
        start = (epoch+timedelta(seconds=int(edges[0]))).astimezone(timezone.utc)
        if not fixture and start.strftime("%Y%m%d-S%H%M%S") not in path.name:
            raise ValueError("Filename and time bounds disagree")
        raw = data[0,x[0]:x[-1]+1,y[0]:y[-1]+1].astype(float)
        missing = [float(text(data.attrs[k])) for k in ("CodeMissingValue","_FillValue","missing_value") if k in data.attrs]
        if not missing:
            raise ValueError("Missing value convention unavailable")
        for sentinel in missing:
            raw[np.isclose(raw,sentinel)] = np.nan
        scale = float(text(data.attrs.get("scale_factor",1)))
        offset = float(text(data.attrs.get("add_offset",0)))
        rates = raw*scale+offset
        if np.any(rates<0) or np.any(np.isinf(rates)):
            raise ValueError("Unrecognized negative or infinite rain rate")
        rows = []
        for i,a in enumerate(x):
            for j,b in enumerate(y):
                rate = None if np.isnan(rates[i,j]) else float(rates[i,j])
                rows.append(dict(origin="synthetic" if fixture else "satellite_estimate",
                    product="fixture" if fixture else "GPM_3IMERGHH.07",source_sha256=digest,
                    granule=path.name,start_utc=start,end_utc=start+timedelta(minutes=30),
                    longitude=float(lon[a]),latitude=float(lat[b]),rate_mm_h=rate,
                    depth_mm=None if rate is None else rate*.5,original_unit=units,scale=scale,offset=offset))
        if all(row["rate_mm_h"] is None for row in rows):
            raise ValueError("No valid cells")
        return pa.Table.from_pylist(rows)


class SameHost(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("Earthdata did not return the granule. Check token and GES DISC authorization.")


def download(path):
    token = os.getenv("EARTHDATA_TOKEN")
    if not token:
        raise ValueError("EARTHDATA_TOKEN required for authenticated retrieval")
    with build_opener(SameHost()).open(Request(URL,headers={"Authorization":"Bearer "+token}),timeout=35) as response:
        data = response.read(MAX_BYTES+1)
    if len(data)>MAX_BYTES or not data.startswith(b"\x89HDF\r\n\x1a\n"):
        raise ValueError("Not an HDF5 granule")
    with path.open("xb") as f:
        f.write(data)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--file",default=GRANULE)
    parser.add_argument("--download",action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"3B-HHR\.MS\.MRG\.3IMERG\.\d{8}-S\d{6}-E\d{6}\.\d{4}\.V07B\.HDF5",args.file):
        raise ValueError("Expected original Final V07B HDF5 filename")
    path = Path("/input")/args.file
    if args.download:
        if args.file!=GRANULE:
            raise ValueError("Download restricted to the verified CMR granule")
        download(path)
    if path.is_symlink():
        raise ValueError("No symbolic link inputs")
    cells = extract(path)
    digest = cells["source_sha256"][0].as_py()
    store = boto3.client("s3",endpoint_url="http://minio:9000",region_name="us-east-1")
    store.upload_file(str(path),"hydraflow",f"bronze/imerg/{digest}/{path.name}")
    buffer = io.BytesIO()
    pq.write_table(cells,buffer,compression="snappy")
    store.put_object(Bucket="hydraflow",Key=f"satellite/subsets/{digest}.parquet",Body=buffer.getvalue())
    print(digest)


if __name__=="__main__":
    main()
