"""Offline synthetic contract fixture. Never publish to an operational catalog."""
import tempfile
from pathlib import Path

import h5py
import pyarrow.parquet as pq
from imerg import extract

with tempfile.TemporaryDirectory() as directory:
    path = Path(directory)/"SYNTHETIC.HDF5"
    with h5py.File(path,"w") as f:
        f.attrs["FileHeader"] = "SYNTHETIC"
        g = f.create_group("Grid")
        g.create_dataset("lat",data=[12.9,13.0])
        g.create_dataset("lon",data=[79.9,80.,80.1])
        t = g.create_dataset("time",data=[0])
        t.attrs["units"] = "seconds since 2015-12-01 00:00:00 UTC"
        g.create_dataset("time_bnds",data=[[0,1800]])
        rain = g.create_dataset("precipitation",data=[[[90,10],[10,-9999],[20,30]]])
        rain.attrs.update({"units":"mm/hr","_FillValue":-9999,"scale_factor":.1})
    try:
        extract(path)
    except ValueError:
        pass
    else:
        raise AssertionError("The operational reader accepted a synthetic fixture")
    table = extract(path,(80.,12.85,80.2,13.1),True)
    assert table.num_rows==4 and table["depth_mm"].to_pylist()==[.5,None,1.,1.5]
    assert table["longitude"].to_pylist()==[80.,80.,80.1,80.1]
    assert all(t.minute==30 for t in table["end_utc"].to_pylist())
    out = "/fixture/synthetic.parquet"
    pq.write_table(table,out)
    assert pq.read_table(out).equals(table)
    print("Synthetic subset with one missing cell, scale, depth, times and Parquet verified")
