"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Outer grid-point perimeters in the native CERRA Lambert projection.

import json
from functools import cache

from pyproj import Proj

from pipeline_python.native_grid import bounds, crop


# Full-resolution CERRA single-level GRIB grid definition.
GRID = dict(Nx=1069, Ny=1069, DxInMetres=5500, DyInMetres=5500,
            longitudeOfFirstGridPointInDegrees=342.514057,
            latitudeOfFirstGridPointInDegrees=20.292281,
            LoVInDegrees=8, LaDInDegrees=50, Latin1InDegrees=50,
            Latin2InDegrees=50, radius=6371229)
LAMBERT_DEFINITION = (
    "+proj=lcc +lon_0={LoVInDegrees} +lat_0={LaDInDegrees} +lat_1={Latin1InDegrees} "
    "+lat_2={Latin2InDegrees} +R={radius} +units=m +no_defs"
).format(**GRID)
PROJECTION = Proj(LAMBERT_DEFINITION)


def footprint(name, west, south, nx, ny):
    east = west + (nx - 1) * GRID["DxInMetres"]
    north = south + (ny - 1) * GRID["DyInMetres"]
    # Leaflet draws straight lines between vertices in the map's Lambert CRS.
    corners = ((west, south), (east, south), (east, north), (west, north), (west, south))
    ring = [list(PROJECTION(x, y, inverse=True)) for x, y in corners]
    return {
        "type": "Feature",
        "properties": {
            "name": name, "points_x": nx, "points_y": ny,
            "spacing_m": GRID["DxInMetres"],
            "projection": "Lambert Conformal Conic",
            "proj4": LAMBERT_DEFINITION,
            "earth_radius_m": GRID["radius"],
        },
        "geometry": {"type": "Polygon", "coordinates": [ring]},
    }


@cache
def native_footprint():
    west, south = PROJECTION(GRID["longitudeOfFirstGridPointInDegrees"],
                            GRID["latitudeOfFirstGridPointInDegrees"])
    return footprint("Native CERRA grid", west, south, GRID["Nx"], GRID["Ny"])


def output_footprint(config):
    _, coords = crop(json.dumps(GRID), bounds(config))
    x, y = coords["x"], coords["y"]
    return footprint("Output grid", x[0], y[0], len(x), len(y))
