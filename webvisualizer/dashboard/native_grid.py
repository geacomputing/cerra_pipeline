"""Outer grid-point perimeter of the native CERRA high-resolution grid."""

from functools import cache

from pyproj import CRS, Transformer


EARTH_RADIUS_M = 6371229
LAMBERT_DEFINITION = (
    f"+proj=lcc +lon_0=8 +lat_0=50 +lat_1=50 +lat_2=50 +R={EARTH_RADIUS_M} +units=m +no_defs"
)


@cache
def native_footprint():
    # ECMWF CERRA product user guide, section 5.1.5.
    points = 1069
    spacing = 5500
    projection = CRS.from_proj4(LAMBERT_DEFINITION)
    geographic = projection.geodetic_crs
    forward = Transformer.from_crs(geographic, projection, always_xy=True)
    inverse = Transformer.from_crs(projection, geographic, always_xy=True)
    west, south = forward.transform(-17.4859, 20.2923)
    span = (points - 1) * spacing
    east, north = west + span, south + span
    corners = ((west, south), (east, south), (east, north), (west, north))
    ring = []
    # Inverse-project samples along the four straight Lambert edges.
    for (x0, y0), (x1, y1) in zip(corners, corners[1:] + corners[:1]):
        for i in range(64):
            fraction = i / 64
            lon, lat = inverse.transform(x0 + fraction * (x1 - x0), y0 + fraction * (y1 - y0))
            ring.append([round(lon, 6), round(lat, 6)])
    ring.append(ring[0])
    return {
        "type": "Feature",
        "properties": {
            "name": "Native CERRA grid",
            "points_x": points,
            "points_y": points,
            "spacing_m": spacing,
            "projection": "Lambert Conformal Conic",
            "proj4": LAMBERT_DEFINITION,
            "earth_radius_m": EARTH_RADIUS_M,
        },
        "geometry": {"type": "Polygon", "coordinates": [ring]},
    }
