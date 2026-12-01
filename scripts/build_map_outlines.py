"""Build frontend/src/lib/map/outlines.json from Natural Earth (public domain).

The outlines are the map backdrop that needs no third-party requests. Rerun only to
change them: download these files from
https://github.com/nvkelso/natural-earth-vector/tree/v5.1.2/geojson into a folder and
run ``python scripts/build_map_outlines.py FOLDER``:
ne_50m_land, ne_50m_lakes, ne_50m_admin_0_boundary_lines_land,
ne_50m_admin_1_states_provinces_lines (all .geojson).
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path
from typing import Any

OUTPUT_PATH = Path("frontend/src/lib/map/outlines.json")
TOLERANCE = 0.025  # degrees, about 2.5 km
MIN_SIZE = 0.25  # degrees; smaller islands and lakes are left out
MIN_LATITUDE = -60  # leaves out Antarctica
MAX_LAKE_RANK = 0  # Natural Earth scalerank: the largest lakes only

Line = list[list[float]]


def simplify(points: Line) -> Line:
    """Douglas-Peucker, with coordinates rounded to 0.01 degrees."""
    keep = {0, len(points) - 1}
    stack = [(0, len(points) - 1)]
    while stack:
        first, last = stack.pop()
        (ax, ay), (bx, by) = points[first][:2], points[last][:2]
        dx, dy = bx - ax, by - ay
        length = math.hypot(dx, dy)
        far, far_distance = first, TOLERANCE
        for i in range(first + 1, last):
            x, y = points[i][:2]
            if length:
                distance = abs(dy * (x - ax) - dx * (y - ay)) / length
            else:
                distance = math.hypot(x - ax, y - ay)
            if distance > far_distance:
                far, far_distance = i, distance
        if far != first:
            keep.add(far)
            stack += [(first, far), (far, last)]
    out: Line = []
    for i in sorted(keep):
        point = [round(points[i][0], 2), round(points[i][1], 2)]
        if not out or out[-1] != point:
            out.append(point)
    return out


def load(folder: Path, name: str) -> list[dict[str, Any]]:
    """Return a Natural Earth file's features."""
    return json.loads((folder / f"ne_50m_{name}.geojson").read_text(encoding="utf-8"))["features"]


def encode(points: Line) -> list[int]:
    """Return a line as [x, y, dx, dy, dx, dy, ...] in hundredths of a degree.

    ``decodeLine`` in ``renderDeckMap.ts`` reverses this. Every exported map embeds
    the outlines, so size matters.
    """
    out: list[int] = []
    last = (0, 0)
    for x, y in points:
        point = (round(x * 100), round(y * 100))
        out += [point[0] - last[0], point[1] - last[1]]
        last = point
    return out


def is_visible(ring: Line) -> bool:
    """Return whether a ring is big enough, and far enough north, to keep."""
    xs, ys = [p[0] for p in ring], [p[1] for p in ring]
    size = max(max(xs) - min(xs), max(ys) - min(ys))
    return len(ring) >= 4 and size >= MIN_SIZE and max(ys) > MIN_LATITUDE


def polygons(features: list[dict[str, Any]]) -> list[list[list[int]]]:
    """Return the features' polygons, simplified, each a list of encoded rings."""
    coordinates = []
    for feature in features:
        geometry = feature["geometry"]
        parts = geometry["coordinates"]
        for part in [parts] if geometry["type"] == "Polygon" else parts:
            rings = [ring for ring in map(simplify, part) if is_visible(ring)]
            if rings and is_visible(simplify(part[0])):
                coordinates.append([encode(ring) for ring in rings])
    return coordinates


def lines(features: list[dict[str, Any]]) -> list[list[int]]:
    """Return the features' lines, simplified and encoded."""
    coordinates = []
    for feature in features:
        geometry = feature["geometry"]
        parts = geometry["coordinates"]
        for part in [parts] if geometry["type"] == "LineString" else parts:
            line = simplify(part)
            if len(line) >= 2:
                coordinates.append(encode(line))
    return coordinates


def main() -> None:
    """Write the outlines file."""
    folder = Path(sys.argv[1])
    lakes = [f for f in load(folder, "lakes") if f["properties"]["scalerank"] <= MAX_LAKE_RANK]
    outlines = {
        "land": polygons(load(folder, "land")),
        "lakes": polygons(lakes),
        "countries": lines(load(folder, "admin_0_boundary_lines_land")),
        "states": lines(load(folder, "admin_1_states_provinces_lines")),
    }
    OUTPUT_PATH.write_text(json.dumps(outlines, separators=(",", ":")) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
