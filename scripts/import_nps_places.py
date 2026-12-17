"""Extract only public park facts. No package code is installed or executed."""
import ast
import csv
import hashlib
import io
import json
import sys
import zipfile
from pathlib import Path
from urllib.request import urlopen
from urllib.parse import urlparse

DIGEST = "683ff70b6fc7159a5cc58c2ba34e0c46e8e0e0aae1247a610c1f3719e9ce93ac"
# Reviewed single destinations. Avoid regional centroids and reservation-only tours.
PARKS = {"fopo", "jomu", "muwo", "prsf", "rori", "safr"}
INTERESTS = {"Museum Exhibits", "Wildlife Watching", "Birdwatching",
             "Self-Guided Tours - Walking", "Hands-On", "Arts and Crafts"}


def download():
    with urlopen("https://pypi.org/pypi/nationalparks-v1/2.0.5/json", timeout=30) as res:
        files = json.load(res)["urls"]
    url = next(f["url"] for f in files if f["digests"]["sha256"] == DIGEST)
    if urlparse(url).netloc != "files.pythonhosted.org" or not url.startswith("https://"):
        raise ValueError("Unexpected package host")
    with urlopen(url, timeout=30) as res:
        body = res.read(2_000_000)
    if hashlib.sha256(body).hexdigest() != DIGEST:
        raise ValueError("Package digest mismatch")
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        data = archive.read("nationalparks_v1/data/parks_list.csv")
    for row in csv.DictReader(io.StringIO(data.decode())):
        if row["parkCode"] in PARKS:
            for key in ("addresses", "activities"):
                row[key] = ast.literal_eval(row[key])
            yield row


def extract(rows):
    parks = {}
    for row in rows:
        code = row["parkCode"]
        if code not in PARKS:
            continue
        address = next(a for a in row["addresses"] if a["type"] == "Physical")
        lat, lng = float(row["latitude"]), float(row["longitude"])
        tags = sorted(INTERESTS.intersection(a["name"] for a in row["activities"]))
        url = f"https://www.nps.gov/{code}/index.htm"
        if (code in parks or row["url"] != url or not tags or not row["fullName"]
                or address["stateCode"] != "CA" or not (37 < lat < 39 and -123 < lng < -121)):
            raise ValueError(f"Review changed NPS record {code}")
        parks[code] = dict(id=code, name=row["fullName"], lat=lat, lng=lng,
                           city=address["city"], tags=tags, sourceUrl=url)
    if parks.keys() != PARKS:
        raise ValueError("Incomplete park export")
    return [parks[key] for key in sorted(parks)]


if __name__ == "__main__":
    # Alternatively pass a reviewed NPS /parks JSON export and its publication year.
    if len(sys.argv) == 3:
        rows = json.loads(Path(sys.argv[1]).read_text())["data"]
        year = int(sys.argv[2])
    elif len(sys.argv) == 1:
        rows, year = download(), 2021
    else:
        raise SystemExit("Usage: import_nps_places.py [parks.json year]")
    output = dict(year=year, places=extract(rows))
    path = Path(__file__).resolve().parents[1] / "functions/sources/nps.json"
    path.write_text(json.dumps(output, indent=2) + "\n")
