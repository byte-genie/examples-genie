"""Ship only the reviewed standard-library samples alongside the site."""
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

out = Path("static/downloads")
out.mkdir(parents=True, exist_ok=True)
with ZipFile(out / "bytegenie-examples.zip", "w") as archive:
    for name in ["client.py", "loyalty.py", "ontology.py", "sales.py"]:
        path = Path("examples") / name
        data = path.read_bytes()
        (out / (name + ".txt")).write_bytes(data)
        archive.writestr(ZipInfo(path.as_posix()), data, compress_type=ZIP_DEFLATED)
    archive.writestr(ZipInfo("LICENSE"), Path("LICENSE").read_bytes(), compress_type=ZIP_DEFLATED)
