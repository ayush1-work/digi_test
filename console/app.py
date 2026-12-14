"""NOC-7359 console: serves the static single-page UI and the JSON APIs.

Every JSON document returned here carries the top-level field
"handover_ref": "NOC-7359" (output contract addendum).

Run:  uvicorn console.app:app --host 0.0.0.0 --port 8000
"""
import json
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse

HANDOVER_REF = "NOC-7359"
OUT = Path(__file__).resolve().parent.parent / "outputs"
STATIC = Path(__file__).resolve().parent / "static"

app = FastAPI(title="NOC-7359 night-shift console")


def load(name: str) -> dict:
    """Read one pipeline output and guarantee the contract field."""
    doc = json.loads((OUT / name).read_text())
    doc["handover_ref"] = HANDOVER_REF
    return doc


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/summary")
def summary():
    return load("summary.json")


@app.get("/api/incidents")
def incidents():
    return load("incidents.json")


@app.get("/api/sleepers")
def sleepers():
    return load("sleepers.json")


@app.get("/api/map")
def cell_map():
    return load("map.json")


@app.get("/api/answers")
def answers():
    return load("answers.json")


@app.get("/api/answers_change")
def answers_change():
    """A6/A7 from the change-request run (late rows + 3-interval rule)."""
    p = OUT.parent / "outputs_change" / "answers.json"
    if p.exists():
        doc = json.loads(p.read_text())
        doc["handover_ref"] = HANDOVER_REF
        return doc
    return {"handover_ref": HANDOVER_REF, "answers": []}


@app.get("/api/metrics")
def metrics():
    """rows/sec measured by the pipeline runs (1 and 4 workers)."""
    docs = {}
    for w in (1, 4):
        p = OUT / f"metrics_{w}w.json"
        if p.exists():
            docs[f"{w}_worker"] = json.loads(p.read_text())
    return {"handover_ref": HANDOVER_REF, "runs": docs}


@app.get("/api/{name}")
def fallback(name: str):
    p = OUT / f"{name}.json"
    if p.exists():
        return load(f"{name}.json")
    return JSONResponse({"handover_ref": HANDOVER_REF, "error": "not found"},
                        status_code=404)
