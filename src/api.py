import json
import logging

from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from src.demo_service import run_demo, REPORT_FILE
from src.custom_service import PipelineConfig, run_custom


ROOT = Path(__file__).resolve().parents[1]
DASHBOARD = ROOT / "dashboard" / "dist"


app = FastAPI(
    title="CloudPhoenix API",
    description="Self-healing cloud data infrastructure",
    version="1.1.0"
)

logger = logging.getLogger(__name__)


@app.get("/")
def root():

    index = DASHBOARD / "index.html"

    if index.exists():
        return FileResponse(index)

    return {
        "application": "CloudPhoenix",
        "version": "1.1.0",
        "environment": "Local AWS simulation"
    }


@app.get("/api/health")
def health():
    return {
        "status": "operational",
        "environment": "Simulated AWS"
    }


@app.get("/api/report")
def get_report():

    if not REPORT_FILE.exists():
        raise HTTPException(
            status_code=404,
            detail="Run the demonstration first"
        )

    return json.loads(
        REPORT_FILE.read_text(encoding="utf-8")
    )


@app.post("/api/demo/run")
def execute_demo():

    try:
        return run_demo()

    except Exception:

        logger.exception("CloudPhoenix demonstration failed")

        raise HTTPException(
            status_code=500,
            detail="Demo execution failed. Check server logs."
        )


@app.post("/api/pipeline/run")
def execute_custom_pipeline(config: PipelineConfig):
    try:
        return run_custom(config)
    except Exception:
        logger.exception("CloudPhoenix custom pipeline failed")
        raise HTTPException(
            status_code=500,
            detail="Custom pipeline failed. Check server logs."
        )


if (DASHBOARD / "assets").exists():

    app.mount(
        "/assets",
        StaticFiles(directory=DASHBOARD / "assets"),
        name="assets"
    )
