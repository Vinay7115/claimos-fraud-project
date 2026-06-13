"""
FastAPI routes for the CLAIMOS Fraud Intelligence Pipeline.
Endpoints:
  GET  /fraud/health          — liveness check
  GET  /fraud/results         — list all stored results from PostgreSQL
  GET  /fraud/results/{id}    — fetch one result by claim_case_id
  POST /fraud/analyze         — run full 7-agent pipeline + save to PostgreSQL
  POST /fraud/analyze/batch   — batch processing
"""
from __future__ import annotations
from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel
from typing import List

from fraud_pipeline.schemas import ClaimState
from fraud_pipeline.pipeline import FraudPipeline
from fraud_pipeline.services.postgres_service import PostgresService
from fraud_pipeline.utils.logger import get_logger

logger = get_logger("API")

# Singletons — created once at startup
_pipeline = FraudPipeline()
_postgres  = PostgresService()

router = APIRouter(prefix="/fraud", tags=["Fraud Intelligence"])


# ── Request / Response Models ──────────────────────────────────────────────────

class AnalyzeRequest(BaseModel):
    claim_case: dict


class HealthResponse(BaseModel):
    status: str
    version: str = "1.0.0"
    service: str = "claimos-fraud-pipeline"
    postgres: str = "unknown"


# ── Health ─────────────────────────────────────────────────────────────────────

@router.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(
        status="healthy",
        postgres="connected" if _postgres.is_available else "unavailable",
    )


# ── Results (read from PostgreSQL) ─────────────────────────────────────────────

@router.get("/results", summary="List all stored fraud results")
async def list_results():
    """Return summary of all claims stored in PostgreSQL (no full JSON blob)."""
    rows = _postgres.get_all_results_summary()
    return {"total": len(rows), "results": rows}


@router.get("/results/{claim_case_id}", summary="Get result for a specific claim")
async def get_result(claim_case_id: str):
    """Fetch the full stored result for a given claim_case_id."""
    row = _postgres.get_fraud_result(claim_case_id)
    if not row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No result found for claim_case_id: {claim_case_id}",
        )
    import json
    # Parse the full_package JSON string back to dict
    if row.get("full_package"):
        try:
            row["full_package"] = json.loads(row["full_package"])
        except Exception:
            pass
    return row


# ── Analyze (run pipeline + save) ──────────────────────────────────────────────

@router.post("/analyze", summary="Run fraud analysis on a claim")
async def analyze_claim(request: AnalyzeRequest):
    """
    Run all 7 fraud intelligence agents on the submitted claim.
    Result is automatically saved to PostgreSQL.

    Body: { "claim_case": { ...ClaimState fields... } }
    """
    # 1. Validate input
    try:
        state = ClaimState(**request.claim_case)
    except Exception as e:
        logger.error("invalid_input", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Invalid claim_case format: {e}",
        )

    # 2. Run pipeline
    try:
        package = _pipeline.run(state)
        result  = package.model_dump()
    except Exception as e:
        logger.error("pipeline_error", error=str(e), claim_id=state.claim_case_id)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Pipeline execution failed: {e}",
        )

    # 3. Persist to PostgreSQL
    saved = _postgres.save_fraud_result(result)
    result["_saved_to_db"] = saved   # tell the caller whether it was persisted

    return result


# ── Batch Analyze ──────────────────────────────────────────────────────────────

@router.post("/analyze/batch", summary="Run fraud analysis on multiple claims")
async def analyze_batch(requests: List[AnalyzeRequest]):
    """Batch endpoint — processes multiple claims in sequence."""
    results = []
    for req in requests:
        try:
            state   = ClaimState(**req.claim_case)
            package = _pipeline.run(state)
            result  = package.model_dump()
            _postgres.save_fraud_result(result)
            results.append({
                "claim_case_id": state.claim_case_id,
                "status":        "success",
                "result":        result,
            })
        except Exception as e:
            results.append({"status": "error", "error": str(e)})
    return {"total": len(results), "results": results}
