"""写入入口。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException

from ..engine.ingest import IngestRejected
from ..runtime import Runtime
from .deps import Principal, get_runtime, ingest_access
from .models import IngestRequest

router = APIRouter(prefix="/api/v1", tags=["ingest"])


@router.post("/ingest", summary="批量写入样本")
def ingest(
    payload: IngestRequest,
    principal: Principal = Depends(ingest_access),
    runtime: Runtime = Depends(get_runtime),
) -> dict:
    try:
        result = runtime.ingest.ingest(
            actor=principal.actor,
            payload=payload.samples,
            batch_id=payload.batch_id,
            now=runtime.clock.now_ms(),
        )
    except IngestRejected as exc:
        headers = {"Retry-After": str(exc.retry_after)} if exc.retry_after else None
        raise HTTPException(status_code=exc.status, detail=str(exc), headers=headers) from exc
    return result.as_dict()
