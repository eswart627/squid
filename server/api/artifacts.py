from fastapi import APIRouter
from pydantic import BaseModel, Field

from server.core.config import settings
from server.storage.s3 import (
    create_presigned_upload_url,
    input_object_key,
)

router = APIRouter()


class ArtifactUploadUrlRequest(BaseModel):
    """Request body for obtaining a short-lived direct-to-storage upload URL."""

    filename: str = Field(default="payload.bin", min_length=1)
    content_type: str = Field(default="application/octet-stream", min_length=1)


class ArtifactUploadUrlResponse(BaseModel):
    """Object key and presigned PUT URL for uploading large inputs directly."""

    payload_key: str
    upload_url: str
    expires_in_seconds: int


@router.post("/artifacts/upload-url", response_model=ArtifactUploadUrlResponse)
def get_artifact_upload_url(
    request: ArtifactUploadUrlRequest,
) -> ArtifactUploadUrlResponse:
    """Issue a short-lived presigned PUT URL so large inputs skip Squid's API RAM."""
    key = input_object_key(request.filename)
    upload_url = create_presigned_upload_url(
        settings.s3_inputs_bucket,
        key,
        content_type=request.content_type,
    )
    return ArtifactUploadUrlResponse(
        payload_key=key,
        upload_url=upload_url,
        expires_in_seconds=settings.s3_presign_expires_seconds,
    )
