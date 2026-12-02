# Note: not a prefect script, but a helper script to upload a geotiff legend to minio.
import logging
import sys
from pathlib import Path

from minio_client import BUCKET_NAME, PREFIX, minio_client

logger = logging.getLogger(__name__)


def main(legend: Path):
    # Upload legend to minio.
    client = minio_client()
    new_filename = PREFIX + legend.name
    client.fput_object(BUCKET_NAME, new_filename, str(legend))
    logger.info(f"Uploaded to bucket {BUCKET_NAME}: {new_filename}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    if not len(sys.argv) == 2:
        logger.error("Pass a filename")
    legend = Path(sys.argv[1])
    assert legend.exists()
    main(legend)
