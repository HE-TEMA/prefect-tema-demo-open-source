# Note: not a prefect script, but a helper script to upload elevation maps to minio.
import logging
import sys
from pathlib import Path

from broker import ElevationMap, create_elevation_map_entity
from minio_client import BUCKET_NAME, PREFIX, minio_client

logger = logging.getLogger(__name__)


def main(geotiff: Path, title: str):
    # Upload geotiff to minio.
    client = minio_client()
    new_filename = PREFIX + geotiff.name
    client.fput_object(BUCKET_NAME, new_filename, str(geotiff))
    logger.info(f"Uploaded to bucket {BUCKET_NAME}: {new_filename}")
    # Create ElevationMap entity in the context broker.
    elevation_map = ElevationMap(title=title, bucket=BUCKET_NAME, filename=new_filename)
    create_elevation_map_entity(elevation_map)


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    if not len(sys.argv) == 2:
        logger.error("Pass a filename")
    geotiff = Path(sys.argv[1])
    assert geotiff.exists()
    print("Human-readable title for the elevation map:")
    title = input()
    assert title
    main(geotiff, title)
