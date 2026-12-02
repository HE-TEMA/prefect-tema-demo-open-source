# Mostly copied from s5_simulate/main.py from bodis.
import os
import time
from datetime import datetime
from pathlib import Path

import pytz
from prefect import get_run_logger, task
from threedi_scenario_downloader import downloader

from minio_client import BUCKET_NAME, minio_client

SIMULATION_START = datetime(2024, 1, 1, 1, 0, 0, tzinfo=pytz.utc)
SIMULATION_TAGS = ["BODIS"]
THREEDI_ORGANISATION_UUID = "61f5a464c35044c19bc7d4b42d7f58cb"
LIZARD_ORGANISATION_UUID = "61f5a464c35044c19bc7d4b42d7f58cb"
PROJECTION_TEMA_AHRTAL = "EPSG:32632"
PROJECTION_SCENARIO = "EPSG:25832"  # Not used at the moment
GEOTIFF_RESOLUTION = 1

# Mapping from elevation map ID to 3di scenario.
HARDCODED_3DI_MAPPING = {
    "urn:ngsi-ld:NS:PDM-02:ElevationMap:d39e87f4-abcd-4fc8-a20e-e6efd5a0f16e": "Ahrtal - clipped model",
}


class SimulationTemplateNotFound(Exception):
    pass


class ArchivingError(Exception):
    pass


class UnknownStatus(Exception):
    pass


class SimulationCrashed(Exception):
    pass


@task(retries=2)
def download_timespecific_results_from_lizard(
    output_folder: Path,
    filename: str,
    bbox: str,
    scenario_uuid: str,
    timestamp: datetime,
    projection=PROJECTION_TEMA_AHRTAL,
):
    logger = get_run_logger()
    lizard_api_key = os.environ["LIZARD_API_KEY"]
    downloader.set_api_key(lizard_api_key)

    raster_file = output_folder / filename
    if raster_file.exists():
        logger.info(f"Skipped downloading from lizard, {raster_file} already exists.")
        return

    logger.info(f"Starting download from lizard for {raster_file}...")
    downloader.download_waterdepth_raster(
        scenario_uuid,
        projection=projection,
        resolution=GEOTIFF_RESOLUTION,
        time=timestamp.isoformat().replace("+00:00", "Z"),
        pathname=str(raster_file),  # I don't trust the code to handle Path.
        bbox=bbox,
    )
    logger.info(f"Wrote {raster_file}")


@task
def upload_to_minio(folder: Path, filename: str) -> bool:
    logger = get_run_logger()
    source = folder / filename
    client = minio_client()
    try:
        client.fput_object(BUCKET_NAME, filename, str(source))
        logger.info(f"Uploaded {filename}")
        return True
    except:  # noqa: E722
        # Bare except as I don't know what a defective minio might throw at us.
        logger.exception("Minio barfed, failed to upload the tif")
        return False


@task
def download_from_minio(output_folder: Path, bucket: str, filename: str) -> Path:
    """Download file from minio and return path to file in the folder"""
    logger = get_run_logger()
    client = minio_client()
    target = output_folder / filename
    client.fget_object(bucket, filename, str(target))
    logger.info(
        f"Downloaded minio file {filename} from bucket {bucket} to {output_folder}"
    )
    return target


@task
def wait_a_while() -> None:
    time.sleep(10)  # TODO: move to 45
