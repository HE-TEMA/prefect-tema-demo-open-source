import os
from datetime import datetime, timedelta
from pathlib import Path

import pyproj
from prefect import flow
from threedi_api_client.api import ThreediApi

from broker import (
    FloodCalculationResult,
    create_flood_calculation_result_entity,
)
from minio_client import BUCKET_NAME
from tasks import (
    download_timespecific_results_from_lizard,
    upload_to_minio,
    wait_a_while,
)

JUST_THREE_RESULTS = False  # 17 results every 30 minutes, or just start/mid/end?
REVISION = 5  # Increase when results should be re-downloaded/uploaded.

THREEDI_API_HOST = "https://api.3di.live"
DOWNLOAD_DIR = Path("/code/downloads")
SCENARIO_UUID_COARSE = "19a70957-bd92-4292-bd38-bf19b6a07c38"
SCENARIO_UUID_FINE = "a0599758-6b07-454f-8505-f7b81fbfd823"
SCENARIO_UUID_FINE_ADJUSTED = "804abaae-1a18-458e-b601-265abd3911d9"
# LOCATION_3D_TILES = "https://tema-demo-tiles.lizard.net/coarse_3dtiles/"
LOCATION_3D_TILES = "https://tema-demo-tiles.lizard.net/fine-including-collapsed-bridges/waterlevel_14619/"
LEGEND_FILENAME = "NS_Flood_depths_extended_260807.json"

GREECE_START_TIME_1 = datetime.fromisoformat(
    "2023-09-26T22:00:00Z"
)  # 27th, 01:00 Greek time
GREECE_START_TIME_2 = datetime.fromisoformat(
    "2023-09-27T07:00:00Z"
)  # 27th, 10:00 Greek time
# Greece is UTC + 3 in september

# Start times 1 hour earlier due to GMT/CET diff.
AHRTAL_START_TIME_1 = datetime.fromisoformat("2021-07-14T15:00:00Z")
AHRTAL_START_TIME_2 = datetime.fromisoformat("2021-07-14T23:00:00Z")
AHRTAL_START_TIME_3 = datetime.fromisoformat("2021-07-15T11:00:00Z")


SCENARIOS = {
    # New Ahrtal ones for 2026
    "ahrtal_pilot_1": {
        "scenario_uuid": "affcff90-5030-45af-abd1-9e0d27368385",
        "simulation_id": "433932",
        "schematisation_name": "pilot-case-1-brk-ahrtal-region-non-clipped-new-1m-dem",
        "projection": "EPSG:3857",
        "description": "Calculated max waterdepth at timestamp.",
        "simulation_timestamp": AHRTAL_START_TIME_1,
    },
    "ahrtal_pilot_2": {
        "scenario_uuid": "affcff90-5030-45af-abd1-9e0d27368385",
        "simulation_id": "433932",
        "schematisation_name": "pilot-case-1-brk-ahrtal-region-non-clipped-new-1m-dem",
        "projection": "EPSG:3857",
        "description": "Calculated max waterdepth at timestamp.",
        "simulation_timestamp": AHRTAL_START_TIME_2,
    },
    "ahrtal_pilot_3": {
        "scenario_uuid": "affcff90-5030-45af-abd1-9e0d27368385",
        "simulation_id": "433932",
        "schematisation_name": "pilot-case-1-brk-ahrtal-region-non-clipped-new-1m-dem",
        "projection": "EPSG:3857",
        "description": "Calculated max waterdepth at timestamp.",
        "simulation_timestamp": AHRTAL_START_TIME_3,
    },
    # Greece demo 2026
    "greece_demo_1": {
        "scenario_uuid": "dfb8ea35-cdd2-4e19-98ae-7f96748898e7",
        "simulation_id": "450891",
        "schematisation_name": "TEMA Mantoudi Pilot Trial 2 - Erias event sept 23",
        "projection": "EPSG:3857",
        "description": "Calculated max waterdepth at timestamp; extreme LOCAL rainfall in Mantoudi starts at 04:00",
        "simulation_timestamp": GREECE_START_TIME_1,
    },
    "greece_demo_2": {
        "scenario_uuid": "dfb8ea35-cdd2-4e19-98ae-7f96748898e7",
        "simulation_id": "450891",
        "schematisation_name": "TEMA Mantoudi Pilot Trial 2 - Erias event sept 23",
        "projection": "EPSG:3857",
        "description": "Calculated max waterdepth at timestamp.",
        "simulation_timestamp": GREECE_START_TIME_2,
    },
}


def contact_threedi_api() -> ThreediApi:
    return ThreediApi(
        config={
            "THREEDI_API_HOST": THREEDI_API_HOST,
            "THREEDI_API_PERSONAL_API_TOKEN": os.environ.get("THREEDI_API_KEY"),
        },
        version="v3",
    )


def _converted_bbox(bbox: str, projection: str) -> str:
    """Convert bbox in WGS84 (EPSG:4326) to TEMA's projection"""
    transformer = pyproj.Transformer.from_crs(
        "EPSG:4326",
        projection,
        always_xy=True,
    )

    x1, y1, x2, y2 = bbox.split(",")
    xx1, yy1 = transformer.transform(float(x1), float(y1))
    xx2, yy2 = transformer.transform(float(x2), float(y2))
    new_bbox = ",".join([str(i) for i in [xx1, yy1, xx2, yy2]])
    return new_bbox


@flow
def tema_demo_run_historical_simulation(
    title: str,
    historical_flood_risk_event_id: str,
    scenario: str,
    bm_id: str,
    bbox: str,
):
    # logger = get_run_logger()
    if scenario not in SCENARIOS:
        raise ValueError(f"Scenario {scenario} is unknown.")

    scenario_uuid: str = SCENARIOS[scenario]["scenario_uuid"]
    simulation_id = SCENARIOS[scenario]["simulation_id"]
    schematisation_name = SCENARIOS[scenario]["schematisation_name"]
    location_3d_tiles = SCENARIOS[scenario].get("location_3d_tiles", "")
    projection = SCENARIOS[scenario]["projection"]
    description = SCENARIOS[scenario].get("description", "")
    simulation_timestamp: datetime = SCENARIOS[scenario].get(
        "simulation_timestamp", datetime.now()
    )

    download_dir = DOWNLOAD_DIR / "floodcalculationresult"
    download_dir.mkdir(exist_ok=True)

    flood_calculation_result_id = None
    for i in range(17):
        if JUST_THREE_RESULTS:
            if i not in [0, 8, 16]:
                continue
        current_simulation_timestamp = simulation_timestamp + timedelta(minutes=i * 30)

        filename = f"waterdepth-{scenario}-rev{REVISION}-{current_simulation_timestamp.isoformat()}.tiff"
        filename = filename.replace("+00:00", "").replace(":", "_")

        download_timespecific_results_from_lizard(
            output_folder=download_dir,
            filename=filename,
            bbox=_converted_bbox(bbox, projection),
            scenario_uuid=scenario_uuid,
            timestamp=current_simulation_timestamp,
            projection=projection,
        )
        upload_succeeded = upload_to_minio(download_dir, filename)
        if not upload_succeeded:
            filename = "upload to minio failed"

        flood_calculation_result = FloodCalculationResult(
            title=title,
            description=description,
            flood_risk_event_id=historical_flood_risk_event_id,  # A bit dirty
            bm_id=bm_id,
            threedi_simulation=str(simulation_id),
            threedi_schematisation_name=schematisation_name,
            maximum_waterdepth_bucket=BUCKET_NAME,
            maximum_waterdepth_filename=filename,
            legend_bucket=BUCKET_NAME,
            legend_filename=LEGEND_FILENAME,
            location_3d_tiles=location_3d_tiles,
            simulation_timestamp=current_simulation_timestamp.isoformat(),
        )
        flood_calculation_result_id = create_flood_calculation_result_entity(
            flood_calculation_result,
            existing_id=flood_calculation_result_id,
        )

        wait_a_while()


if __name__ == "__main__":
    print("Not serving flows, but running them locally for testing")

    tema_demo_run_historical_simulation(
        title="Local test",
        historical_flood_risk_event_id="urn:ngsi-ld:NS:dummy-dummy-dummy-dummy",
        scenario="ahrtal2021",
        bm_id="dummy-for-local-test",
        bbox="6.976085293,50.506469699,6.996817325,50.521793116",
    )
