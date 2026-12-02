# Helper file for interacting with the orion context broker
import uuid

import requests
from prefect import get_run_logger, task
from pydantic import BaseModel

BROKER_URL = "https://orion.tema.digital-enabler.eng.it"
PARTNER_NAME = "NS"
TECH = "PDM-02"
TYPE_NAME = "ElevationMap"


# Our base entity types that we want to have some validation for.
class ElevationMap(BaseModel):
    title: str
    bucket: str
    filename: str


class FloodCalculationResult(BaseModel):
    id: str | None = None
    title: str
    description: str
    bm_id: str
    flood_risk_event_id: str
    threedi_simulation: str
    threedi_schematisation_name: str
    maximum_waterdepth_bucket: str
    maximum_waterdepth_filename: str
    legend_bucket: str
    legend_filename: str
    location_3d_tiles: str = ""
    simulation_timestamp: str  # Time the simulation ran (virtually)


def create_id(partner=PARTNER_NAME, tech=TECH, type_name=TYPE_NAME) -> str:
    unique = str(uuid.uuid4())
    return f"urn:ngsi-ld:{partner}:{tech}:{type_name}:{unique}"


@task
def create_flood_calculation_result_entity(
    flood_calculation_result: FloodCalculationResult, existing_id: str | None = None
) -> str:
    logger = get_run_logger()
    if existing_id:
        flood_calculation_result.id = existing_id
        action = "Updated"
    else:
        flood_calculation_result.id = create_id(type_name="FloodCalculationResult")
        action = "Created"
    payload = {
        "id": flood_calculation_result.id,
        "bm_id": flood_calculation_result.bm_id,
        "type": "FloodCalculationResult",
        "creator": PARTNER_NAME,
        "title": {"type": "Property", "value": flood_calculation_result.title},
        "description": {
            "type": "Property",
            "value": flood_calculation_result.description,
        },
        "simulation_timestamp": {
            "type": "Property",
            "value": flood_calculation_result.simulation_timestamp,
        },
        "bucket": flood_calculation_result.maximum_waterdepth_bucket,
        "filename": flood_calculation_result.maximum_waterdepth_filename,
        "legend_filename": flood_calculation_result.legend_filename,
        "threedi_simulation": flood_calculation_result.threedi_simulation,
        "threedi_schematisation_name": flood_calculation_result.threedi_schematisation_name,
        "location_3d_tiles": flood_calculation_result.location_3d_tiles,
    }
    url = f"{BROKER_URL}/ngsi-ld/v1/entities"
    if existing_id:
        # Update.
        url = f"{url}/{existing_id}/attrs"
        response = requests.post(url, json=payload)
    else:
        # Create.
        response = requests.post(url, json=payload)
    logger.debug(response.content)
    response.raise_for_status()
    id = flood_calculation_result.id
    logger.info(f"{action} flood calculation result: {id}")
    return id
