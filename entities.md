# Entity documentation

Elevation map:

    {
      "id": "urn:ngsi-ld:NS:PDM-02:ElevationMap:d39e87f4-abcd-4fc8-a20e-e6efd5a0f16e",
      "type": "ElevationMap",
      "creator": "NS",
      "title": "Small demo map for the Ahrtal",
      "bucket": "naples",
      "filename": "NS_dem_ahrtal.tif"
    }


Flood risk event (used internally for now):

    {
      "id": "urn:ngsi-ld:NS:PDM-02:FloodRiskEvent:2b2fbf4f-1b0e-4ef8-9ba4-236a2aeb4411",
      "type": "FloodRiskEvent",
      "creator": "NS",
      "title": "Test flood risk event",
      "elevation_map_id": "urn:ngsi-ld:NS:PDM-02:ElevationMap:d39e87f4-abcd-4fc8-a20e-e6efd5a0f16e",
      "rainfall": 10,
      "rainfall_duration": 2
    }

Flood calculation result:

    {
      "id": "urn:ngsi-ld:NS:PDM-02:ElevationMap:e5141460-f69d-4df4-83cd-fb7d88de422a",
      "type": "FloodCalculationResult",
      "creator": "NS",
      "title": "TEMA sim for test run",
      "threedi_schematisation_name": "Ahrtal - clipped model",
      "threedi_simulation": "227191",
      "bucket": "naples",
      "filename": "1728297842.666522.maximum_waterdepth.tif"
    }
