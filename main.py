"""
Velib Data Platform - Bronze Layer Ingestion Pipeline

This pipeline fetches Velib Metropole station status data, validates the schema,
and loads it into an Iceberg table in Minio (Bronze layer of medallion architecture).
"""

from datetime import datetime
from typing import Iterator, Dict, Any
import time

import dlt
from dlt.destinations.adapters import iceberg_adapter, iceberg_partition
import structlog
from pydantic import ValidationError
import requests

from velib_schema import validate_velib_data

# Configure structlog for JSON logging with context accumulation
structlog.configure(
    processors=[
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer()
    ],
    context_class=dict,
    logger_factory=structlog.PrintLoggerFactory(),
)

# API Configuration
VELIB_API_URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json"
API_TIMEOUT = 30


def fetch_velib_data() -> Dict[str, Any]:
    """
    Fetch station status data from Velib API.

    Returns:
        Raw JSON response from the API

    Raises:
        requests.RequestException: If API request fails
    """
    response = requests.get(VELIB_API_URL, timeout=API_TIMEOUT)
    response.raise_for_status()
    return response.json()


def transform_station_for_bronze(station: Dict[str, Any], ingestion_timestamp: datetime) -> Dict[str, Any]:
    """
    Transform station data for bronze layer.

    Bronze layer keeps raw data structure with minimal transformations,
    adding metadata fields for tracking.

    Args:
        station: Raw station data
        ingestion_timestamp: Timestamp when data was ingested

    Returns:
        Transformed station record
    """
    # Extract bike availability breakdown
    bike_types = station.get("num_bikes_available_types", [{}])[0]

    return {
        # Primary identifiers
        "station_id": station["station_id"],
        "station_code": station["stationCode"],

        # Bike availability
        "num_bikes_available": station["num_bikes_available"],
        "num_mechanical_bikes": bike_types.get("mechanical", 0),
        "num_electric_bikes": bike_types.get("ebike", 0),

        # Dock availability
        "num_docks_available": station["num_docks_available"],

        # Station status flags
        "is_installed": station["is_installed"],
        "is_returning": station["is_returning"],
        "is_renting": station["is_renting"],

        # Timestamps
        "last_reported_timestamp": station["last_reported"],
        "last_reported_datetime": datetime.fromtimestamp(station["last_reported"]),

        # Metadata for bronze layer
        "ingestion_timestamp": ingestion_timestamp,
        "ingestion_date": ingestion_timestamp.date(),
        "source_api": VELIB_API_URL,
    }


@dlt.resource(
    table_format="iceberg",
    name="velib_station_status_bronze",
    write_disposition="append"
)
def velib_stations_bronze() -> Iterator[Dict[str, Any]]:
    """
    DLT resource for Velib station status data (Bronze layer).

    Fetches data from API, validates schema, and yields transformed records.
    Uses structured logging with context accumulation for monitoring and debugging.

    Yields:
        Transformed station status records
    """
    log = structlog.get_logger()
    start_time = time.time()
    ingestion_timestamp = datetime.now()

    # Contexte initial du pipeline
    log = log.bind(
        pipeline="velib_bronze_ingestion",
        ingestion_timestamp=ingestion_timestamp.isoformat()
    )

    try:
        # Étape 1: Fetch API avec métriques de timing
        fetch_start = time.time()
        raw_data = fetch_velib_data()
        fetch_time_ms = (time.time() - fetch_start) * 1000

        log = log.bind(
            api={
                "url": VELIB_API_URL,
                "status": "success",
                "response_time_ms": round(fetch_time_ms, 2),
                "http_status_code": 200,
                "timeout_seconds": API_TIMEOUT
            }
        )

        # Étape 2: Validation Pydantic avec métriques
        validation_start = time.time()
        validated_data = validate_velib_data(raw_data)
        validation_time_ms = (time.time() - validation_start) * 1000

        log = log.bind(
            validation={
                "status": "success",
                "record_count": len(validated_data.data.stations),
                "validation_time_ms": round(validation_time_ms, 2),
                "api_last_updated": validated_data.last_updated_datetime.isoformat(),
                "api_ttl_seconds": validated_data.ttl
            }
        )

        # Étape 3: Transformation et yield avec compteurs
        processing_start = time.time()
        records_yielded = 0

        for station in validated_data.data.stations:
            transformed = transform_station_for_bronze(
                station.model_dump(),
                ingestion_timestamp
            )
            yield transformed
            records_yielded += 1

        processing_time_ms = (time.time() - processing_start) * 1000

        log = log.bind(
            processing={
                "records_processed": len(validated_data.data.stations),
                "records_yielded": records_yielded,
                "processing_time_ms": round(processing_time_ms, 2)
            }
        )

        # Log final unique en cas de succès
        execution_time_ms = (time.time() - start_time) * 1000
        log.info(
            "bronze_ingestion_completed",
            status="success",
            execution={
                "total_time_ms": round(execution_time_ms, 2)
            }
        )

    except requests.RequestException as e:
        # Erreur API: binder le contexte d'échec
        log = log.bind(
            api={
                "url": VELIB_API_URL,
                "status": "failed",
                "http_status_code": getattr(e.response, 'status_code', None) if hasattr(e, 'response') else None,
                "timeout_seconds": API_TIMEOUT
            }
        )
        log.error(
            "bronze_ingestion_failed",
            status="error",
            error={
                "type": "RequestException",
                "message": str(e)
            }
        )
        raise

    except ValidationError as e:
        # Erreur validation: API OK mais schéma invalide
        log = log.bind(
            validation={
                "status": "failed",
                "error_count": len(e.errors())
            }
        )
        log.error(
            "bronze_ingestion_failed",
            status="error",
            error={
                "type": "ValidationError",
                "message": str(e),
                "validation_errors": e.errors()
            }
        )
        raise

    except Exception as e:
        # Erreur générique: logger tout le contexte accumulé
        log.error(
            "bronze_ingestion_failed",
            status="error",
            error={
                "type": type(e).__name__,
                "message": str(e)
            }
        )
        raise


# Configure Iceberg partitioning for bronze layer
# Partition by ingestion date for efficient time-based queries
iceberg_adapter(
    velib_stations_bronze,
    partition=[
        iceberg_partition.day("ingestion_date"),
    ],
)


def run_pipeline():
    """
    Execute the Velib data ingestion pipeline.

    Configures and runs the DLT pipeline to load data into Iceberg tables in Minio.
    Uses structured logging to track pipeline execution metrics.
    """
    log = structlog.get_logger()
    pipeline_start = time.time()

    log = log.bind(
        pipeline="velib_bronze_ingestion",
        destination="filesystem",
        dataset_name="velib_bronze"
    )

    try:
        # Configure pipeline with filesystem destination (Minio via S3)
        pipeline = dlt.pipeline(
            pipeline_name="velib_bronze_ingestion",
            destination="filesystem",
            dataset_name="velib_bronze"
        )

        # Run the pipeline
        load_info = pipeline.run(velib_stations_bronze)

        # Extract DLT metrics
        pipeline_time_ms = (time.time() - pipeline_start) * 1000

        log.info(
            "pipeline_execution_completed",
            status="success",
            dlt_metrics={
                "load_id": load_info.loads_ids[0] if load_info.loads_ids else None,
                "dataset_name": load_info.dataset_name,
                "destination_name": load_info.destination_name,
                "destination_type": load_info.destination_type,
                "pipeline_name": pipeline.pipeline_name,
                "execution_time_ms": round(pipeline_time_ms, 2)
            }
        )

        return load_info

    except Exception as e:
        log.error(
            "pipeline_execution_failed",
            status="error",
            error={
                "type": type(e).__name__,
                "message": str(e)
            }
        )
        raise


if __name__ == "__main__":
    run_pipeline()
