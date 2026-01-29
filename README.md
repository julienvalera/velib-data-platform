# Velib Data Platform

A data platform for ingesting and processing Velib Metropole bike-sharing station status data using the Medallion Architecture (Bronze/Silver/Gold layers).

## Architecture

This project implements a data lakehouse architecture with:

- **Bronze Layer**: Raw, validated data from Velib API stored in Iceberg tables
- **Storage**: MinIO (S3-compatible object storage)
- **Catalog**: Iceberg REST catalog for table management
- **Ingestion**: DLT (data load tool) with schema validation

## Project Structure

```
velib-data-platform/
├── main.py                 # Main pipeline orchestration
├── velib_schema.py         # Pydantic models for schema validation
├── docker-compose.yml      # Infrastructure setup (MinIO, Iceberg)
├── .dlt/
│   ├── config.toml        # DLT configuration
│   └── secrets.toml       # Credentials (not in git)
└── pyproject.toml         # Python dependencies
```

## Setup

### 1. Install Dependencies

```bash
# Install Python dependencies
pip install -e .
```

### 2. Start Infrastructure

```bash
# Start MinIO and Iceberg REST catalog
docker-compose up -d

# Check services are running
docker-compose ps
```

### 3. Access MinIO Console

- URL: http://localhost:8900
- Username: `admin`
- Password: `password`

Create the `velib-bronze-lake` bucket in MinIO console if it doesn't exist.

## Running the Pipeline

### Ingest Velib Station Status Data

```bash
python main.py
```

This will:
1. Fetch current station status from Velib API
2. Validate data against Pydantic schema
3. Transform data for bronze layer
4. Load to Iceberg table in MinIO
5. Partition by ingestion date

## Data Schema

### Source API

API Endpoint: `https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json`

### Bronze Layer Schema

The bronze layer table (`velib_station_status_bronze`) contains:

- **Identifiers**: `station_id`, `station_code`
- **Bike Availability**: `num_bikes_available`, `num_mechanical_bikes`, `num_electric_bikes`
- **Dock Availability**: `num_docks_available`
- **Status Flags**: `is_installed`, `is_returning`, `is_renting`
- **Timestamps**: `last_reported_timestamp`, `last_reported_datetime`
- **Metadata**: `ingestion_timestamp`, `ingestion_date`, `source_api`

Partitioned by: `ingestion_date` (daily partitions)

## Configuration

### DLT Configuration

Edit `.dlt/config.toml` for non-sensitive settings:
- Bucket URL
- Endpoint URL
- Region

Edit `.dlt/secrets.toml` for credentials:
- AWS access keys
- Iceberg catalog configuration

### Docker Compose

The `docker-compose.yml` includes:
- **MinIO**: S3-compatible object storage (ports 9000, 8900)
- **Iceberg REST**: Table catalog service (port 8181)

## Development

### Schema Validation

The pipeline uses Pydantic models in `velib_schema.py` to validate:
- Data types
- Required fields
- Reasonable value ranges
- Timestamp validity

### Adding New Sources

1. Create a new schema module (e.g., `new_source_schema.py`)
2. Add DLT resource in `main.py`
3. Configure partitioning strategy
4. Update configuration files

## Troubleshooting

### Pipeline fails with S3 connection error

Check:
- Docker containers are running: `docker-compose ps`
- MinIO is accessible: `curl http://localhost:9000/minio/health/live`
- Bucket exists in MinIO console

### Schema validation errors

Check:
- API response structure hasn't changed
- All required fields are present
- Data types match expectations

View validation errors in pipeline logs.

## Monitoring

View pipeline execution logs for:
- Number of stations processed
- Schema validation results
- Load statistics
- Errors and warnings

## Next Steps

- Implement Silver layer transformations
- Add data quality checks
- Set up scheduled ingestion
- Create Gold layer aggregations
- Add monitoring and alerting
