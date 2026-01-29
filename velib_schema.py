"""
Velib Station Status Data Schema Validation Module

This module defines Pydantic models for validating Velib Metropole station status data
before loading into the Bronze layer (Iceberg table).
"""

from datetime import datetime
from typing import List, Optional
from pydantic import BaseModel, Field, field_validator


class BikeTypeAvailability(BaseModel):
    """
    Availability breakdown by bike type (Bronze layer - permissive validation).

    The API returns an array where each element contains either 'mechanical' OR 'ebike'.
    Example: [{"mechanical": 19}, {"ebike": 3}]

    This model accepts both structures for bronze layer robustness:
    - Individual objects: {"mechanical": 19} or {"ebike": 3}
    - Combined object: {"mechanical": 19, "ebike": 3} (if API changes)
    """
    mechanical: Optional[int] = Field(default=None, ge=0, description="Number of mechanical bikes available")
    ebike: Optional[int] = Field(default=None, ge=0, description="Number of electric bikes available")


class StationStatus(BaseModel):
    """Individual station status information"""
    station_id: int = Field(description="Unique station identifier")
    stationCode: str = Field(description="Human-readable station code")
    num_bikes_available: int = Field(ge=0, description="Total bikes available")
    numBikesAvailable: int = Field(ge=0, description="Total bikes available (duplicate)")
    num_bikes_available_types: List[BikeTypeAvailability] = Field(
        description="Breakdown by bike type"
    )
    num_docks_available: int = Field(ge=0, description="Empty docking spaces")
    numDocksAvailable: int = Field(ge=0, description="Empty docking spaces (duplicate)")
    is_installed: int = Field(ge=0, le=1, description="1 if station is operational")
    is_returning: int = Field(ge=0, le=1, description="1 if accepting returns")
    is_renting: int = Field(ge=0, le=1, description="1 if accepting rentals")
    last_reported: int = Field(description="Most recent status timestamp (Unix)")
    station_opening_hours: Optional[str] = Field(
        default=None, description="Seasonal hours data"
    )

    @field_validator("last_reported")
    @classmethod
    def validate_timestamp(cls, v: int) -> int:
        """Ensure timestamp is reasonable (after 2020 and before 2050)"""
        if v < 1577836800 or v > 2524608000:
            raise ValueError(f"Timestamp {v} is out of reasonable range")
        return v


class StationData(BaseModel):
    """Container for station information"""
    stations: List[StationStatus] = Field(description="List of station statuses")


class VelibStationStatusResponse(BaseModel):
    """Complete Velib station status API response"""
    lastUpdatedOther: int = Field(description="Unix timestamp of last update")
    ttl: int = Field(gt=0, description="Time-to-live cache value in seconds")
    data: StationData = Field(description="Station data container")

    @field_validator("lastUpdatedOther")
    @classmethod
    def validate_last_updated(cls, v: int) -> int:
        """Ensure timestamp is reasonable"""
        if v < 1577836800 or v > 2524608000:
            raise ValueError(f"Last updated timestamp {v} is out of reasonable range")
        return v

    @property
    def last_updated_datetime(self) -> datetime:
        """Convert lastUpdatedOther to datetime"""
        return datetime.fromtimestamp(self.lastUpdatedOther)


def validate_velib_data(data: dict) -> VelibStationStatusResponse:
    """
    Validate Velib station status data against the schema.

    Args:
        data: Raw JSON data from the Velib API

    Returns:
        Validated VelibStationStatusResponse object

    Raises:
        ValidationError: If data doesn't match the schema
    """
    return VelibStationStatusResponse.model_validate(data)