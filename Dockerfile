# Use Python 3.13 slim image
FROM python:3.13-slim

# Install uv for fast dependency management
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# Set working directory
WORKDIR /app

# Copy dependency files
COPY pyproject.toml uv.lock ./

# Install dependencies using uv
RUN uv sync --frozen --no-dev

# Copy application code
COPY main.py velib_schema.py ./

# Copy DLT configuration (will be overridden by volume mount in docker-compose)
COPY .dlt/ ./.dlt/

# Set Python path for uv virtual environment
ENV PATH="/app/.venv/bin:$PATH"

# Run the ingestion pipeline
CMD ["python", "main.py"]
