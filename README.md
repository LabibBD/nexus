# NEXUS

Distributed Task Processing and Cloud Infrastructure Platform.

## Overview

NEXUS focuses on asynchronous task execution, distributed
workers, persistent job management, fault tolerance and
cloud-compatible backend infrastructure.

## Project Status

Under active development.

## Development Setup

Requires Python 3.12.

    pip install -e ".[dev]"

## Run the API

    python -m uvicorn nexus.main:app --reload

## Run Tests

    python -m pytest
