"""Operational commands for the Module 4D dashboard: demo, fixtures and validation."""

from __future__ import annotations

import os


def required(name: str) -> str:
    """Return a required environment variable, or fail with its name.

    The demo harness and its validator both need the same private
    configuration, and neither may continue with a silently empty value.
    """
    value = os.environ.get(name, "")
    if not value:
        raise RuntimeError(f"{name} is required")
    return value
