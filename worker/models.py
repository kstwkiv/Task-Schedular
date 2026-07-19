"""
Worker-side ORM model — mirrors producer/models.py exactly.

Both services share the same Postgres schema. We duplicate the model
rather than importing across service boundaries to keep each service
independently deployable.
"""

from __future__ import annotations

# Re-export from producer models to avoid duplication.
# In a real microservice setup these would be in the `shared` package,
# but we keep the separation clear here.
from producer.models import Base, Job  # noqa: F401
