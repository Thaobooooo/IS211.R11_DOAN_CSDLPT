"""Kafka streaming consumer, sliding-window processor, and Citus writer."""

from .stream_consumer import run_consumer

__all__ = ["run_consumer"]
