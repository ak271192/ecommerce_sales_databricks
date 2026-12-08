"""Custom exceptions so callers (notebooks / jobs) can fail fast with clear messages."""


class PipelineError(Exception):
    """Base class for all pipeline errors."""


class DataSourceError(PipelineError):
    """A source file is missing, unreadable or empty."""


class SchemaValidationError(PipelineError):
    """A source or intermediate DataFrame does not have the expected columns."""
