"""Domain-specific errors for controlled ingestion failures."""


class IngestionError(RuntimeError):
    """Base class for expected ingestion failures."""


class SourceFileError(IngestionError):
    """An expected source file does not exist or cannot be accessed."""


class SourceSchemaError(IngestionError):
    """The input does not conform to its structural source contract."""


class SourceParseError(IngestionError):
    """The input file could not be parsed as its declared format."""


class EmptySourceError(IngestionError):
    """A required full-snapshot input has no data records."""
