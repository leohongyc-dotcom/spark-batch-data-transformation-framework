"""Enterprise-style batch data transformation framework built on PySpark."""

from .errors import ConfigError, DataQualityError, ExecutionError, FrameworkError
from .spec import (
    PipelineSpec,
    QualityRuleSpec,
    QualitySpec,
    SinkSpec,
    SourceSpec,
    SparkConfig,
    StepSpec,
)
from .registry import Transformer, TransformerRegistry, default_registry

__all__ = [
    "ConfigError",
    "DataQualityError",
    "ExecutionError",
    "FrameworkError",
    "PipelineSpec",
    "QualityRuleSpec",
    "QualitySpec",
    "SinkSpec",
    "SourceSpec",
    "SparkConfig",
    "StepSpec",
    "Transformer",
    "TransformerRegistry",
    "default_registry",
]

__version__ = "0.1.0"