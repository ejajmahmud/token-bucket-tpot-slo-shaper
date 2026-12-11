"""Token Bucket TPOT SLO Shaper: multi-tenant TTFT/TPOT token rate shaper with DRR fairness."""
from .core import (
    ShaperError,
    ShaperMetrics,
    ShapingTick,
    SloTier,
    StreamSnapshot,
    TpotSloShaper,
)

__version__ = "0.1.0"
__all__ = [
    "ShaperError",
    "ShaperMetrics",
    "ShapingTick",
    "SloTier",
    "StreamSnapshot",
    "TpotSloShaper",
]
