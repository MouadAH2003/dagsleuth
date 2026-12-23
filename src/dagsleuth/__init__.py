"""DAGSleuth: an AI on-call agent for Apache Airflow, in development.

This first release ships the log pre-processor that the agent is built on.
"""

from dagsleuth.excerpt import Excerpt, extract, signature_of

__all__ = ["Excerpt", "extract", "signature_of", "__version__"]
__version__ = "0.1.0"
