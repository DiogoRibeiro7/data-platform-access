"""The data access SDK: discovery, verified retrieval of pinned versions and an offline cache.

``data_platform_access`` sits above ``data_platform_core``, ``data_platform_connectors`` and
``data_platform_lakehouse``: it imports the Python standard library, core, connectors, the
lakehouse (once it is a dependency), DataExcept and pyarrow; the output libraries (pandas,
polars) only in the modules that need them, as optional extras; and network clients only in
:mod:`~data_platform_access.transports`. It never imports the pipelines package or any
provider's client. Package ``__init__`` modules import nothing.

* :mod:`~data_platform_access.contracts` - the data contracts research projects pin;
* :mod:`~data_platform_access.transports` - transports to fixed, pinned locations, such as the
  public registry at a commit.

Every read is verified against a SHA-256 identity. Nothing falls back silently to an upstream
source or to another version, and reads from the verified local cache work offline.
"""

__version__ = "0.1.0"

__all__ = ["__version__"]
