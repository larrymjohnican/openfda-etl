"""The one place that builds catalog, schema, table and volume names.

Every table name is a catalog plus a schema prefix. The prod target uses one
pair, Larry's dev experiments another, and each crew live check its own, so two
deployments never write into the same schemas. No other module hardcodes a name.
"""
import re
from dataclasses import dataclass

# Unity Catalog names are lower case here so they never need quoting in SQL.
_CATALOG_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
_PREFIX_PATTERN = re.compile(r"^[a-z0-9_]*$")


@dataclass(frozen=True)
class Names:
    """Catalog and schema prefix, and every name built from them."""

    catalog: str
    prefix: str

    def __post_init__(self):
        # Names end up inside SQL text, so refuse anything but plain identifiers.
        if not _CATALOG_PATTERN.match(self.catalog):
            raise ValueError(f"bad catalog name: {self.catalog!r}")
        if not _PREFIX_PATTERN.match(self.prefix):
            raise ValueError(f"bad schema prefix: {self.prefix!r}")

    def schema(self, layer: str) -> str:
        """Full schema name, for example workspace.crew_t1_bronze."""
        return f"{self.catalog}.{self.prefix}{layer}"

    def table(self, layer: str, name: str) -> str:
        """Full table name, for example workspace.crew_t1_silver.adverse_events."""
        return f"{self.schema(layer)}.{name}"

    def _volume_dir(self, volume: str) -> str:
        # Volumes live in the bronze schema; their file path mirrors the name.
        return f"/Volumes/{self.catalog}/{self.prefix}bronze/{volume}"

    @property
    def landing_dir(self) -> str:
        """Volume holding the raw files that Auto Loader reads."""
        return self._volume_dir("landing")

    @property
    def incoming_dir(self) -> str:
        """Folder inside the landing volume where finished files appear."""
        return self.landing_dir + "/incoming"

    @property
    def checkpoints_dir(self) -> str:
        """Volume holding stream checkpoints."""
        return self._volume_dir("checkpoints")


# Settled by the Task 1 probe (see docs/databricks-free-edition.md).
PROD = Names("workspace", "openfda_")
