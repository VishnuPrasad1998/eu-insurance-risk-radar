"""Environment config. Job parameters override the local, git-ignored conf/env.<env>.json."""
import json
from dataclasses import dataclass
from pathlib import Path

REQUIRED = ("env", "storage_account", "storage_credential",
            "catalog", "landing_container", "lake_container")


@dataclass(frozen=True)
class Config:
    env: str
    storage_account: str
    storage_credential: str
    catalog: str
    landing_container: str
    lake_container: str

    def abfss(self, container: str, path: str = "") -> str:
        return f"abfss://{container}@{self.storage_account}.dfs.core.windows.net/{path}"

    @property
    def landing_volume(self) -> str:
        return f"/Volumes/{self.catalog}/landing/raw"

    @property
    def checkpoint_volume(self) -> str:
        return f"/Volumes/{self.catalog}/ops/checkpoints"


def load_config(repo_root: Path, env: str = "dev", overrides: dict | None = None) -> Config:
    path = repo_root / "conf" / f"env.{env}.json"
    values = json.loads(path.read_text()) if path.exists() else {}
    values.update({k: v for k, v in (overrides or {}).items() if v})
    missing = [k for k in REQUIRED if not values.get(k)]
    if missing:
        raise ValueError(f"Missing config {missing}: create {path} from conf/env.example.json "
                         f"or pass them as job parameters.")
    return Config(**{k: values[k] for k in REQUIRED})