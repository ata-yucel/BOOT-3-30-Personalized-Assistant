import logging
from pathlib import Path
from threading import Lock
from typing import Annotated, Literal # annotated: bir tipe ek bilgi bağlar. Örneğin “bu değer bir str ve Pydantic bu string’e şu kuralları uygulamalı” diyebiliriz.
# literal : kabul edilen değeri tek tek belirtir. Aşağıda Literal["get_order_status"], listedeki elemanın tam olarak "get_order_status" olmasını ister.

import yaml
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError


logger = logging.getLogger(__name__)


NonEmptyText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class ModelOptions(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True) # stringi inte vs çevirme, yanlış alanlar varsa reddet

    temperature: float = Field(ge=0)
    num_ctx: int = Field(gt=0)
    num_predict: int = Field(gt=0)


class PersonaConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    id: str = Field(pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$") # Bir veya daha fazla küçük İngilizce harf ya da rakam,
    # isteğe bağlı tireli parçalar. Örneğin -support. *, bu parçanın sıfır veya daha fazla kez gelebileceğini söyler.
    # ^ -> eşleşmeye metnin başından başla ve $ → Kural, metnin tamamına uygulanır.
 # 	+ -> Bir önceki parçadan bir veya daha fazla iste. Böylece [a-z0-9]+, customer veya 123 gibi bir parça kabul eder.
 # *	Hemen önceki grup sıfır veya daha fazla kez gelebilir.
    name: NonEmptyText
    system_prompt: NonEmptyText
    model: NonEmptyText
    fallback_models: list[NonEmptyText] = Field(min_length=1)
    options: ModelOptions
    tools: list[Literal["get_order_status"]]


class PersonaConfigError(Exception):
    pass


class PersonaCatalog:
    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self._active: dict[str, PersonaConfig] = {}
        self._last_attempt: dict[Path, bytes] | None = None
        self._lock = Lock() # iki kişinin aynı anda refresh fonksiyonunu çağırmasını engellemek için var

    def refresh(self) -> dict[str, PersonaConfig]:
        with self._lock:
            try:
                files = {
                    path: path.read_bytes()
                    for path in sorted(self.directory.iterdir()) # verilen pathtteki dosyaları dolaşır
                    if path.suffix in {".yaml", ".yml"} and path.is_file()
                }

                if self._active and files == self._last_attempt:
                    return self._active.copy()

                if self._active:
                    self._last_attempt = files

                candidate = self._load_personas(files)
            except (OSError, PersonaConfigError) as exc:
                if not self._active:
                    raise PersonaConfigError(str(exc)) from exc

                logger.warning("Persona reload rejected: %s", exc)
            else:
                self._active = candidate
                self._last_attempt = files

            return self._active.copy()

    def _load_personas(self, files: dict[Path, bytes]) -> dict[str, PersonaConfig]:
        if not files:
            raise PersonaConfigError(f"No persona YAML files found in {self.directory}")

        personas: dict[str, PersonaConfig] = {}
        for path, content in files.items():
            try:
                data = yaml.safe_load(content)
                persona = PersonaConfig.model_validate(data)
            except (UnicodeError, ValidationError, yaml.YAMLError) as exc:
                raise PersonaConfigError(f"{path}: {exc}") from exc

            if persona.id in personas:
                raise PersonaConfigError(f"{path}: duplicate persona ID {persona.id!r}")

            personas[persona.id] = persona

        return personas