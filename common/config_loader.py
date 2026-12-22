"""Ortak yapılandırma okuyucu.

config/config.yaml dosyasını okur ve ${VAR:-varsayilan} ifadelerini ortam
değişkenleriyle doldurur. Böylece hiçbir host/port/şifre kod içine gömülmez.
"""
import os
import re

import yaml

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")
DEFAULT_PATH = os.environ.get("APP_CONFIG", "/app/config/config.yaml")


def _expand(value):
    if isinstance(value, str):
        def repl(m):
            return os.environ.get(m.group(1), m.group(2) if m.group(2) is not None else "")
        expanded = _ENV_PATTERN.sub(repl, value)
        # sayısal değerleri geri çevir
        for cast in (int, float):
            try:
                return cast(expanded) if expanded != value else expanded
            except (TypeError, ValueError):
                continue
        return expanded
    if isinstance(value, dict):
        return {k: _expand(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand(v) for v in value]
    return value


def load_config(path: str = DEFAULT_PATH) -> dict:
    with open(path, "r", encoding="utf-8") as fh:
        return _expand(yaml.safe_load(fh))
