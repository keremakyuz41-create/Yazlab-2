"""SUMO kurulumunu (eclipse-sumo pip paketi) bulur ve ikili dosya yollarını verir."""
import os
import shutil


def sumo_home() -> str:
    if os.environ.get("SUMO_HOME"):
        return os.environ["SUMO_HOME"]
    try:
        import sumo  # eclipse-sumo paketi
        os.environ["SUMO_HOME"] = sumo.SUMO_HOME
        return sumo.SUMO_HOME
    except ImportError:
        return ""


def binary(name: str) -> str:
    home = sumo_home()
    if home:
        cand = os.path.join(home, "bin", name)
        if os.path.exists(cand):
            return cand
    found = shutil.which(name)
    if not found:
        raise RuntimeError(f"SUMO ikili dosyası bulunamadı: {name}")
    return found
