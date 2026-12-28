"""Investigation prompt resources."""

from importlib.resources import files

SYSTEM_PROMPT = files(__package__).joinpath("investigator.prompt").read_text(encoding="utf-8")
