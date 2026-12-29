# ruff: noqa: INP001, A001

import os
from importlib.metadata import version as package_version

project = "aiochlite"
author = "darkstussy"
copyright = "2026, darkstussy"
release = package_version(project)
version = release
version_label = os.environ.get("READTHEDOCS_VERSION", release)

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
    "myst_parser",
]
autodoc_typehints = "description"
autodoc_member_order = "bysource"
myst_heading_anchors = 3
exclude_patterns = ["_build", "README.md"]

html_theme = "furo"
html_title = f"{project} · {version_label}"
html_static_path = ["static"]
html_logo = "static/aiochlite.png"
html_theme_options = {"sidebar_hide_name": True}
