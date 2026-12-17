# Installation and tests

Build distributions using `python -m build` with the build tools specified in pyproject.toml.
A local wheel and Python suffice for an offline installation. The package has no runtime dependencies.

Install the test extra with `python -m pip install ".[test]"`. Run `python -m pytest` from the checkout.
The 50 tests generate synthetic inputs and temporary databases. To test an installed wheel, use a fresh
environment with pytest, change to a directory outside the checkout, and run
`python -I -m pytest --import-mode=importlib <checkout>/tests`. The tests and deterministic assistant
require no model download, broker login, or internet access.
