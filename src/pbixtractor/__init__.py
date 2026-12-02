"""PBIxtractor - Power BI Report Documentation Generator

A tool for extracting and documenting Power BI reports with support for:
- PBIX file parsing and metadata extraction
- DAX analysis: exact dependencies, formatting and Best Practice Analyzer rules
- Visual inventory and filter documentation
- Relationship diagrams and dependency tracking
- Excel output with color-coded DAX formulas
"""

__version__ = "2.2.0"

# How to install the [ui] extra (the web UI; msal for the browser sign-in) at this version:
# pbixtractor is not on PyPI, so every install hint points at the git repository
UI_EXTRA_INSTALL = (
    f'pip install "pbixtractor[ui] @ git+https://github.com/MackanT/PBIxtractor@v{__version__}"'
)

from .report_extractor import ReportExtractor  # noqa: E402

__all__ = ["ReportExtractor", "__version__"]
