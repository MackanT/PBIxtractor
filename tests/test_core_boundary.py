"""The library install (no [ui] extra) keeps working.

A subprocess makes every import of the [ui] extra fail (NiceGUI, FastAPI, msal), as if it were
not installed. In it the core imports, `extract` documents the anonymised sample, and the web
UI, the accounts and the browser sign-in say what to install instead of a traceback.
"""

import importlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from pbixtractor import UI_EXTRA_INSTALL, __version__, azure_auth, cli
from pbixtractor.cli import UI_EXTRA_MESSAGE

from .sample_layout import write_sample_pbix
from .test_semantic_model import BIM

SRC = Path(__file__).resolve().parents[1] / "src"
BLOCKED = ("nicegui", "fastapi", "starlette", "msal", "msal_extensions")  # and their submodules
UI_MODULES = ("web_ui", "web_rules", "web_sources", "web_config", "theme")
MARKER = "BOUNDARY REPORT: "

SCRIPT = r"""
import contextlib
import importlib
import io
import json
import pkgutil
import sys
from pathlib import Path

BLOCKED = set(json.loads(sys.argv[1]))
UI_MODULES = set(json.loads(sys.argv[2]))
WORK = Path(sys.argv[3])
MARKER = sys.argv[4]
BLOCK = sys.argv[5] == "block"  # off only to test that a block which does not work stops early


class BlockUiExtra:
    # A meta path finder: importing the [ui] extra fails as if it were not installed

    @staticmethod
    def find_spec(name, path=None, target=None):
        if name.partition(".")[0] in BLOCKED:
            raise ModuleNotFoundError(f"No module named {name!r} (blocked)", name=name)
        return None


if BLOCK:
    sys.meta_path.insert(0, BlockUiExtra)

import pbixtractor  # noqa: E402
from pbixtractor import azure_auth, bpa_custom, cli  # noqa: E402

# Never the developer's ~/.pbixtractor (accounts, token cache, custom rules)
azure_auth.AUTH_DIR = WORK / "auth"
bpa_custom.USER_RULES_PATH = azure_auth.AUTH_DIR / "bpa_rules.yaml"


def loaded():
    # The blocked packages in sys.modules (top level only)
    return sorted({name.partition(".")[0] for name in sys.modules} & BLOCKED)


report = {"imported": [], "failed": {}, "ui_imported": []}
for module in pkgutil.walk_packages(pbixtractor.__path__, "pbixtractor."):
    short = module.name.removeprefix("pbixtractor.")
    try:
        importlib.import_module(module.name)
    except Exception as error:
        if short not in UI_MODULES:
            report["failed"][module.name] = f"{type(error).__name__}: {error}"
    else:
        report["ui_imported" if short in UI_MODULES else "imported"].append(short)
report["loaded"] = loaded()
if report["ui_imported"] or report["loaded"]:
    # The block does not work: the commands below would start a web server and a browser sign-in
    print(MARKER + json.dumps(report))
    sys.exit(3)


def run(argv):
    out, err = io.StringIO(), io.StringIO()
    code = None
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            cli.main(argv)
        except SystemExit as stop:
            code = stop.code
    return {"code": code, "out": out.getvalue(), "err": err.getvalue()}


report["extract"] = run(
    ["extract", str(WORK / "Sample.pbix"), "-o", str(WORK / "out"), "--no-log-file", "-q"]
)
report["no_command"] = run([])
report["web"] = run(["web", "--no-browser"])
report["account_list"] = run(["account", "list"])
try:
    azure_auth.add_account()
    report["sign_in"] = "no error"
except azure_auth.ApiError as error:
    report["sign_in"] = str(error)
report["loaded"] = loaded()
print(MARKER + json.dumps(report))
"""


def run_script(work: Path, block: bool = True) -> tuple[subprocess.CompletedProcess, dict | None]:
    """
    Run SCRIPT in a subprocess.

    Args:
        work: Folder with the sample (Sample.pbix + Sample.bim); the output goes there too
        block: Make BLOCKED unimportable (False: a block that does not work)

    Returns:
        (the finished process, its report or None when it printed none)
    """
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(SRC), env.get("PYTHONPATH")]))
    env["PYTHONIOENCODING"] = "utf-8"  # Windows pipes are not UTF-8 otherwise
    for name in (
        "AZURE_TENANT_ID",
        "AZURE_CLIENT_ID",
        "AZURE_CLIENT_SECRET",
        "AZURE_CLIENT_CERTIFICATE_PATH",
        "AZURE_DEVOPS_PAT",
    ):
        env.pop(name, None)  # no service principal: add_account must reach the msal import
    args = [json.dumps(BLOCKED), json.dumps(UI_MODULES), str(work), MARKER]
    args.append("block" if block else "no block")
    done = subprocess.run(
        [sys.executable, "-c", SCRIPT, *args],
        cwd=work,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=600,
    )
    lines = [line for line in done.stdout.splitlines() if line.startswith(MARKER)]
    return done, json.loads(lines[-1].removeprefix(MARKER)) if lines else None


def slipped_through(report: dict) -> str:
    """What the block let through after the import walk ("" when nothing)."""
    parts = []
    if report["ui_imported"]:
        parts.append(f"UI modules imported: {', '.join(report['ui_imported'])}")
    if report["loaded"]:
        parts.append(f"blocked modules in sys.modules: {', '.join(report['loaded'])}")
    return "; ".join(parts)


@pytest.fixture(scope="module")
def boundary(tmp_path_factory) -> dict:
    """Run SCRIPT once on the sample (Sample.pbix + Sample.bim); its report."""
    work = tmp_path_factory.mktemp("core_boundary")
    write_sample_pbix(work / "Sample.pbix")
    (work / "Sample.bim").write_text(json.dumps(BIM), encoding="utf-8")
    done, report = run_script(work)
    assert report is not None, done.stdout + done.stderr
    slipped = slipped_through(report)
    assert not slipped, f"The [ui] block let through {slipped}; no command was run"
    assert done.returncode == 0, done.stdout + done.stderr
    report["work"] = str(work)
    return report


def test_the_ui_extra_is_blocked(boundary):
    assert boundary["ui_imported"] == []  # each UI module needs the extra: the block works
    assert boundary["loaded"] == []  # also after the commands


def test_a_block_that_does_not_work_stops_before_any_command(tmp_path):
    # The UI modules import, so the script must stop before it runs the web UI (a real server)
    # or the browser sign-in
    done, report = run_script(tmp_path, block=False)
    assert done.returncode == 3, done.stdout + done.stderr
    assert report is not None, done.stdout + done.stderr
    assert "web_ui" in report["ui_imported"]
    assert "nicegui" in report["loaded"]
    assert "extract" not in report and "web" not in report and "sign_in" not in report
    assert "UI modules imported: " in slipped_through(report)


def test_every_core_module_imports_without_the_ui_extra(boundary):
    assert boundary["failed"] == {}
    for name in ("pipeline", "fabric", "devops", "azure_auth", "cli", "batch", "catalog"):
        assert name in boundary["imported"]


def test_extract_documents_the_sample_without_the_ui_extra(boundary):
    extract = boundary["extract"]
    assert extract["code"] == 0, extract
    assert "Done" in extract["out"]
    output = Path(boundary["work"]) / "out"
    assert (output / "Sample.xlsx").is_file()
    assert (output / "Sample_data.xlsx").is_file()
    assert (output / "Sample_lineage.html").is_file()


@pytest.mark.parametrize("command", ["no_command", "web", "account_list"])
def test_web_ui_and_accounts_say_what_to_install(boundary, command):
    result = boundary[command]
    assert result["code"] == 2
    assert result["err"].strip() == UI_EXTRA_MESSAGE
    assert "Traceback" not in result["out"] + result["err"]


def test_the_browser_sign_in_names_the_extra(boundary):
    assert boundary["sign_in"] == f"The browser sign-in needs msal_extensions: {UI_EXTRA_INSTALL}"


def test_the_install_line_is_the_git_url_at_this_version():
    # pbixtractor is not on PyPI: a bare `pip install "pbixtractor[ui]"` would reach it
    url = "git+https://github.com/MackanT/PBIxtractor"
    assert UI_EXTRA_INSTALL == f'pip install "pbixtractor[ui] @ {url}@v{__version__}"'
    assert UI_EXTRA_MESSAGE.endswith(UI_EXTRA_INSTALL)
    assert azure_auth.UI_EXTRA_INSTALL is UI_EXTRA_INSTALL  # defined once
    for module in ("cli.py", "azure_auth.py", "__init__.py"):
        source = (SRC / "pbixtractor" / module).read_text(encoding="utf-8")
        assert 'pip install "pbixtractor[ui]"' not in source, module


def failing_import(module: str, error: ImportError):
    """importlib.import_module that raises `error` for `module` and imports the rest."""
    real = importlib.import_module

    def import_module(name, package=None):
        if name == module:
            raise error
        return real(name, package)

    return import_module


@pytest.fixture
def no_web_server(monkeypatch):
    """The web UI's start() fails the test instead of serving."""
    from pbixtractor import web_ui

    def start(**kwargs):
        raise AssertionError("the web UI was started")

    monkeypatch.setattr(web_ui, "start", start)


def test_a_missing_ui_module_gives_the_message(monkeypatch, capsys, no_web_server):
    missing = ModuleNotFoundError("No module named 'nicegui'", name="nicegui")
    monkeypatch.setattr(importlib, "import_module", failing_import("pbixtractor.web_ui", missing))
    with pytest.raises(SystemExit) as stop:
        cli.main(["web", "--no-browser"])
    assert stop.value.code == 2
    assert capsys.readouterr().err.strip() == UI_EXTRA_MESSAGE


def test_a_broken_ui_module_keeps_its_import_error(monkeypatch, capsys, no_web_server):
    broken = ImportError("cannot import name 'ui' from 'nicegui'", name="nicegui")
    monkeypatch.setattr(importlib, "import_module", failing_import("pbixtractor.web_ui", broken))
    with pytest.raises(ImportError, match="cannot import name 'ui'") as error:
        cli.main(["web", "--no-browser"])
    assert error.type is ImportError  # not a ModuleNotFoundError
    assert UI_EXTRA_MESSAGE not in capsys.readouterr().err


def test_another_missing_module_keeps_its_error(monkeypatch, capsys, no_web_server):
    # A dependency of the extra missing (a broken install), not the extra itself
    missing = ModuleNotFoundError("No module named 'aiofiles'", name="aiofiles")
    monkeypatch.setattr(importlib, "import_module", failing_import("pbixtractor.web_ui", missing))
    with pytest.raises(ModuleNotFoundError, match="aiofiles"):
        cli.main(["web", "--no-browser"])
    assert UI_EXTRA_MESSAGE not in capsys.readouterr().err


def test_a_missing_msal_names_the_extra(monkeypatch):
    missing = ModuleNotFoundError("No module named 'msal'", name="msal")
    monkeypatch.setattr(importlib, "import_module", failing_import("msal", missing))
    with pytest.raises(azure_auth.ApiError) as error:
        azure_auth._sign_in_module("msal")
    assert str(error.value) == f"The browser sign-in needs msal: {UI_EXTRA_INSTALL}"


def test_a_broken_msal_keeps_its_import_error(monkeypatch):
    broken = ImportError("cannot import name 'PublicClientApplication' from 'msal'", name="msal")
    monkeypatch.setattr(importlib, "import_module", failing_import("msal", broken))
    with pytest.raises(ImportError, match="cannot import name") as error:
        azure_auth._sign_in_module("msal")
    assert error.type is ImportError  # not turned into an ApiError
